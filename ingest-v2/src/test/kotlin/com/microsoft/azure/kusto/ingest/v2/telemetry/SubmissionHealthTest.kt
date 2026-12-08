// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.telemetry

import com.azure.core.credential.AccessToken
import com.azure.core.credential.TokenCredential
import com.microsoft.azure.kusto.ingest.v2.KustoBaseApiClient
import com.microsoft.azure.kusto.ingest.v2.client.ManagedStreamingIngestClient
import com.microsoft.azure.kusto.ingest.v2.client.QueuedIngestClient
import com.microsoft.azure.kusto.ingest.v2.client.StreamingIngestClient
import com.microsoft.azure.kusto.ingest.v2.client.policy.DefaultManagedStreamingPolicy
import com.microsoft.azure.kusto.ingest.v2.client.policy.ManagedStreamingPolicy
import com.microsoft.azure.kusto.ingest.v2.client.policy.ManagedStreamingRequestFailureDetails
import com.microsoft.azure.kusto.ingest.v2.common.CachedConfigurationData
import com.microsoft.azure.kusto.ingest.v2.common.ConfigurationCache
import com.microsoft.azure.kusto.ingest.v2.common.SimpleRetryPolicy
import com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestException
import com.microsoft.azure.kusto.ingest.v2.common.models.ClientDetails
import com.microsoft.azure.kusto.ingest.v2.models.ConfigurationResponse
import com.microsoft.azure.kusto.ingest.v2.models.Format
import com.microsoft.azure.kusto.ingest.v2.models.IngestRequestProperties
import com.microsoft.azure.kusto.ingest.v2.source.BlobSource
import com.microsoft.azure.kusto.ingest.v2.source.CompressionType
import com.microsoft.azure.kusto.ingest.v2.source.IngestionSource
import com.microsoft.azure.kusto.ingest.v2.source.LocalSource
import com.microsoft.azure.kusto.ingest.v2.source.StreamSource
import com.microsoft.azure.kusto.ingest.v2.uploader.IUploader
import com.microsoft.azure.kusto.ingest.v2.uploader.models.UploadErrorCode
import com.microsoft.azure.kusto.ingest.v2.uploader.models.UploadResults
import com.sun.net.httpserver.HttpServer
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource
import reactor.core.publisher.Mono
import java.io.ByteArrayInputStream
import java.net.InetSocketAddress
import java.net.SocketTimeoutException
import java.time.Duration
import java.time.OffsetDateTime
import java.util.concurrent.CompletableFuture
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertSame
import kotlin.test.assertTrue

class SubmissionHealthTest {
    private lateinit var reader: InMemoryMetricReader
    private lateinit var spanExporter: InMemorySpanExporter
    private lateinit var sdk: OpenTelemetrySdk
    private lateinit var telemetry: IngestTelemetry
    private lateinit var apiClient: KustoBaseApiClient
    private lateinit var queued: QueuedIngestClient
    private lateinit var server: HttpServer
    private val requests = AtomicInteger()
    private val uploads = AtomicInteger()

    @Volatile private var responseStatus = 200

    @Volatile private var responseBody = """{"ingestionOperationId":"op-1"}"""
    private val uploadFailure = IngestException("upload failed")

    @Volatile private var tokenFailure: Exception? = null

    @BeforeEach
    fun setup() {
        reader = InMemoryMetricReader.create()
        spanExporter = InMemorySpanExporter.create()
        sdk =
            OpenTelemetrySdk.builder()
                .setTracerProvider(
                    SdkTracerProvider.builder()
                        .addSpanProcessor(
                            SimpleSpanProcessor.create(
                                spanExporter,
                            ),
                        )
                        .build(),
                )
                .setMeterProvider(
                    SdkMeterProvider.builder()
                        .registerMetricReader(reader)
                        .build(),
                )
                .build()
        telemetry = IngestTelemetry.create(sdk)
        server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/") { exchange ->
            exchange.use {
                requests.incrementAndGet()
                exchange.requestBody.readBytes()
                val authenticated =
                    exchange.requestHeaders.getFirst("Authorization") !=
                        null
                val status = if (authenticated) responseStatus else 401
                val body = if (authenticated) responseBody else "{}"
                exchange.responseHeaders.add("Content-Type", "application/json")
                if (!authenticated) {
                    exchange.responseHeaders.add("WWW-Authenticate", "Bearer")
                }
                val bytes = body.toByteArray()
                exchange.sendResponseHeaders(status, bytes.size.toLong())
                exchange.responseBody.write(bytes)
            }
        }
        server.start()
        val credential = TokenCredential {
            tokenFailure?.let { Mono.error(it) }
                ?: Mono.just(
                    AccessToken(
                        "test-token",
                        OffsetDateTime.now().plusHours(1),
                    ),
                )
        }
        apiClient =
            KustoBaseApiClient(
                dmUrl = "http://127.0.0.1:${server.address.port}",
                tokenCredential = credential,
                skipSecurityChecks = true,
                clientDetails = ClientDetails.createDefault(),
            )
        val cache =
            object : ConfigurationCache {
                override val refreshInterval = Duration.ofHours(1)

                override suspend fun getConfiguration() =
                    CachedConfigurationData(ConfigurationResponse())

                override fun close() {}
            }
        val uploader =
            object : IUploader {
                override var ignoreSizeLimit = false

                override suspend fun uploadAsync(
                    local: LocalSource,
                ): BlobSource {
                    uploads.incrementAndGet()
                    throw uploadFailure
                }

                override suspend fun uploadManyAsync(
                    localSources: List<LocalSource>,
                ): UploadResults = error("not used")

                override fun uploadAsyncJava(
                    local: LocalSource,
                ): CompletableFuture<BlobSource> = error("not used")

                override fun uploadManyAsyncJava(
                    localSources: List<LocalSource>,
                ): CompletableFuture<UploadResults> = error("not used")

                override fun close() {}
            }
        queued =
            QueuedIngestClient(
                apiClient,
                cache,
                uploader,
                telemetry = telemetry,
            )
    }

    @AfterEach
    fun close() {
        server.stop(0)
        sdk.close()
    }

    private fun attributes(): Attributes =
        reader.collectAllMetrics()
            .single { it.name == "kusto.ingest.count" }
            .longSumData
            .points
            .single()
            .let {
                assertEquals(1L, it.value)
                it.attributes
            }

    private fun blob(name: String = "one.csv") =
        BlobSource("https://example.blob.core.windows.net/input/$name")

    private fun assertRoute(
        reason: String,
        vararg decisions: Pair<String, String>,
    ) {
        assertEquals(
            reason,
            attributes()[IngestTelemetryAttributes.ROUTE_REASON],
        )
        val duration =
            reader.collectAllMetrics()
                .single { it.name == "kusto.ingest.duration" }
                .histogramData
                .points
                .single()
        assertEquals(1L, duration.count)
        assertEquals(
            reason,
            duration.attributes[IngestTelemetryAttributes.ROUTE_REASON],
        )
        val spans = spanExporter.finishedSpanItems
        val root = spans.single { it.name == "kusto.ingest" }
        assertEquals(
            reason,
            root.attributes[IngestTelemetryAttributes.ROUTE_REASON],
        )
        val events = root.events.filter { it.name == "kusto.ingest.route" }
        assertEquals(
            decisions.toList(),
            events.map {
                it.attributes[IngestTelemetryAttributes.ROUTE_REASON] to
                    it.attributes[IngestTelemetryAttributes.INGEST_KIND]
            },
        )
        assertTrue(
            spans.filter { it.spanId != root.spanId }
                .all { child ->
                    child.events.none {
                        it.name == "kusto.ingest.route"
                    }
                },
        )
        val exported =
            Json.parseToJsonElement(KustoSpanExporter.spanToJson(root))
                .jsonObject
        assertEquals(
            reason,
            exported["TraceAttributes"]!!
                .jsonObject["kusto.ingest.route.reason"]!!
                .jsonPrimitive
                .content,
        )
        val exportedDecisions =
            exported["Events"]!!
                .jsonArray
                .filter {
                    it.jsonObject["Name"]!!.jsonPrimitive.content ==
                        "kusto.ingest.route"
                }
                .map {
                    val attrs = it.jsonObject["Attributes"]!!.jsonObject
                    attrs["kusto.ingest.route.reason"]!!
                        .jsonPrimitive
                        .content to
                        attrs["kusto.ingest.kind"]!!
                            .jsonPrimitive
                            .content
                }
        assertEquals(decisions.toList(), exportedDecisions)
    }

    @Test
    fun `accepted multi source submission is counted once with blob dimensions`() =
        runBlocking {
            queued.ingestAsync(
                "db",
                "table",
                listOf(blob(), blob("two.csv")),
                null,
            )
            val attrs = attributes()
            assertEquals(
                "success",
                attrs[IngestTelemetryAttributes.OUTCOME],
            )
            assertEquals(
                "queued",
                attrs[IngestTelemetryAttributes.CLIENT_KIND],
            )
            assertEquals(
                "blob",
                attrs[IngestTelemetryAttributes.SOURCE_TYPE],
            )
            assertEquals(
                "multi",
                attrs[IngestTelemetryAttributes.SUBMISSION_SHAPE],
            )
            assertNull(attrs[IngestTelemetryAttributes.FAILURE_STAGE])
            assertEquals(0, uploads.get())
            assertRoute("explicit_client", "explicit_client" to "queued")
        }

    @Test
    fun `invalid multi source submission is classified before a request is made`() {
        assertThrows<IllegalArgumentException> {
            runBlocking {
                queued.ingestAsync("db", "table", emptyList<BlobSource>(), null)
            }
        }
        val attrs = attributes()
        assertEquals("failure", attrs[IngestTelemetryAttributes.OUTCOME])
        assertEquals(
            "validation",
            attrs[IngestTelemetryAttributes.FAILURE_STAGE],
        )
        assertEquals(
            "invalid_input",
            attrs[IngestTelemetryAttributes.ERROR_CATEGORY],
        )
        assertEquals(0, requests.get())
        assertRoute("explicit_client", "explicit_client" to "queued")
    }

    @Test
    fun `queued status is captured without changing exception fields`() {
        responseStatus = 429
        val thrown =
            assertThrows<IngestException> {
                runBlocking {
                    queued.ingestAsync("db", "table", blob(), null)
                }
            }
        assertNull(thrown.failureCode)
        assertEquals(true, thrown.isPermanent)
        val attrs = attributes()
        assertEquals(429L, attrs[IngestTelemetryAttributes.HTTP_STATUS])
        assertEquals(
            "throttling",
            attrs[IngestTelemetryAttributes.ERROR_CATEGORY],
        )
        assertEquals(
            "queued_submit",
            attrs[IngestTelemetryAttributes.FAILURE_STAGE],
        )
    }

    @ParameterizedTest
    @CsvSource("404,not_found,false", "503,service,true")
    fun `http category does not change existing permanence`(
        status: Int,
        category: String,
        permanent: Boolean,
    ) {
        responseStatus = status
        val thrown =
            assertThrows<IngestException> {
                runBlocking {
                    queued.ingestAsync("db", "table", blob(), null)
                }
            }
        assertEquals(permanent, thrown.isPermanent)
        assertEquals(if (status == 404) status else null, thrown.failureCode)
        val attrs = attributes()
        assertEquals(
            status.toLong(),
            attrs[IngestTelemetryAttributes.HTTP_STATUS],
        )
        assertEquals(category, attrs[IngestTelemetryAttributes.ERROR_CATEGORY])
    }

    @Test
    fun `http status survives error body parsing failure`() {
        responseStatus = 403
        responseBody = "not-json"
        assertThrows<Exception> {
            runBlocking { queued.ingestAsync("db", "table", blob(), null) }
        }
        val attrs = attributes()
        assertEquals(403L, attrs[IngestTelemetryAttributes.HTTP_STATUS])
        assertEquals(
            "authorization",
            attrs[IngestTelemetryAttributes.ERROR_CATEGORY],
        )
    }

    @Test
    fun `upload failure keeps caller source type and submission stage`() {
        val source =
            StreamSource(ByteArrayInputStream(byteArrayOf(1)), Format.csv)
        val thrown =
            assertThrows<IngestException> {
                runBlocking {
                    queued.ingestAsync("db", "table", source, null)
                }
            }
        assertSame(uploadFailure, thrown)
        val attrs = attributes()
        assertEquals("stream", attrs[IngestTelemetryAttributes.SOURCE_TYPE])
        assertEquals(
            "single",
            attrs[IngestTelemetryAttributes.SUBMISSION_SHAPE],
        )
        assertEquals(
            "prepare_upload",
            attrs[IngestTelemetryAttributes.FAILURE_STAGE],
        )
        val upload =
            reader.collectAllMetrics()
                .single { it.name == "kusto.ingest.upload.duration" }
                .histogramData
                .points
                .single()
        assertEquals(1L, upload.count)
        assertEquals(
            "failure",
            upload.attributes[IngestTelemetryAttributes.STAGE_OUTCOME],
        )
        assertEquals(
            "failure",
            upload.attributes[IngestTelemetryAttributes.OUTCOME],
        )
        assertEquals(0, requests.get())
    }

    @Test
    fun `managed property preparation is inside the recording boundary`() {
        val original = IllegalArgumentException("cannot prepare source format")
        val source =
            object : IngestionSource(Format.csv, CompressionType.NONE) {
                var failFormat = false
                override val format: Format
                    get() = if (failFormat) throw original else Format.csv
            }
        source.failFormat = true
        val managed =
            ManagedStreamingIngestClient(
                StreamingIngestClient(apiClient),
                queued,
                DefaultManagedStreamingPolicy(),
                telemetry = telemetry,
            )
        val thrown =
            assertThrows<IllegalArgumentException> {
                runBlocking {
                    managed.ingestAsync("db", "table", source, null)
                }
            }
        assertEquals(original.message, thrown.message)
        val attrs = attributes()
        assertEquals(
            "managed_streaming",
            attrs[IngestTelemetryAttributes.CLIENT_KIND],
        )
        assertEquals(
            "validation",
            attrs[IngestTelemetryAttributes.FAILURE_STAGE],
        )
        assertRoute("not_selected")
    }

    @Test
    fun `managed route retains client identity without changing blank name behavior`() =
        runBlocking {
            val policy =
                object :
                    ManagedStreamingPolicy by DefaultManagedStreamingPolicy() {
                    override fun shouldDefaultToQueuedIngestion(
                        source: IngestionSource,
                        database: String,
                        table: String,
                        props: IngestRequestProperties?,
                    ) = true
                }
            val managed =
                ManagedStreamingIngestClient(
                    StreamingIngestClient(
                        apiClient,
                        telemetry = telemetry,
                    ),
                    queued,
                    policy,
                    telemetry = telemetry,
                )
            managed.ingestAsync("", "", blob(), null)
            assertRoute("policy_selected", "policy_selected" to "queued")
            val attrs = attributes()
            assertEquals(
                "success",
                attrs[IngestTelemetryAttributes.OUTCOME],
            )
            assertEquals(
                "managed_streaming",
                attrs[IngestTelemetryAttributes.CLIENT_KIND],
            )
            assertEquals(
                "queued",
                attrs[IngestTelemetryAttributes.INGEST_KIND],
            )
            val stages =
                reader.collectAllMetrics()
                    .single {
                        it.name == "kusto.ingest.stage.duration"
                    }
                    .histogramData
                    .points
            assertTrue(
                stages.all {
                    it.attributes[
                        IngestTelemetryAttributes
                            .ATTEMPT_PHASE,
                    ] == "initial"
                },
            )
            assertTrue(
                stages.any {
                    it.attributes[IngestTelemetryAttributes.STAGE] ==
                        "validation" &&
                        it.attributes[
                            IngestTelemetryAttributes
                                .STAGE_KIND,
                        ] == "shared"
                },
            )
            assertEquals(
                "queued",
                stages.single {
                    it.attributes[
                        IngestTelemetryAttributes
                            .STAGE,
                    ] == "queued_submit"
                }
                    .attributes[
                    IngestTelemetryAttributes.STAGE_KIND,
                ],
            )
        }

    @Test
    fun `managed retry and fallback share timings while preserving final success`() =
        runBlocking {
            tokenFailure = SocketTimeoutException("transient token failure")
            val failures = AtomicInteger()
            val policy =
                object :
                    ManagedStreamingPolicy by DefaultManagedStreamingPolicy() {
                    override val retryPolicy =
                        SimpleRetryPolicy(
                            Duration.ofMillis(10),
                            totalRetries = 1,
                        )

                    override fun streamingErrorCallback(
                        source: IngestionSource,
                        database: String,
                        table: String,
                        props: IngestRequestProperties?,
                        failureDetails: ManagedStreamingRequestFailureDetails,
                    ) {
                        if (failures.incrementAndGet() == 2) {
                            tokenFailure = null
                        }
                    }
                }
            val managed =
                ManagedStreamingIngestClient(
                    StreamingIngestClient(
                        apiClient,
                        telemetry = telemetry,
                    ),
                    queued,
                    policy,
                    telemetry = telemetry,
                )
            managed.ingestAsync("db", "table", blob(), null)
            assertRoute(
                "streaming_recovery",
                "streaming_selected" to "streaming",
                "streaming_recovery" to "queued",
            )
            assertEquals(2, failures.get())
            assertEquals(
                "success",
                attributes()[IngestTelemetryAttributes.OUTCOME],
            )
            val metrics = reader.collectAllMetrics()
            val stages =
                metrics.single {
                    it.name == "kusto.ingest.stage.duration"
                }
                    .histogramData
                    .points
            val requests =
                stages.filter {
                    it.attributes[IngestTelemetryAttributes.STAGE] ==
                        "streaming_request"
                }
            assertEquals(
                setOf("initial", "retry"),
                requests
                    .map {
                        it.attributes[
                            IngestTelemetryAttributes
                                .ATTEMPT_PHASE,
                        ]
                    }
                    .toSet(),
            )
            assertTrue(
                requests.all {
                    it.attributes[
                        IngestTelemetryAttributes
                            .STAGE_OUTCOME,
                    ] == "failure" &&
                        it.attributes[
                            IngestTelemetryAttributes
                                .STAGE_KIND,
                        ] == "streaming"
                },
            )
            assertTrue(
                stages.all {
                    it.attributes[IngestTelemetryAttributes.OUTCOME] ==
                        "success"
                },
            )
            val fallback =
                stages.single {
                    it.attributes[IngestTelemetryAttributes.STAGE] ==
                        "queued_submit"
                }
            assertEquals(
                "fallback",
                fallback.attributes[
                    IngestTelemetryAttributes.ATTEMPT_PHASE,
                ],
            )
            assertEquals(
                "queued",
                fallback.attributes[
                    IngestTelemetryAttributes.STAGE_KIND,
                ],
            )
            assertEquals(
                1L,
                stages.single {
                    it.attributes[
                        IngestTelemetryAttributes
                            .STAGE,
                    ] == "retry_wait"
                }
                    .count,
            )
            assertEquals(
                1L,
                metrics.single { it.name == "kusto.ingest.retry.count" }
                    .longSumData
                    .points
                    .single()
                    .value,
            )
        }

    @Test
    fun `streaming generic wrapper remains unchanged but timeout diagnosis uses its cause`() {
        tokenFailure = SocketTimeoutException("timed out")
        val streaming = StreamingIngestClient(apiClient, telemetry = telemetry)
        val thrown =
            assertThrows<IngestException> {
                runBlocking {
                    streaming.ingestAsync("db", "table", blob(), null)
                }
            }
        assertEquals(true, thrown.isPermanent)
        assertEquals(
            UploadErrorCode.SOURCE_SIZE_LIMIT_EXCEEDED.toString(),
            thrown.failureSubCode,
        )
        val attrs = attributes()
        assertEquals(
            "streaming_attempt",
            attrs[IngestTelemetryAttributes.FAILURE_STAGE],
        )
        assertEquals("timeout", attrs[IngestTelemetryAttributes.ERROR_CATEGORY])
        assertNull(attrs[IngestTelemetryAttributes.HTTP_STATUS])
        assertRoute("explicit_client", "explicit_client" to "streaming")
    }

    @Test
    fun `size routing retains observed reason on upload failure and short circuits policy`() {
        val policyCalls = AtomicInteger()
        val policy =
            object :
                ManagedStreamingPolicy by DefaultManagedStreamingPolicy() {
                override fun shouldDefaultToQueuedIngestion(
                    source: IngestionSource,
                    database: String,
                    table: String,
                    props: IngestRequestProperties?,
                ): Boolean {
                    policyCalls.incrementAndGet()
                    return false
                }
            }
        // Only one byte exists; preserve the SDK's available()-based routing behavior.
        val stream =
            object : ByteArrayInputStream(byteArrayOf(1)) {
                override fun available() = Int.MAX_VALUE
            }
        val managed =
            ManagedStreamingIngestClient(
                StreamingIngestClient(apiClient, telemetry = telemetry),
                queued,
                policy,
                telemetry = telemetry,
            )
        val thrown =
            assertThrows<IngestException> {
                runBlocking {
                    managed.ingestAsync(
                        "db",
                        "table",
                        StreamSource(stream, Format.csv),
                        null,
                    )
                }
            }
        assertSame(uploadFailure, thrown)
        assertEquals(0, policyCalls.get())
        assertEquals(1, uploads.get())
        assertEquals(0, requests.get())
        assertRoute("size_threshold", "size_threshold" to "queued")
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `successful streaming retains its selected reason even after a retry`(
        retry: Boolean,
    ) = runBlocking {
        responseBody = "{}"
        if (retry) tokenFailure = SocketTimeoutException("temporary")
        val policy =
            object :
                ManagedStreamingPolicy by DefaultManagedStreamingPolicy() {
                override val retryPolicy =
                    SimpleRetryPolicy(
                        Duration.ofMillis(1),
                        totalRetries = 1,
                    )

                override fun streamingErrorCallback(
                    source: IngestionSource,
                    database: String,
                    table: String,
                    props: IngestRequestProperties?,
                    failureDetails: ManagedStreamingRequestFailureDetails,
                ) {
                    tokenFailure = null
                }
            }
        val managed =
            ManagedStreamingIngestClient(
                StreamingIngestClient(apiClient, telemetry = telemetry),
                queued,
                policy,
                telemetry = telemetry,
            )
        // Blob exact size does not participate in the local available() check.
        val source = blob().apply { blobExactSize = Long.MAX_VALUE }
        managed.ingestAsync("db", "table", source, null)
        assertEquals(
            "streaming",
            attributes()[IngestTelemetryAttributes.INGEST_KIND],
        )
        assertEquals("success", attributes()[IngestTelemetryAttributes.OUTCOME])
        assertRoute("streaming_selected", "streaming_selected" to "streaming")
        assertEquals(0, uploads.get())
        val metrics = reader.collectAllMetrics()
        assertTrue(
            metrics.none {
                it.name == "kusto.ingest.streaming_fallback.count"
            },
        )
        assertEquals(
            if (retry) 1L else 0L,
            metrics.filter { it.name == "kusto.ingest.retry.count" }
                .flatMap { it.longSumData.points }
                .sumOf { it.value },
        )
    }
}
