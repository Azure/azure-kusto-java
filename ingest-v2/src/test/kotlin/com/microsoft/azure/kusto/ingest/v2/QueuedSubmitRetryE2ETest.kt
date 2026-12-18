// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2

import com.microsoft.azure.kusto.ingest.v2.apis.DefaultApi
import com.microsoft.azure.kusto.ingest.v2.client.QueuedIngestClient
import com.microsoft.azure.kusto.ingest.v2.common.ConfigurationCache
import com.microsoft.azure.kusto.ingest.v2.common.DefaultConfigurationCache
import com.microsoft.azure.kusto.ingest.v2.common.SimpleRetryPolicy
import com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestException
import com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestOutcomeUnknownException
import com.microsoft.azure.kusto.ingest.v2.common.models.ClientDetails
import com.microsoft.azure.kusto.ingest.v2.common.models.IngestRequestPropertiesBuilder
import com.microsoft.azure.kusto.ingest.v2.common.models.mapping.IngestionMapping
import com.microsoft.azure.kusto.ingest.v2.models.BlobStatus
import com.microsoft.azure.kusto.ingest.v2.models.Format
import com.microsoft.azure.kusto.ingest.v2.models.IngestRequestProperties
import com.microsoft.azure.kusto.ingest.v2.source.BlobSource
import com.microsoft.azure.kusto.ingest.v2.source.CompressionType
import com.microsoft.azure.kusto.ingest.v2.source.StreamSource
import com.microsoft.azure.kusto.ingest.v2.uploader.ManagedUploader
import io.ktor.client.engine.HttpClientEngine
import io.ktor.client.engine.HttpClientEngineBase
import io.ktor.client.engine.HttpClientEngineConfig
import io.ktor.client.engine.callContext
import io.ktor.client.engine.java.Java
import io.ktor.client.request.HttpRequestData
import io.ktor.client.request.HttpResponseData
import io.ktor.http.HeadersBuilder
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpMethod
import io.ktor.http.HttpProtocolVersion
import io.ktor.http.HttpStatusCode
import io.ktor.http.content.OutgoingContent
import io.ktor.http.content.TextContent
import io.ktor.util.date.GMTDate
import io.ktor.utils.io.ByteReadChannel
import io.ktor.utils.io.InternalAPI
import io.ktor.utils.io.toByteArray
import io.mockk.coEvery
import io.mockk.mockk
import kotlinx.coroutines.runBlocking
import org.awaitility.Awaitility
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import java.io.ByteArrayInputStream
import java.net.ConnectException
import java.net.SocketTimeoutException
import java.time.Duration
import java.time.Instant
import java.util.Collections
import java.util.UUID

/**
 * Live tests for retrying the queued ingestion submit to the Data Management
 * service. Failures are injected in front of the real HTTP engine, so the real
 * service, authentication and ingestion pipeline are exercised.
 */
@Execution(ExecutionMode.CONCURRENT)
class QueuedSubmitRetryE2ETest :
    IngestV2TestBase(QueuedSubmitRetryE2ETest::class.java) {

    private enum class Fault {
        /** Answer with a 503 marked transient, without calling the service. */
        TRANSIENT_SERVICE_ERROR,

        /** Fail as if the connection could not be opened. */
        CONNECTION_REFUSED,

        /** Let the service accept the request, then drop its response. */
        RESPONSE_LOST,
    }

    /** One queued-submit request that reached the service, and its reply. */
    private data class ServiceCall(val status: Int, val responseBody: String)

    /**
     * Applies [faults] to the first authenticated queued-submit requests and
     * forwards everything else to the real engine, recording what was sent.
     */
    private class FaultInjectingEngine(
        private val delegate: HttpClientEngine,
        faults: List<Fault>,
    ) : HttpClientEngineBase("fault-injecting") {
        private val pending =
            Collections.synchronizedList(faults.toMutableList())
        val submitBodies: MutableList<String> =
            Collections.synchronizedList(mutableListOf())
        val serviceCalls: MutableList<ServiceCall> =
            Collections.synchronizedList(mutableListOf())

        override val config: HttpClientEngineConfig = delegate.config
        override val supportedCapabilities = delegate.supportedCapabilities

        @OptIn(InternalAPI::class)
        override suspend fun execute(data: HttpRequestData): HttpResponseData {
            if (
                data.method != HttpMethod.Post ||
                !data.url.encodedPath.contains("/ingestion/queued/")
            ) {
                return delegate.execute(data)
            }
            // A first try may go out without a token and get a 401 challenge;
            // only requests carrying the token count as submissions.
            if (data.headers[HttpHeaders.Authorization] == null) {
                return delegate.execute(data)
            }
            val body =
                when (val content = data.body) {
                    is TextContent -> content.text
                    is OutgoingContent.ByteArrayContent ->
                        String(content.bytes())
                    else ->
                        throw AssertionError(
                            "Unexpected submit body type ${content::class}",
                        )
                }
            check(body.isNotBlank()) { "Queued submit body is empty" }
            submitBodies += body

            return when (pending.removeFirstOrNull()) {
                Fault.CONNECTION_REFUSED ->
                    throw ConnectException("Connection refused (injected)")
                Fault.TRANSIENT_SERVICE_ERROR ->
                    HttpResponseData(
                        HttpStatusCode.ServiceUnavailable,
                        GMTDate(),
                        HeadersBuilder()
                            .apply {
                                append(
                                    HttpHeaders.ContentType,
                                    "application/json",
                                )
                            }
                            .build(),
                        HttpProtocolVersion.HTTP_1_1,
                        ByteReadChannel(
                            """{"error":{"code":"ServiceUnavailable",""" +
                                """"message":"injected","@permanent":false}}""",
                        ),
                        callContext(),
                    )
                Fault.RESPONSE_LOST -> {
                    val response = delegate.execute(data)
                    serviceCalls += ServiceCall(response.statusCode.value, "")
                    (response.body as? ByteReadChannel)?.cancel(null)
                    throw SocketTimeoutException("Response lost (injected)")
                }
                null -> {
                    // Read the reply to record it, then hand the SDK a copy.
                    val response = delegate.execute(data)
                    val bytes = (response.body as ByteReadChannel).toByteArray()
                    serviceCalls +=
                        ServiceCall(
                            response.statusCode.value,
                            String(bytes),
                        )
                    HttpResponseData(
                        response.statusCode,
                        response.requestTime,
                        response.headers,
                        response.version,
                        ByteReadChannel(bytes),
                        response.callContext,
                    )
                }
            }
        }

        override fun close() {
            delegate.close()
            super.close()
        }
    }

    private class Harness(
        val client: QueuedIngestClient,
        val engine: FaultInjectingEngine,
    ) : AutoCloseable {
        override fun close() {
            try {
                client.close()
            } finally {
                engine.close()
            }
        }
    }

    private fun harness(
        faults: List<Fault> = emptyList(),
        configuration: ConfigurationCache? = null,
    ): Harness {
        val clientDetails = ClientDetails.createDefault()
        val engine = FaultInjectingEngine(Java.create(), faults)
        val apiClient =
            object :
                KustoBaseApiClient(
                    dmUrl = dmEndpoint,
                    tokenCredential = tokenProvider,
                    skipSecurityChecks = true,
                    clientDetails = clientDetails,
                ) {
                override val api: DefaultApi by lazy {
                    DefaultApi(
                        baseUrl = dmEndpoint,
                        httpClientEngine = engine,
                        httpClientConfig = setupConfig,
                    )
                }
            }
        val effectiveConfiguration =
            configuration
                ?: DefaultConfigurationCache(
                    dmUrl = dmEndpoint,
                    tokenCredential = tokenProvider,
                    skipSecurityChecks = true,
                    clientDetails = clientDetails,
                )
        val uploader =
            ManagedUploader.builder()
                .withConfigurationCache(effectiveConfiguration)
                .withTokenCredential(tokenProvider)
                .build()
        return Harness(
            QueuedIngestClient(
                apiClient = apiClient,
                cachedConfiguration = effectiveConfiguration,
                uploader = uploader,
                shouldDisposeUploader = true,
                // Two retries, no waiting, so tests stay fast.
                submitRetryPolicy = SimpleRetryPolicy(Duration.ZERO, 2),
            ),
            engine,
        )
    }

    private fun recordsSource(count: Int): StreamSource {
        val lines =
            (1..count).joinToString("\n") {
                """{"timestamp":"${Instant.now()}","deviceId":"${UUID.randomUUID()}",""" +
                    """"messageId":"${UUID.randomUUID()}","temperature":$it.5,""" +
                    """"humidity":40.0,"format":"json"}"""
            }
        return StreamSource(
            stream = ByteArrayInputStream(lines.toByteArray()),
            format = Format.json,
            sourceCompression = CompressionType.NONE,
        )
    }

    private fun mappedProperties(): IngestRequestProperties =
        IngestRequestPropertiesBuilder.create()
            .withIngestionMapping(
                IngestionMapping(
                    "${targetTable}_mapping",
                    IngestionMapping.IngestionMappingType.JSON,
                ),
            )
            .withEnableTracking(true)
            .build()

    private fun useShortBatching() {
        adminClusterClient.executeMgmt(
            database,
            ".alter table $targetTable policy ingestionbatching " +
                "'{\"MaximumBatchingTimeSpan\":\"00:00:10\"}'",
        )
    }

    private fun rowCount(): Long {
        val results =
            adminClusterClient
                .executeQuery(database, "$targetTable | count")
                .primaryResults
        results.next()
        return results.getLong("Count")
    }

    /**
     * Waits for exactly [expected] rows, then keeps watching for longer than
     * the 10 s batching window so a duplicate landing in a later batch is
     * caught. Fails at once on any extra row.
     */
    private fun awaitExactRowCount(expected: Long) {
        val watchWindow = Duration.ofSeconds(30)
        var reachedAt: Instant? = null
        Awaitility.await()
            .atMost(Duration.ofMinutes(3).plus(watchWindow))
            .pollInterval(Duration.ofSeconds(5))
            .until {
                val count =
                    try {
                        rowCount()
                    } catch (e: Exception) {
                        logger.warn(
                            "Row count query failed, retrying",
                            e,
                        )
                        return@until false
                    }
                if (count > expected) {
                    throw AssertionError(
                        "Expected $expected rows but found $count: data was ingested more than once",
                    )
                }
                if (count < expected) return@until false
                val since =
                    reachedAt ?: Instant.now().also { reachedAt = it }
                Duration.between(since, Instant.now()) >= watchWindow
            }
    }

    @Test
    fun `E2E - transient submit failures are retried and data lands exactly once`(): Unit = runBlocking {
        useShortBatching()
        val records = 5
        harness(listOf(Fault.TRANSIENT_SERVICE_ERROR, Fault.CONNECTION_REFUSED))
            .use { h ->
                val response =
                    h.client.ingestAsync(
                        database,
                        targetTable,
                        recordsSource(records),
                        mappedProperties(),
                    )

                // Two injected failures, then one real submit. Every
                // attempt resends the identical request (no new upload),
                // and the service accepted exactly one.
                assertEquals(3, h.engine.submitBodies.size)
                assertEquals(1, h.engine.submitBodies.toSet().size)
                assertEquals(
                    listOf(200),
                    h.engine.serviceCalls.map { it.status },
                )

                val status =
                    h.client.pollUntilCompletion(
                        database = database,
                        table = targetTable,
                        operationId =
                        response.ingestResponse
                            .ingestionOperationId!!,
                        pollingInterval = Duration.ofSeconds(2),
                        timeout = Duration.ofMinutes(3),
                    )
                assertTrue(
                    status.details?.all {
                        it.status == BlobStatus.Status.Succeeded
                    } == true,
                    "Expected the blob to succeed: ${status.details}",
                )
            }
        awaitExactRowCount(records.toLong())
    }

    @Test
    fun `E2E - lost response after acceptance is reported, not resubmitted`(): Unit = runBlocking {
        useShortBatching()
        val records = 3
        harness(listOf(Fault.RESPONSE_LOST)).use { h ->
            val error =
                assertThrows<IngestException> {
                    runBlocking {
                        h.client.ingestAsync(
                            database,
                            targetTable,
                            recordsSource(records),
                            mappedProperties(),
                        )
                    }
                }

            assertTrue(
                error.message.contains("outcome is unknown"),
                error.message,
            )
            assertTrue(error is IngestOutcomeUnknownException, "$error")
            assertEquals(true, error.isPermanent)
            // The service accepted the only request; no second one sent.
            assertEquals(1, h.engine.submitBodies.size)
            assertEquals(listOf(200), h.engine.serviceCalls.map { it.status })
        }
        // The accepted request still ingests the data, exactly once.
        awaitExactRowCount(records.toLong())
    }

    @Test
    fun `E2E - permanent submit rejection is not retried`(): Unit =
        runBlocking {
            // The service accepts at most 20 blobs per request. Hide that limit
            // from the client so the service itself rejects the request.
            val configuration = mockk<ConfigurationCache>(relaxed = true)
            coEvery { configuration.getConfiguration() } throws
                IllegalStateException("use client defaults")
            val blobs =
                (1..21).map {
                    BlobSource(
                        "https://kustosamplefiles.blob.core.windows.net/jsonsamplefiles/missing-$it.json",
                        format = Format.json,
                    )
                }

            harness(configuration = configuration).use { h ->
                val error =
                    assertThrows<IngestException> {
                        runBlocking {
                            h.client.ingestAsync(
                                database,
                                targetTable,
                                blobs,
                                null,
                            )
                        }
                    }

                assertEquals(400, error.failureCode)
                assertEquals(true, error.isPermanent)
                assertTrue(
                    error.message.contains("too many blobs"),
                    error.message,
                )
                assertEquals(
                    listOf(400),
                    h.engine.serviceCalls.map { it.status },
                )
            }
        }

    @Test
    fun `E2E - service-reported transient errors are retried per policy`(): Unit = runBlocking {
        // The DM currently answers an unknown database with 503
        // "@permanent": false. Follow its flag, so the test still holds if
        // the service starts reporting this as permanent.
        harness().use { h ->
            val error =
                assertThrows<IngestException> {
                    runBlocking {
                        h.client.ingestAsync(
                            "NoSuchDatabase_${UUID.randomUUID().toString().take(8)}",
                            targetTable,
                            listOf(
                                BlobSource(
                                    "https://kustosamplefiles.blob.core.windows.net/jsonsamplefiles/multilined.json",
                                    format = Format.multijson,
                                ),
                            ),
                            null,
                        )
                    }
                }

            val calls = h.engine.serviceCalls
            // Expect what the service's own reply asks for, not what the SDK
            // concluded, so a misread flag still fails the test.
            val serviceSaysTransient =
                calls.first().status == 429 ||
                    Regex(""""@permanent"\s*:\s*false""")
                        .containsMatchIn(calls.first().responseBody)
            if (serviceSaysTransient) {
                // One attempt plus the policy's 2 retries, all the same reply.
                assertEquals(3, calls.size, "$calls")
                assertEquals(1, calls.map { it.status }.toSet().size, "$calls")
                assertFalse(error.isPermanent == true, error.message)
            } else {
                assertEquals(1, calls.size, "$calls")
                assertTrue(error.isPermanent == true, error.message)
            }
        }
    }
}
