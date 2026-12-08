// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.telemetry

import com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestException
import com.microsoft.azure.kusto.ingest.v2.common.models.ExtendedIngestResponse
import com.microsoft.azure.kusto.ingest.v2.common.models.IngestKind
import com.microsoft.azure.kusto.ingest.v2.models.IngestResponse
import com.microsoft.azure.kusto.ingest.v2.uploader.models.UploadErrorCode
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.metrics.data.MetricData
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.time.Clock
import java.time.Instant
import java.time.ZoneId
import java.time.ZoneOffset
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertSame
import kotlin.test.assertTrue

class IngestRecorderTest {
    private lateinit var spanExporter: InMemorySpanExporter
    private lateinit var metricReader: InMemoryMetricReader
    private lateinit var telemetry: IngestTelemetry

    @BeforeEach
    fun setup() {
        spanExporter = InMemorySpanExporter.create()
        metricReader = InMemoryMetricReader.create()
        telemetry =
            IngestTelemetry.create(
                OpenTelemetrySdk.builder()
                    .setTracerProvider(
                        SdkTracerProvider.builder()
                            .addSpanProcessor(
                                SimpleSpanProcessor
                                    .create(
                                        spanExporter,
                                    ),
                            )
                            .build(),
                    )
                    .setMeterProvider(
                        SdkMeterProvider.builder()
                            .registerMetricReader(
                                metricReader,
                            )
                            .build(),
                    )
                    .build(),
            )
    }

    private fun response(kind: IngestKind) =
        ExtendedIngestResponse(
            IngestResponse(ingestionOperationId = "op-1"),
            kind,
        )

    private suspend fun <T> record(
        kind: IngestKind,
        block: suspend (IngestRecorder.OutcomeAccumulator) -> T,
    ): T =
        IngestRecorder.record(
            telemetry = telemetry,
            advisor = null,
            spanName = "kusto.ingest",
            kind = kind,
            database = "db",
            table = "t",
            source = null,
        ) { _, outcome ->
            block(outcome)
        }

    private fun countPoints(metrics: Collection<MetricData>) =
        metrics.single { it.name == "kusto.ingest.count" }
            .longSumData
            .points

    @Test
    fun `nested calls are counted once and fallback reports the final kind`() {
        var bodyElapsedMs = 0.0
        val started = System.nanoTime()
        runBlocking {
            record(IngestKind.STREAMING) { outer ->
                val bodyStarted = System.nanoTime()
                repeat(2) {
                    runCatching {
                        record(IngestKind.STREAMING) {
                            delay(20)
                            throw IngestException(
                                "throttled",
                                isPermanent = false,
                            )
                        }
                    }
                    delay(20)
                }
                outer.fellBackToQueued = true
                val result =
                    record(IngestKind.QUEUED) {
                        delay(20)
                        response(IngestKind.QUEUED)
                    }
                bodyElapsedMs = (System.nanoTime() - bodyStarted) / 1_000_000.0
                result
            }
        }
        val elapsedMs = (System.nanoTime() - started) / 1_000_000.0

        val metrics = metricReader.collectAllMetrics()
        val points = countPoints(metrics)
        assertEquals(1, points.size)
        val point = points.single()
        assertEquals(1, point.value)
        assertEquals(
            IngestTelemetryAttributes.KIND_QUEUED,
            point.attributes[IngestTelemetryAttributes.INGEST_KIND],
        )
        val duration =
            metrics.single { it.name == "kusto.ingest.duration" }
                .histogramData
                .points
                .single()
        assertEquals(1L, duration.count)
        assertEquals(point.attributes, duration.attributes)
        // Includes both attempts, both retry waits and the queued fallback.
        assertTrue(duration.sum >= bodyElapsedMs)
        assertTrue(duration.sum <= elapsedMs)

        val spans = spanExporter.finishedSpanItems
        val root = spans.single { it.name == "kusto.ingest" }
        val children = spans.filter { it.parentSpanId == root.spanId }
        assertEquals(
            setOf("kusto.ingest.streaming", "kusto.ingest.queued"),
            children.map { it.name }.toSet(),
        )
        assertEquals(
            true,
            root.attributes[IngestTelemetryAttributes.FALLBACK_TO_QUEUED],
        )
        assertEquals(
            "op-1",
            root.attributes[IngestTelemetryAttributes.OPERATION_ID],
        )
    }

    @Test
    fun `failure is recorded with outcome and error type`() {
        assertThrows<IngestException> {
            runBlocking {
                record(IngestKind.QUEUED) {
                    throw IngestException("bad", isPermanent = true)
                }
            }
        }

        val metrics = metricReader.collectAllMetrics()
        assertEquals(
            IngestTelemetryAttributes.OUTCOME_FAILURE,
            countPoints(metrics)
                .single()
                .attributes[IngestTelemetryAttributes.OUTCOME],
        )
        val error = countPoints(metrics).single()
        val duration =
            metrics.single { it.name == "kusto.ingest.duration" }
                .histogramData
                .points
                .single()
        assertEquals(1L, duration.count)
        assertEquals(error.attributes, duration.attributes)
        assertEquals(
            "IngestException",
            error.attributes[IngestTelemetryAttributes.ERROR_TYPE],
        )
        assertNull(error.attributes[IngestTelemetryAttributes.ERROR_PERMANENT])
        assertFalse(metrics.any { it.name == "kusto.ingest.errors" })
    }

    @Test
    fun `failed fallback is reported as queued with the outer source size`() {
        assertThrows<IngestException> {
            runBlocking {
                record(IngestKind.STREAMING) { outer ->
                    outer.bytesSource = 100
                    outer.fellBackToQueued = true
                    record(IngestKind.QUEUED) { inner ->
                        if (inner.bytesSource < 0) inner.bytesSource = 0
                        throw IngestException("empty", isPermanent = true)
                    }
                }
            }
        }

        val point = countPoints(metricReader.collectAllMetrics()).single()
        assertEquals(
            IngestTelemetryAttributes.KIND_QUEUED,
            point.attributes[IngestTelemetryAttributes.INGEST_KIND],
        )
        val root =
            spanExporter.finishedSpanItems.single {
                it.name == "kusto.ingest"
            }
        assertEquals(
            100L,
            root.attributes[IngestTelemetryAttributes.SOURCE_BYTES],
        )
    }

    @Test
    fun `advisor failure does not fail the ingestion`() {
        // Evaluates on every call; the clock is read when a suggestion fires.
        val brokenClock =
            object : Clock() {
                override fun getZone(): ZoneId = ZoneOffset.UTC

                override fun withZone(zone: ZoneId?): Clock = this

                override fun instant(): Instant =
                    throw IllegalStateException("boom")
            }
        val advisor =
            IngestionAdvisor(
                IngestionAdvisorConfig(
                    windowSize = 1,
                    evaluationInterval = 1,
                ),
                telemetry,
                brokenClock,
            )

        val result = runBlocking {
            IngestRecorder.record(
                telemetry = telemetry,
                advisor = advisor,
                spanName = "kusto.ingest",
                kind = IngestKind.QUEUED,
                database = "db",
                table = "t",
                source = null,
            ) { _, _ ->
                response(IngestKind.QUEUED)
            }
        }

        assertEquals(IngestKind.QUEUED, result.ingestionType)
    }

    @Test
    fun `no active operation outside a recorded call`() {
        runBlocking { assertNull(IngestRecorder.currentOutcome()) }
    }

    @Test
    fun `http diagnostics do not change the thrown exception`() {
        val original = IngestException("Status: 429", isPermanent = true)
        val thrown =
            assertThrows<IngestException> {
                runBlocking {
                    record(IngestKind.QUEUED) {
                        IngestRecorder.recordStage(
                            IngestFailureStage.QUEUED_SUBMIT,
                        ) {
                            IngestRecorder.recordHttpFailure(429)
                            throw original
                        }
                    }
                }
            }
        assertSame(original, thrown)
        assertEquals(true, thrown.isPermanent)
        assertNull(thrown.failureCode)
        val attrs =
            countPoints(metricReader.collectAllMetrics())
                .single()
                .attributes
        assertEquals(
            "queued_submit",
            attrs[IngestTelemetryAttributes.FAILURE_STAGE],
        )
        assertEquals(
            "throttling",
            attrs[IngestTelemetryAttributes.ERROR_CATEGORY],
        )
        assertEquals(429L, attrs[IngestTelemetryAttributes.HTTP_STATUS])
    }

    @Test
    fun `recovered errors do not label a successful call as failed`() {
        runBlocking {
            record(IngestKind.STREAMING) {
                runCatching {
                    IngestRecorder.recordStage(
                        IngestFailureStage.STREAMING_ATTEMPT,
                    ) {
                        IngestRecorder.recordHttpFailure(503)
                        throw IngestException("temporary")
                    }
                }
                response(IngestKind.STREAMING)
            }
        }
        val attrs =
            countPoints(metricReader.collectAllMetrics())
                .single()
                .attributes
        assertEquals("success", attrs[IngestTelemetryAttributes.OUTCOME])
        assertNull(attrs[IngestTelemetryAttributes.FAILURE_STAGE])
        assertNull(attrs[IngestTelemetryAttributes.HTTP_STATUS])
    }

    @Test
    fun `failed fallback reports the terminal stage not a recovered http error`() {
        assertThrows<IngestException> {
            runBlocking {
                record(IngestKind.STREAMING) {
                    runCatching {
                        IngestRecorder.recordStage(
                            IngestFailureStage.STREAMING_ATTEMPT,
                        ) {
                            IngestRecorder.recordHttpFailure(429)
                            throw IngestException("throttled")
                        }
                    }
                    IngestRecorder.recordStage(
                        IngestFailureStage.PREPARE_UPLOAD,
                    ) {
                        throw IngestException("upload failed")
                    }
                }
            }
        }
        val attrs =
            countPoints(metricReader.collectAllMetrics())
                .single()
                .attributes
        assertEquals(
            "prepare_upload",
            attrs[IngestTelemetryAttributes.FAILURE_STAGE],
        )
        assertEquals("unknown", attrs[IngestTelemetryAttributes.ERROR_CATEGORY])
        assertNull(attrs[IngestTelemetryAttributes.HTTP_STATUS])
    }

    @Test
    fun `configuration failure retains its stage through upload wrapping`() {
        assertThrows<IngestException> {
            runBlocking {
                record(IngestKind.QUEUED) {
                    IngestRecorder.recordStage(
                        IngestFailureStage.PREPARE_UPLOAD,
                    ) {
                        try {
                            IngestRecorder.recordStage(
                                IngestFailureStage.CONFIGURATION,
                            ) {
                                throw IllegalStateException(
                                    "configuration unavailable",
                                )
                            }
                        } catch (ex: IllegalStateException) {
                            throw IngestException("upload failed", ex)
                        }
                    }
                }
            }
        }
        val attrs =
            countPoints(metricReader.collectAllMetrics())
                .single()
                .attributes
        assertEquals(
            "configuration",
            attrs[IngestTelemetryAttributes.FAILURE_STAGE],
        )
    }

    @Test
    fun `wrapped cancellation is not a terminal failure metric`() {
        val original =
            IngestException("wrapped", CancellationException("cancelled"))
        val thrown =
            assertThrows<IngestException> {
                runBlocking {
                    record(IngestKind.STREAMING) { throw original }
                }
            }
        assertSame(original, thrown)
        val metrics = metricReader.collectAllMetrics()
        val attrs = countPoints(metrics).single().attributes
        assertEquals("cancelled", attrs[IngestTelemetryAttributes.OUTCOME])
        val duration =
            metrics.single { it.name == "kusto.ingest.duration" }
                .histogramData
                .points
                .single()
        assertEquals(1L, duration.count)
        assertEquals(attrs, duration.attributes)
        assertNull(attrs[IngestTelemetryAttributes.ERROR_CATEGORY])
        assertEquals(
            0L,
            metrics.single { it.name == "kusto.ingest.active_operations" }
                .longSumData
                .points
                .sumOf { it.value },
        )
    }

    @Test
    fun `generic streaming size subcode is not trusted as a size diagnosis`() {
        assertThrows<IngestException> {
            runBlocking {
                record(IngestKind.STREAMING) {
                    IngestRecorder.recordStage(
                        IngestFailureStage.STREAMING_ATTEMPT,
                    ) {
                        throw IngestException(
                            "generic failure",
                            failureSubCode =
                            UploadErrorCode
                                .SOURCE_SIZE_LIMIT_EXCEEDED
                                .toString(),
                            isPermanent = true,
                        )
                    }
                }
            }
        }
        val attrs =
            countPoints(metricReader.collectAllMetrics())
                .single()
                .attributes
        assertEquals("unknown", attrs[IngestTelemetryAttributes.ERROR_CATEGORY])
        assertNull(attrs[IngestTelemetryAttributes.ERROR_PERMANENT])
    }
}
