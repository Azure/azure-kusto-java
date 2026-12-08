// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.telemetry

import com.microsoft.azure.kusto.ingest.v2.common.RetryDecision
import com.microsoft.azure.kusto.ingest.v2.common.SimpleRetryPolicy
import com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestException
import com.microsoft.azure.kusto.ingest.v2.common.models.ExtendedIngestResponse
import com.microsoft.azure.kusto.ingest.v2.common.models.IngestKind
import com.microsoft.azure.kusto.ingest.v2.common.runWithRetry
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
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.time.Clock
import java.time.Duration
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
    fun `shared stage timing separates retries and fallback without counting more calls`() {
        var retryBodyNanos = 0L
        runBlocking {
            record(IngestKind.STREAMING) { outer ->
                SimpleRetryPolicy(Duration.ofMillis(10), totalRetries = 2)
                    .runWithRetry(
                        action = { attempt ->
                            IngestRecorder.withAttempt(
                                if (attempt == 1u) {
                                    IngestAttemptPhase.INITIAL
                                } else {
                                    IngestAttemptPhase.RETRY
                                },
                            ) {
                                record(IngestKind.STREAMING) {
                                    IngestRecorder.recordStage(
                                        IngestFailureStage
                                            .STREAMING_ATTEMPT,
                                    ) {
                                        val started = System.nanoTime()
                                        delay(10)
                                        if (attempt > 1u) {
                                            retryBodyNanos +=
                                                System.nanoTime() -
                                                started
                                        }
                                        throw IngestException(
                                            "transient",
                                        )
                                    }
                                }
                            }
                        },
                        throwOnExhaustedRetries = false,
                    )
                outer.fellBackToQueued = true
                IngestRecorder.withAttempt(IngestAttemptPhase.FALLBACK) {
                    record(IngestKind.QUEUED) {
                        IngestRecorder.recordStage(
                            IngestFailureStage.QUEUED_SUBMIT,
                        ) {
                            response(IngestKind.QUEUED)
                        }
                    }
                }
            }
        }
        val metrics = metricReader.collectAllMetrics()
        assertEquals(1L, countPoints(metrics).single().value)
        val points =
            metrics.single { it.name == "kusto.ingest.stage.duration" }
                .histogramData
                .points
        fun point(stage: String, phase: String) =
            points.single {
                it.attributes[IngestTelemetryAttributes.STAGE] == stage &&
                    it.attributes[
                        IngestTelemetryAttributes
                            .ATTEMPT_PHASE,
                    ] == phase
            }
        val retry = point("streaming_request", "retry")
        assertEquals(1L, retry.count)
        assertTrue(retry.sum >= retryBodyNanos / 1_000_000.0)
        assertEquals(
            "failure",
            retry.attributes[IngestTelemetryAttributes.STAGE_OUTCOME],
        )
        assertEquals(
            "streaming",
            retry.attributes[IngestTelemetryAttributes.STAGE_KIND],
        )
        assertEquals(
            "queued",
            retry.attributes[IngestTelemetryAttributes.INGEST_KIND],
        )
        assertEquals(1L, point("retry_wait", "retry").count)
        assertEquals(
            "failure",
            point("streaming_request", "initial")
                .attributes[IngestTelemetryAttributes.STAGE_OUTCOME],
        )
        assertEquals(
            "success",
            point("queued_submit", "fallback")
                .attributes[IngestTelemetryAttributes.STAGE_OUTCOME],
        )
        assertTrue(
            points.all {
                it.attributes[IngestTelemetryAttributes.OUTCOME] ==
                    "success"
            },
        )
        assertTrue(
            points.all {
                it.attributes[IngestTelemetryAttributes.FAILURE_STAGE] ==
                    null
            },
        )
        val executions =
            spanExporter.finishedSpanItems.filter {
                it.name == "kusto.ingest.stage.streaming_request" &&
                    it.attributes[
                        IngestTelemetryAttributes
                            .ATTEMPT_PHASE,
                    ] == "retry"
            }
        assertEquals(2, executions.size)
        val attemptSpans =
            spanExporter.finishedSpanItems.filter {
                it.name == "kusto.ingest.streaming"
            }
        assertTrue(
            executions.all { execution ->
                attemptSpans.any { it.spanId == execution.parentSpanId }
            },
        )
    }

    @Test
    fun `failed upload retains inclusive configuration timing without duplicate upload metric`() {
        val original = IngestException("upload failed")
        val thrown =
            assertThrows<IngestException> {
                runBlocking {
                    record(IngestKind.QUEUED) {
                        IngestRecorder.recordStage(
                            IngestFailureStage.PREPARE_UPLOAD,
                            IngestStage.UPLOAD,
                        ) {
                            IngestRecorder.recordStage(
                                IngestFailureStage.CONFIGURATION,
                            ) {
                                delay(10)
                            }
                            throw original
                        }
                    }
                }
            }
        assertSame(original, thrown)
        val metrics = metricReader.collectAllMetrics()
        val upload =
            metrics.single { it.name == "kusto.ingest.upload.duration" }
                .histogramData
                .points
                .single()
        val stages =
            metrics.single { it.name == "kusto.ingest.stage.duration" }
                .histogramData
                .points
        val configuration = stages.single()
        assertEquals(
            "configuration",
            configuration.attributes[IngestTelemetryAttributes.STAGE],
        )
        assertEquals(
            "success",
            configuration.attributes[
                IngestTelemetryAttributes.STAGE_OUTCOME,
            ],
        )
        assertEquals(
            "failure",
            configuration.attributes[IngestTelemetryAttributes.OUTCOME],
        )
        assertEquals(
            "failure",
            upload.attributes[IngestTelemetryAttributes.STAGE_OUTCOME],
        )
        assertEquals(1L, upload.count)
        assertTrue(upload.sum >= configuration.sum)
        assertNull(
            configuration.attributes[
                IngestTelemetryAttributes.FAILURE_STAGE,
            ],
        )
        val spans = spanExporter.finishedSpanItems
        assertEquals(
            spans.single { it.name == "kusto.ingest.stage.upload" }.spanId,
            spans.single { it.name == "kusto.ingest.stage.configuration" }
                .parentSpanId,
        )
    }

    @Test
    fun `cancelled retry delay is measured without starting another attempt`() =
        runBlocking {
            var attempts = 0
            val job =
                launch(start = CoroutineStart.UNDISPATCHED) {
                    record(IngestKind.STREAMING) {
                        SimpleRetryPolicy(
                            Duration.ofSeconds(30),
                            totalRetries = 1,
                        )
                            .runWithRetry(
                                action = {
                                    attempts++
                                    throw IngestException(
                                        "retry",
                                    )
                                },
                            )
                    }
                }
            job.cancelAndJoin()
            assertEquals(1, attempts)
            val metrics = metricReader.collectAllMetrics()
            val wait =
                metrics.single {
                    it.name == "kusto.ingest.stage.duration"
                }
                    .histogramData
                    .points
                    .single()
            assertEquals(
                "retry_wait",
                wait.attributes[IngestTelemetryAttributes.STAGE],
            )
            assertEquals(
                "retry",
                wait.attributes[IngestTelemetryAttributes.ATTEMPT_PHASE],
            )
            assertEquals(
                "cancelled",
                wait.attributes[IngestTelemetryAttributes.STAGE_OUTCOME],
            )
            assertEquals(
                "cancelled",
                wait.attributes[IngestTelemetryAttributes.OUTCOME],
            )
            assertEquals(1L, wait.count)
            assertEquals(
                0L,
                metrics.single {
                    it.name == "kusto.ingest.active_operations"
                }
                    .longSumData
                    .points
                    .sumOf { it.value },
            )
        }

    @Test
    fun `immediate retries do not invent retry wait time or alter callback order`() =
        runBlocking {
            val events = mutableListOf<String>()
            record(IngestKind.STREAMING) {
                val result =
                    SimpleRetryPolicy(
                        Duration.ofSeconds(30),
                        totalRetries = 1,
                    )
                        .runWithRetry(
                            action = { attempt ->
                                events += "attempt-$attempt"
                                if (attempt == 1u) {
                                    throw IngestException(
                                        "retry",
                                    )
                                }
                                response(IngestKind.STREAMING)
                            },
                            shouldRetry = { _, _, _ ->
                                RetryDecision
                                    .ContinueWithoutDelay
                            },
                            onRetry = { _, _, _ ->
                                events += "retry"
                            },
                        )
                assertEquals(IngestKind.STREAMING, result?.ingestionType)
            }
            assertEquals(listOf("attempt-1", "retry", "attempt-2"), events)
            assertFalse(
                metricReader.collectAllMetrics().any {
                    it.name == "kusto.ingest.stage.duration"
                },
            )
        }

    @Test
    fun `stage timing outside an active recording is a pass through`() =
        runBlocking {
            val expected = Any()
            val result =
                IngestRecorder.withAttempt(IngestAttemptPhase.RETRY) {
                    IngestRecorder.recordStage(
                        IngestFailureStage.VALIDATION,
                    ) {
                        expected
                    }
                }
            assertSame(expected, result)
            assertTrue(metricReader.collectAllMetrics().isEmpty())
            assertTrue(spanExporter.finishedSpanItems.isEmpty())
        }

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
