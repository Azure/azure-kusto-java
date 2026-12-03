// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.telemetry

import com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestException
import com.microsoft.azure.kusto.ingest.v2.common.models.ExtendedIngestResponse
import com.microsoft.azure.kusto.ingest.v2.common.models.IngestKind
import com.microsoft.azure.kusto.ingest.v2.models.IngestResponse
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.metrics.data.MetricData
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.time.Clock
import java.time.Instant
import java.time.ZoneId
import java.time.ZoneOffset
import kotlin.test.assertEquals
import kotlin.test.assertNull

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
        runBlocking {
            record(IngestKind.STREAMING) { outer ->
                // Failed streaming attempt made on behalf of the outer call.
                runCatching {
                    record(IngestKind.STREAMING) {
                        throw IngestException("throttled", isPermanent = false)
                    }
                }
                outer.fellBackToQueued = true
                record(IngestKind.QUEUED) { response(IngestKind.QUEUED) }
            }
        }

        val points = countPoints(metricReader.collectAllMetrics())
        assertEquals(1, points.size)
        val point = points.single()
        assertEquals(1, point.value)
        assertEquals(
            IngestTelemetryAttributes.KIND_QUEUED,
            point.attributes[IngestTelemetryAttributes.INGEST_KIND],
        )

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
        val error =
            metrics.single { it.name == "kusto.ingest.errors" }
                .longSumData
                .points
                .single()
        assertEquals(
            "IngestException",
            error.attributes[IngestTelemetryAttributes.ERROR_TYPE],
        )
        assertEquals(
            true,
            error.attributes[IngestTelemetryAttributes.ERROR_PERMANENT],
        )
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
}
