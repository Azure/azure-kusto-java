// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.telemetry

import io.opentelemetry.api.OpenTelemetry
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.trace.StatusCode
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class IngestTelemetryTest {
    private lateinit var spanExporter: InMemorySpanExporter
    private lateinit var metricReader: InMemoryMetricReader
    private lateinit var telemetry: IngestTelemetry
    private lateinit var otel: OpenTelemetry

    @BeforeEach
    fun setup() {
        spanExporter = InMemorySpanExporter.create()
        metricReader = InMemoryMetricReader.create()

        otel =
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
                        .registerMetricReader(metricReader)
                        .build(),
                )
                .build()

        telemetry = IngestTelemetry.create(otel)
    }

    @Test
    fun `startSpan creates span with attributes`() {
        val attrs =
            Attributes.of(
                IngestTelemetryAttributes.DATABASE,
                "testdb",
                IngestTelemetryAttributes.TABLE,
                "testtable",
            )
        val span = telemetry.startSpan("kusto.ingest", attrs)
        span.end()

        val spans = spanExporter.finishedSpanItems
        assertEquals(1, spans.size)
        assertEquals("kusto.ingest", spans[0].name)
        assertEquals(
            "testdb",
            spans[0].attributes[IngestTelemetryAttributes.DATABASE],
        )
        assertEquals(
            "testtable",
            spans[0].attributes[IngestTelemetryAttributes.TABLE],
        )
    }

    @Test
    fun `recordException sets error status and attributes`() {
        val span = telemetry.startSpan("kusto.ingest.test")
        val ex = RuntimeException("test error")
        telemetry.recordException(span, ex, isPermanent = true)
        span.end()

        val spans = spanExporter.finishedSpanItems
        assertEquals(1, spans.size)
        assertEquals(StatusCode.ERROR, spans[0].status.statusCode)
        assertEquals(
            "RuntimeException",
            spans[0].attributes[IngestTelemetryAttributes.ERROR_TYPE],
        )
        assertEquals(
            true,
            spans[0].attributes[IngestTelemetryAttributes.ERROR_PERMANENT],
        )
    }

    @Test
    fun `metrics are recorded correctly`() {
        val attrs = Attributes.of(IngestTelemetryAttributes.DATABASE, "db1")
        telemetry.ingestCount.add(1, attrs)
        telemetry.ingestDuration.record(150.0, attrs)
        telemetry.bytesSent.add(1024, attrs)
        telemetry.errorCount.add(1, attrs)

        val metrics = metricReader.collectAllMetrics()
        assertTrue(metrics.isNotEmpty())
        val metricNames = metrics.map { it.name }.toSet()
        assertTrue("kusto.ingest.count" in metricNames)
        assertTrue("kusto.ingest.duration" in metricNames)
        assertTrue("kusto.ingest.bytes.sent" in metricNames)
        assertTrue("kusto.ingest.errors" in metricNames)
    }

    @Test
    fun `COGS metrics are recorded`() {
        telemetry.bytesSource.record(10000.0)
        telemetry.bytesCompressed.record(3000.0)
        telemetry.bytesWasted.add(500)
        telemetry.uploadDuration.record(200.0)
        telemetry.streamingFallbackCount.add(1)
        telemetry.batchSize.record(5.0)
        telemetry.pollCount.add(3)
        telemetry.retryCount.add(2)
        telemetry.suggestionCount.add(1)

        val metrics = metricReader.collectAllMetrics()
        val metricNames = metrics.map { it.name }.toSet()
        assertTrue("kusto.ingest.bytes.source" in metricNames)
        assertTrue("kusto.ingest.bytes.compressed" in metricNames)
        assertTrue("kusto.ingest.bytes.wasted" in metricNames)
        assertTrue("kusto.ingest.upload.duration" in metricNames)
        assertTrue("kusto.ingest.streaming_fallback.count" in metricNames)
        assertTrue("kusto.ingest.batch.size" in metricNames)
        assertTrue("kusto.ingest.poll.count" in metricNames)
        assertTrue("kusto.ingest.retry.count" in metricNames)
        assertTrue("kusto.ingest.suggestion.count" in metricNames)
    }

    @Test
    fun `noop telemetry creates without errors`() {
        val noopTelemetry = IngestTelemetry.create(OpenTelemetry.noop())
        // All operations should be safe no-ops
        noopTelemetry.ingestCount.add(1)
        noopTelemetry.ingestDuration.record(100.0)
        noopTelemetry.bytesSent.add(1024)
        val span = noopTelemetry.startSpan("test")
        assertNotNull(span)
        span.end()
    }
}
