// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.telemetry

import com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestException
import com.microsoft.azure.kusto.ingest.v2.common.models.IngestKind
import io.mockk.mockk
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.metrics.InstrumentType
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.metrics.data.AggregationTemporality
import io.opentelemetry.sdk.metrics.export.AggregationTemporalitySelector
import io.opentelemetry.sdk.resources.Resource
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.double
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class KustoMetricExporterTest {
    @Test
    fun `stage export separates recovered execution failure from final success`() {
        val reader =
            InMemoryMetricReader.builder()
                .setAggregationTemporalitySelector(
                    AggregationTemporalitySelector.deltaPreferred(),
                )
                .build()
        val provider =
            SdkMeterProvider.builder().registerMetricReader(reader).build()
        OpenTelemetrySdk.builder().setMeterProvider(provider).build().use { sdk,
            ->
            val telemetry = IngestTelemetry.createOwned(sdk)
            runBlocking {
                IngestRecorder.record(
                    telemetry,
                    null,
                    "kusto.ingest",
                    IngestKind.STREAMING,
                    "db",
                    "table",
                    null,
                ) { _, _ ->
                    runCatching {
                        IngestRecorder.recordStage(
                            IngestFailureStage.STREAMING_ATTEMPT,
                        ) {
                            throw IngestException("recovered")
                        }
                    }
                    IngestRecorder.withAttempt(IngestAttemptPhase.RETRY) {
                        IngestRecorder.recordStage(
                            IngestFailureStage.STREAMING_ATTEMPT,
                        ) {
                            "accepted"
                        }
                    }
                }
            }
            val metrics = reader.collectAllMetrics()
            val exporter = KustoMetricExporter(mockk(), mockk(), "db")
            for (
            name in
            listOf("kusto.ingest.count", "kusto.ingest.duration")
            ) {
                for (
                json in
                exporter.metricToJsonRows(
                    metrics.single { it.name == name },
                )
                ) {
                    val attributes =
                        Json.parseToJsonElement(json)
                            .jsonObject["MetricAttributes"]!!
                            .jsonObject
                    assertEquals(
                        "explicit_client",
                        attributes["kusto.ingest.route.reason"]!!
                            .jsonPrimitive
                            .content,
                    )
                }
            }
            val rows =
                exporter
                    .metricToJsonRows(
                        metrics.single {
                            it.name == "kusto.ingest.stage.duration"
                        },
                    )
                    .map { Json.parseToJsonElement(it).jsonObject }
                    .filter { it.name().endsWith("_bucket") }
            val totals =
                rows.filter {
                    it["MetricAttributes"]!!
                        .jsonObject["le"]!!
                        .jsonPrimitive
                        .content == "+Inf"
                }
            assertEquals(2, totals.size)
            assertEquals(
                setOf("initial", "retry"),
                totals.map {
                    it["MetricAttributes"]!!
                        .jsonObject[
                        "kusto.ingest.attempt.phase",
                    ]!!
                        .jsonPrimitive
                        .content
                }
                    .toSet(),
            )
            for (row in totals) {
                val attrs = row["MetricAttributes"]!!.jsonObject
                assertEquals(
                    "success",
                    attrs["kusto.ingest.outcome"]!!.jsonPrimitive.content,
                )
                assertEquals(
                    "streaming_request",
                    attrs["kusto.ingest.stage"]!!.jsonPrimitive.content,
                )
                assertEquals(
                    "streaming",
                    attrs["kusto.ingest.stage.kind"]!!.jsonPrimitive.content,
                )
                val phase =
                    attrs["kusto.ingest.attempt.phase"]!!
                        .jsonPrimitive
                        .content
                assertEquals(
                    if (phase == "initial") "failure" else "success",
                    attrs["kusto.ingest.stage.outcome"]!!
                        .jsonPrimitive
                        .content,
                )
                assertEquals(
                    "delta",
                    attrs["otel.aggregation.temporality"]!!
                        .jsonPrimitive
                        .content,
                )
                assertEquals(1.0, row.value())
            }
        }
    }

    @Test
    fun `submission latency buckets retain thresholds and overflow in kusto`() {
        val reader =
            InMemoryMetricReader.builder()
                .setAggregationTemporalitySelector(
                    AggregationTemporalitySelector.deltaPreferred(),
                )
                .build()
        val provider =
            SdkMeterProvider.builder().registerMetricReader(reader).build()
        OpenTelemetrySdk.builder().setMeterProvider(provider).build().use { sdk,
            ->
            val telemetry = IngestTelemetry.createOwned(sdk)
            val attrs =
                Attributes.builder()
                    .put(IngestTelemetryAttributes.OUTCOME, "success")
                    .put(
                        IngestTelemetryAttributes.CLIENT_KIND,
                        "managed_streaming",
                    )
                    .put(
                        IngestTelemetryAttributes.INGEST_KIND,
                        "queued",
                    )
                    .build()
            listOf(500.0, 1_000.0, 15_000.0, 60_000.0, 300_001.0).forEach {
                telemetry.ingestDuration.record(it, attrs)
            }
            val metric =
                reader.collectAllMetrics().single {
                    it.name == "kusto.ingest.duration"
                }
            val buckets =
                KustoMetricExporter(mockk(), mockk(), "db")
                    .metricToJsonRows(metric)
                    .map { Json.parseToJsonElement(it).jsonObject }
                    .filter {
                        it.name() == "kusto.ingest.duration_bucket"
                    }
            fun atOrBelow(bound: String) =
                buckets.single {
                    it["MetricAttributes"]!!
                        .jsonObject["le"]!!
                        .jsonPrimitive
                        .content == bound
                }
                    .value()

            assertEquals(2.0, atOrBelow("1000.0"))
            assertEquals(3.0, atOrBelow("30000.0"))
            assertEquals(4.0, atOrBelow("60000.0"))
            assertEquals(5.0, atOrBelow("+Inf"))
            for (bucket in buckets) {
                assertEquals("ms", bucket["MetricUnit"]!!.jsonPrimitive.content)
                val exported = bucket["MetricAttributes"]!!.jsonObject
                assertEquals(
                    "success",
                    exported["kusto.ingest.outcome"]!!.jsonPrimitive.content,
                )
                assertEquals(
                    "managed_streaming",
                    exported["kusto.ingest.client_kind"]!!
                        .jsonPrimitive
                        .content,
                )
                assertEquals(
                    "queued",
                    exported["kusto.ingest.kind"]!!.jsonPrimitive.content,
                )
                assertEquals(
                    "delta",
                    exported["otel.aggregation.temporality"]!!
                        .jsonPrimitive
                        .content,
                )
            }
        }
    }

    @Test
    fun `histogram buckets preserve bounds totals attributes and delta intervals`() {
        val reader =
            InMemoryMetricReader.builder()
                .setAggregationTemporalitySelector(
                    AggregationTemporalitySelector.deltaPreferred(),
                )
                .build()
        val resourceAttrs =
            Attributes.builder()
                .put("service.name", "test-ingester")
                .build()
        val provider =
            SdkMeterProvider.builder()
                .setResource(Resource.create(resourceAttrs))
                .registerMetricReader(reader)
                .build()
        OpenTelemetrySdk.builder().setMeterProvider(provider).build().use { sdk,
            ->
            val histogram =
                sdk.getMeter("test")
                    .histogramBuilder("test.duration")
                    .setUnit("ms")
                    .setExplicitBucketBoundariesAdvice(
                        listOf(10.0, 100.0),
                    )
                    .build()
            val attrs =
                Attributes.builder().put("kusto.table", "events").build()
            histogram.record(5.0, attrs)
            histogram.record(10.0, attrs)
            histogram.record(50.0, attrs)
            histogram.record(200.0, attrs)
            val exporter = KustoMetricExporter(mockk(), mockk(), "db")
            val metric = reader.collectAllMetrics().single()
            val rows =
                exporter.metricToJsonRows(metric).map {
                    Json.parseToJsonElement(it).jsonObject
                }
            val buckets =
                rows.filter {
                    it["MetricName"]?.jsonPrimitive?.content ==
                        "test.duration_bucket"
                }
            assertEquals(
                listOf("10.0", "100.0", "+Inf"),
                buckets.map {
                    it["MetricAttributes"]!!
                        .jsonObject["le"]!!
                        .jsonPrimitive
                        .content
                },
            )
            assertEquals(listOf(2.0, 3.0, 4.0), buckets.map { it.value() })
            assertEquals(
                265.0,
                rows.single { it.name() == "test.duration_sum" }.value(),
            )
            assertEquals(
                4.0,
                rows.single { it.name() == "test.duration_count" }.value(),
            )
            assertEquals(
                5.0,
                rows.single { it.name() == "test.duration_min" }.value(),
            )
            assertEquals(
                200.0,
                rows.single { it.name() == "test.duration_max" }.value(),
            )
            for (bucket in buckets) {
                val bucketAttrs = bucket["MetricAttributes"]!!.jsonObject
                assertEquals(
                    "events",
                    bucketAttrs["kusto.table"]!!.jsonPrimitive.content,
                )
                assertEquals(
                    "delta",
                    bucketAttrs["otel.aggregation.temporality"]!!
                        .jsonPrimitive
                        .content,
                )
                assertEquals(
                    "test-ingester",
                    bucket["ResourceAttributes"]!!
                        .jsonObject["service.name"]!!
                        .jsonPrimitive
                        .content,
                )
                assertEquals(rows.first()["Timestamp"], bucket["Timestamp"])
            }
            histogram.record(5.0, attrs)
            val nextRows =
                exporter
                    .metricToJsonRows(
                        reader.collectAllMetrics().single(),
                    )
                    .map { Json.parseToJsonElement(it).jsonObject }
            assertEquals(
                listOf(1.0, 1.0, 1.0),
                nextRows
                    .filter { it.name() == "test.duration_bucket" }
                    .map { it.value() },
            )
            assertEquals(
                AggregationTemporality.DELTA,
                exporter.getAggregationTemporality(InstrumentType.HISTOGRAM),
            )
        }
    }

    @Test
    fun `counter diagnostics are preserved in direct kusto rows`() {
        val reader = InMemoryMetricReader.create()
        val provider =
            SdkMeterProvider.builder().registerMetricReader(reader).build()
        OpenTelemetrySdk.builder().setMeterProvider(provider).build().use { sdk,
            ->
            val telemetry = IngestTelemetry.create(sdk)
            val attrs =
                Attributes.builder()
                    .put(IngestTelemetryAttributes.OUTCOME, "failure")
                    .put(
                        IngestTelemetryAttributes.FAILURE_STAGE,
                        "queued_submit",
                    )
                    .put(
                        IngestTelemetryAttributes.ERROR_CATEGORY,
                        "authorization",
                    )
                    .put(IngestTelemetryAttributes.HTTP_STATUS, 403L)
                    .build()
            telemetry.ingestCount.add(1, attrs)
            val rows =
                KustoMetricExporter(mockk(), mockk(), "db")
                    .metricToJsonRows(
                        reader.collectAllMetrics().single(),
                    )
            assertEquals(1, rows.size)
            val row = Json.parseToJsonElement(rows.single()).jsonObject
            val exported = row["MetricAttributes"]!!.jsonObject
            assertEquals(
                "authorization",
                exported["kusto.error.category"]!!.jsonPrimitive.content,
            )
            assertEquals(
                "403",
                exported["http.response.status_code"]!!
                    .jsonPrimitive
                    .content,
            )
            assertEquals(1.0, row.value())
            assertTrue(row.name() == "kusto.ingest.count")
        }
    }

    private fun JsonObject.name(): String =
        this["MetricName"]!!.jsonPrimitive.content

    private fun JsonObject.value(): Double =
        this["MetricValue"]!!.jsonPrimitive.double
}
