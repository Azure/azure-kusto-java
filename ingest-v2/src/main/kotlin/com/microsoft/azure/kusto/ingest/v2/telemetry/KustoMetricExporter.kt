// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.telemetry

import com.microsoft.azure.kusto.ingest.v2.KustoBaseApiClient
import com.microsoft.azure.kusto.ingest.v2.common.models.IngestRequestPropertiesBuilder
import com.microsoft.azure.kusto.ingest.v2.common.models.withFormatFromSource
import com.microsoft.azure.kusto.ingest.v2.models.Blob
import com.microsoft.azure.kusto.ingest.v2.models.Format
import com.microsoft.azure.kusto.ingest.v2.models.IngestRequest
import com.microsoft.azure.kusto.ingest.v2.source.CompressionType
import com.microsoft.azure.kusto.ingest.v2.source.StreamSource
import com.microsoft.azure.kusto.ingest.v2.uploader.IUploader
import io.opentelemetry.sdk.common.CompletableResultCode
import io.opentelemetry.sdk.metrics.InstrumentType
import io.opentelemetry.sdk.metrics.data.AggregationTemporality
import io.opentelemetry.sdk.metrics.data.DoublePointData
import io.opentelemetry.sdk.metrics.data.HistogramPointData
import io.opentelemetry.sdk.metrics.data.LongPointData
import io.opentelemetry.sdk.metrics.data.MetricData
import io.opentelemetry.sdk.metrics.data.MetricDataType
import io.opentelemetry.sdk.metrics.export.AggregationTemporalitySelector
import io.opentelemetry.sdk.metrics.export.MetricExporter
import kotlinx.coroutines.runBlocking
import org.slf4j.LoggerFactory
import java.io.ByteArrayInputStream
import java.net.InetAddress
import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter

/**
 * OTel [MetricExporter] that ingests metric data points directly into an Azure
 * Data Explorer **OTELMetrics** table. Reuses the same DM connection and blob
 * upload path as the ingestion client.
 *
 * Column names follow the official ADX OTel Connector schema:
 * https://learn.microsoft.com/en-us/azure/data-explorer/open-telemetry-connector
 *
 * Histograms retain summary rows and add cumulative `_bucket` rows with a `le`
 * upper-bound attribute. Bucket counts retain the point's temporal aggregation
 * (delta for the owned SDK).
 */
internal class KustoMetricExporter(
    private val apiClient: KustoBaseApiClient,
    private val uploader: IUploader,
    private val database: String,
    private val table: String = "OTELMetrics",
) : MetricExporter {

    private val logger =
        LoggerFactory.getLogger(KustoMetricExporter::class.java)
    private val hostname: String =
        try {
            InetAddress.getLocalHost().hostName
        } catch (_: Exception) {
            "unknown"
        }

    // Delta for counters and histograms: each row holds only what happened in
    // that export interval, so dashboards can simply sum() rows over time and
    // values stay correct across process restarts. Up-down counters (e.g.
    // active operations) stay cumulative, as recommended by OpenTelemetry.
    override fun getAggregationTemporality(
        instrumentType: InstrumentType,
    ): AggregationTemporality =
        AggregationTemporalitySelector.deltaPreferred()
            .getAggregationTemporality(instrumentType)

    override fun export(
        metrics: Collection<MetricData>,
    ): CompletableResultCode {
        if (metrics.isEmpty()) return CompletableResultCode.ofSuccess()
        return try {
            val rows = mutableListOf<String>()
            for (metric in metrics) {
                rows.addAll(metricToJsonRows(metric))
            }
            if (rows.isNotEmpty()) {
                val jsonLines = rows.joinToString("\n")
                runBlocking { flush(jsonLines, rows.size) }
            }
            CompletableResultCode.ofSuccess()
        } catch (ex: Exception) {
            logger.warn(
                "Failed to export {} metrics to ADX: {}",
                metrics.size,
                ex.message,
            )
            CompletableResultCode.ofFailure()
        }
    }

    override fun flush(): CompletableResultCode =
        CompletableResultCode.ofSuccess()

    override fun shutdown(): CompletableResultCode {
        logger.debug("KustoMetricExporter shutting down")
        return CompletableResultCode.ofSuccess()
    }

    private suspend fun flush(jsonLines: String, count: Int) {
        val bytes = jsonLines.toByteArray(Charsets.UTF_8)
        val source =
            StreamSource(
                stream = ByteArrayInputStream(bytes),
                format = Format.multijson,
                sourceCompression = CompressionType.NONE,
            )
        val blobSource = uploader.uploadAsync(source)
        val properties =
            IngestRequestPropertiesBuilder.create()
                .build()
                .withFormatFromSource(blobSource)
        val ingestRequest =
            IngestRequest(
                timestamp = OffsetDateTime.now(ZoneOffset.UTC),
                blobs =
                listOf(
                    Blob(
                        url = blobSource.blobPath,
                        sourceId =
                        blobSource.sourceId
                            .toString(),
                        rawSize =
                        blobSource.blobExactSize,
                    ),
                ),
                properties = properties,
            )
        val response =
            apiClient.api.postQueuedIngest(database, table, ingestRequest)
        check(response.success) {
            "Telemetry ingest into $database.$table failed with HTTP ${response.status}"
        }
        logger.debug("Exported {} metric rows to {}.{}", count, database, table)
    }

    internal fun metricToJsonRows(metric: MetricData): List<String> {
        val resourceAttrs =
            KustoSpanExporter.attributesToJson(metric.resource.attributes)
        val description = KustoSpanExporter.escapeJson(metric.description)
        val unit = KustoSpanExporter.escapeJson(metric.unit)
        val name = KustoSpanExporter.escapeJson(metric.name)
        val type = metricTypeName(metric.type)

        val rows = mutableListOf<String>()

        when (metric.type) {
            MetricDataType.LONG_SUM,
            MetricDataType.LONG_GAUGE,
            -> {
                for (
                point in
                metric.longSumData?.points
                    ?: metric.longGaugeData?.points
                    ?: emptyList()
                ) {
                    rows.add(
                        buildRow(
                            name,
                            type,
                            unit,
                            description,
                            (point as LongPointData).value.toDouble(),
                            point.epochNanos,
                            KustoSpanExporter.attributesToJson(
                                point.attributes,
                            ),
                            resourceAttrs,
                        ),
                    )
                }
            }
            MetricDataType.DOUBLE_SUM,
            MetricDataType.DOUBLE_GAUGE,
            -> {
                for (
                point in
                metric.doubleSumData?.points
                    ?: metric.doubleGaugeData?.points
                    ?: emptyList()
                ) {
                    rows.add(
                        buildRow(
                            name,
                            type,
                            unit,
                            description,
                            (point as DoublePointData).value,
                            point.epochNanos,
                            KustoSpanExporter.attributesToJson(
                                point.attributes,
                            ),
                            resourceAttrs,
                        ),
                    )
                }
            }
            MetricDataType.HISTOGRAM -> {
                for (point in metric.histogramData?.points ?: emptyList()) {
                    val hp = point as HistogramPointData
                    val attrs =
                        KustoSpanExporter.attributesToJson(hp.attributes)
                    rows.add(
                        buildRow(
                            "${name}_sum",
                            type,
                            unit,
                            "$description (sum)",
                            hp.sum,
                            hp.epochNanos,
                            attrs,
                            resourceAttrs,
                        ),
                    )
                    rows.add(
                        buildRow(
                            "${name}_count",
                            type,
                            unit,
                            "$description (count)",
                            hp.count.toDouble(),
                            hp.epochNanos,
                            attrs,
                            resourceAttrs,
                        ),
                    )
                    if (hp.hasMin()) {
                        rows.add(
                            buildRow(
                                "${name}_min",
                                type,
                                unit,
                                "$description (min)",
                                hp.min,
                                hp.epochNanos,
                                attrs,
                                resourceAttrs,
                            ),
                        )
                    }
                    if (hp.hasMax()) {
                        rows.add(
                            buildRow(
                                "${name}_max",
                                type,
                                unit,
                                "$description (max)",
                                hp.max,
                                hp.epochNanos,
                                attrs,
                                resourceAttrs,
                            ),
                        )
                    }
                    // OTel counts are disjoint; `le` rows include all lower buckets.
                    // Preserve time temporality: the owned SDK exports deltas.
                    var cumulativeCount = 0L
                    for ((index, count) in hp.counts.withIndex()) {
                        cumulativeCount += count
                        val bucketAttrs =
                            hp.attributes
                                .toBuilder()
                                .put(
                                    "le",
                                    // The final OTel bucket has no finite upper bound.
                                    hp.boundaries
                                        .getOrNull(index)
                                        ?.toString() ?: "+Inf",
                                )
                                .put(
                                    "otel.aggregation.temporality",
                                    metric.histogramData
                                        .aggregationTemporality
                                        .name
                                        .lowercase(),
                                )
                                .build()
                        rows.add(
                            buildRow(
                                "${name}_bucket",
                                type,
                                unit,
                                "$description (cumulative bucket)",
                                cumulativeCount.toDouble(),
                                hp.epochNanos,
                                KustoSpanExporter.attributesToJson(
                                    bucketAttrs,
                                ),
                                resourceAttrs,
                            ),
                        )
                    }
                }
            }
            else -> {
                logger.debug("Unsupported metric type: {}", metric.type)
            }
        }
        return rows
    }

    private fun buildRow(
        name: String,
        type: String,
        unit: String,
        description: String,
        value: Double,
        epochNanos: Long,
        metricAttrs: String,
        resourceAttrs: String,
    ): String {
        val ts =
            ISO.format(
                Instant.ofEpochSecond(
                    epochNanos / 1_000_000_000,
                    epochNanos % 1_000_000_000,
                ),
            )
        return """{"Timestamp":"$ts","MetricName":"$name","MetricType":"$type","MetricUnit":"$unit","MetricDescription":"$description","MetricValue":$value,"Host":"$hostname","ResourceAttributes":$resourceAttrs,"MetricAttributes":$metricAttrs}"""
    }

    companion object {
        private val ISO = DateTimeFormatter.ISO_INSTANT

        private fun metricTypeName(type: MetricDataType): String =
            when (type) {
                MetricDataType.LONG_SUM,
                MetricDataType.DOUBLE_SUM,
                -> "Sum"
                MetricDataType.LONG_GAUGE,
                MetricDataType.DOUBLE_GAUGE,
                -> "Gauge"
                MetricDataType.HISTOGRAM -> "Histogram"
                MetricDataType.EXPONENTIAL_HISTOGRAM ->
                    "ExponentialHistogram"
                MetricDataType.SUMMARY -> "Summary"
            }
    }
}
