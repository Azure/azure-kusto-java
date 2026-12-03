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
import io.opentelemetry.sdk.trace.data.EventData
import io.opentelemetry.sdk.trace.data.SpanData
import io.opentelemetry.sdk.trace.export.SpanExporter
import kotlinx.coroutines.runBlocking
import org.slf4j.LoggerFactory
import java.io.ByteArrayInputStream
import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter

/**
 * OTel [SpanExporter] that ingests trace spans directly into an Azure Data
 * Explorer **OTELTraces** table via the same DM path the SDK already uses for
 * data ingestion. No external collector required.
 *
 * Column names follow the official ADX OTel Connector schema:
 * https://learn.microsoft.com/en-us/azure/data-explorer/open-telemetry-connector
 *
 * Thread safety: [export] is called by the OTel SDK's [BatchSpanProcessor] from
 * its own worker thread. The method is blocking (bridges to coroutine via
 * [runBlocking]) which is acceptable because BatchSpanProcessor expects export
 * to potentially block.
 */
internal class KustoSpanExporter(
    private val apiClient: KustoBaseApiClient,
    private val uploader: IUploader,
    private val database: String,
    private val table: String = "OTELTraces",
) : SpanExporter {

    private val logger = LoggerFactory.getLogger(KustoSpanExporter::class.java)

    override fun export(spans: Collection<SpanData>): CompletableResultCode {
        if (spans.isEmpty()) return CompletableResultCode.ofSuccess()
        return try {
            val jsonLines = spans.joinToString("\n") { spanToJson(it) }
            runBlocking { flush(jsonLines, spans.size) }
            CompletableResultCode.ofSuccess()
        } catch (ex: Exception) {
            logger.warn(
                "Failed to export {} spans to ADX: {}",
                spans.size,
                ex.message,
            )
            CompletableResultCode.ofFailure()
        }
    }

    override fun flush(): CompletableResultCode =
        CompletableResultCode.ofSuccess()

    override fun shutdown(): CompletableResultCode {
        logger.debug("KustoSpanExporter shutting down")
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
        logger.debug("Exported {} spans to {}.{}", count, database, table)
    }

    companion object {
        private val ISO = DateTimeFormatter.ISO_INSTANT

        internal fun spanToJson(span: SpanData): String {
            val sb = StringBuilder(512)
            sb.append('{')
            sb.jsonField("TraceID", span.traceId)
            sb.jsonField("SpanID", span.spanId)
            sb.jsonField("ParentID", span.parentSpanId ?: "")
            sb.jsonField("SpanName", span.name)
            sb.jsonField("SpanStatus", span.status.statusCode.name)
            sb.jsonField("SpanKind", "SPAN_KIND_${span.kind.name}")
            sb.jsonField("StartTime", epochNanosToIso(span.startEpochNanos))
            sb.jsonField("EndTime", epochNanosToIso(span.endEpochNanos))
            sb.jsonDynamic(
                "ResourceAttributes",
                attributesToJson(span.resource.attributes),
            )
            sb.jsonDynamic("TraceAttributes", attributesToJson(span.attributes))
            sb.jsonDynamic("Events", eventsToJson(span.events))
            sb.jsonDynamicLast("Links", linksToJson(span.links))
            sb.append('}')
            return sb.toString()
        }

        private fun epochNanosToIso(nanos: Long): String {
            val instant =
                Instant.ofEpochSecond(
                    nanos / 1_000_000_000,
                    nanos % 1_000_000_000,
                )
            return ISO.format(instant)
        }

        internal fun attributesToJson(
            attrs: io.opentelemetry.api.common.Attributes,
        ): String {
            val sb = StringBuilder()
            sb.append('{')
            var first = true
            attrs.forEach { key, value ->
                if (!first) sb.append(',')
                sb.append('"').append(escapeJson(key.key)).append('"')
                sb.append(':')
                sb.appendJsonValue(value)
                first = false
            }
            sb.append('}')
            return sb.toString()
        }

        private fun eventsToJson(events: List<EventData>): String {
            if (events.isEmpty()) return "[]"
            val sb = StringBuilder()
            sb.append('[')
            events.forEachIndexed { i, event ->
                if (i > 0) sb.append(',')
                sb.append("{\"Name\":\"")
                    .append(escapeJson(event.name))
                    .append('"')
                sb.append(",\"Timestamp\":\"")
                    .append(epochNanosToIso(event.epochNanos))
                    .append('"')
                sb.append(",\"Attributes\":")
                    .append(attributesToJson(event.attributes))
                sb.append('}')
            }
            sb.append(']')
            return sb.toString()
        }

        private fun linksToJson(
            links: List<io.opentelemetry.sdk.trace.data.LinkData>,
        ): String {
            if (links.isEmpty()) return "[]"
            val sb = StringBuilder()
            sb.append('[')
            links.forEachIndexed { i, link ->
                if (i > 0) sb.append(',')
                sb.append("{\"TraceID\":\"")
                    .append(link.spanContext.traceId)
                    .append('"')
                sb.append(",\"SpanID\":\"")
                    .append(link.spanContext.spanId)
                    .append('"')
                sb.append(",\"Attributes\":")
                    .append(attributesToJson(link.attributes))
                sb.append('}')
            }
            sb.append(']')
            return sb.toString()
        }

        private fun StringBuilder.jsonField(key: String, value: String) {
            append('"')
                .append(key)
                .append("\":\"")
                .append(escapeJson(value))
                .append("\",")
        }

        private fun StringBuilder.jsonDynamic(key: String, raw: String) {
            append('"').append(key).append("\":").append(raw).append(',')
        }

        private fun StringBuilder.jsonDynamicLast(key: String, raw: String) {
            append('"').append(key).append("\":").append(raw)
        }

        private fun StringBuilder.appendJsonValue(value: Any?) {
            when (value) {
                is String -> append('"').append(escapeJson(value)).append('"')
                is Number -> append(value)
                is Boolean -> append(value)
                is List<*> -> {
                    append('[')
                    value.forEachIndexed { i, v ->
                        if (i > 0) append(',')
                        appendJsonValue(v)
                    }
                    append(']')
                }
                else ->
                    append('"')
                        .append(escapeJson(value.toString()))
                        .append('"')
            }
        }

        internal fun escapeJson(s: String): String {
            val sb = StringBuilder(s.length)
            for (c in s) {
                when (c) {
                    '"' -> sb.append("\\\"")
                    '\\' -> sb.append("\\\\")
                    '\n' -> sb.append("\\n")
                    '\r' -> sb.append("\\r")
                    '\t' -> sb.append("\\t")
                    else ->
                        if (c < ' ') {
                            sb.append(
                                "\\u${c.code.toString(16).padStart(4, '0')}",
                            )
                        } else {
                            sb.append(c)
                        }
                }
            }
            return sb.toString()
        }
    }
}
