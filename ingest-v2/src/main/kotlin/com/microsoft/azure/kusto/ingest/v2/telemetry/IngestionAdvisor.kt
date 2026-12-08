// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.telemetry

import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.trace.Span
import org.slf4j.LoggerFactory
import java.time.Clock
import java.time.Instant
import java.util.concurrent.atomic.AtomicLong

/**
 * Snapshot of a single ingestion operation, fed into [IngestionAdvisor] after
 * each ingest call completes.
 */
data class OperationRecord(
    /** "streaming" or "queued". */
    val kind: String,
    /** Original uncompressed source size in bytes, or -1 if unknown. */
    val bytesSource: Long = -1,
    /** Size after compression in bytes, or -1 if not compressed. */
    val bytesCompressed: Long = -1,
    /** Bytes wasted on failed attempts (retries / fallback). */
    val bytesWasted: Long = 0,
    /** Number of retry attempts for this operation. */
    val retries: Int = 0,
    /** Whether a streaming → queued fallback occurred. */
    val fellBackToQueued: Boolean = false,
    /** Data format name (csv, json, parquet …). */
    val format: String = "unknown",
    /** Compression type (gzip, zip, none). */
    val compressionType: String = "none",
    /** Number of blobs in the batch (queued only, 1 for streaming). */
    val batchSize: Int = 1,
    /** Number of status polls executed for this operation. */
    val polls: Int = 0,
    /** Target database.table for context in messages. */
    val target: String = "",
)

/**
 * Client-side advisor that analyzes a rolling window of [OperationRecord]s and
 * emits actionable COGS-reduction suggestions.
 *
 * Suggestions are delivered via:
 * 1. SLF4J WARN logs (always available, no OTel needed)
 * 2. OTel span events on the current span (if present)
 * 3. `kusto.ingest.suggestion.count` counter for customer monitoring
 *
 * Thread-safe — safe to call [record] from coroutine context.
 */
class IngestionAdvisor(
    private val config: IngestionAdvisorConfig = IngestionAdvisorConfig(),
    private val telemetry: IngestTelemetry? = null,
    private val clock: Clock = Clock.systemUTC(),
) {
    private val logger = LoggerFactory.getLogger(IngestionAdvisor::class.java)

    // Ring buffer
    private val window: Array<OperationRecord?> =
        arrayOfNulls(config.windowSize)
    private val writeIndex = AtomicLong(0)
    private val totalRecorded = AtomicLong(0)

    // Cooldown tracking: suggestion ID → last emission instant
    private val lastEmitted: MutableMap<String, Instant> = mutableMapOf()

    /**
     * Record a completed operation. Triggers evaluation every
     * [IngestionAdvisorConfig.evaluationInterval] operations.
     *
     * @param record The operation record to store
     * @param span Optional span to attach advisor events to (pass the active
     *   ingestion span since [Span.current] is unreliable in coroutine context)
     */
    @JvmOverloads
    @Synchronized
    fun record(record: OperationRecord, span: Span? = null) {
        if (!config.enabled) return

        val idx = (writeIndex.getAndIncrement() % config.windowSize).toInt()
        window[idx] = record
        val total = totalRecorded.incrementAndGet()

        if (
            total % config.evaluationInterval == 0L &&
            total >= config.evaluationInterval
        ) {
            evaluate(span)
        }
    }

    @Synchronized
    private fun evaluate(span: Span? = null) {
        val records = window.filterNotNull()
        if (records.isEmpty()) return

        evaluateS1FallbackRate(records, span)
        evaluateS2StreamingPayloadSize(records, span)
        evaluateS3NoCompression(records, span)
        evaluateS4PoorCompression(records, span)
        evaluateS5SmallBatches(records, span)
        evaluateS6HighRetryRate(records, span)
        evaluateS7ExcessivePolling(records, span)
        evaluateS8WastedBytes(records, span)
    }

    // ── S1: High streaming fallback rate ────────────────────────────

    private fun evaluateS1FallbackRate(
        records: List<OperationRecord>,
        span: Span? = null,
    ) {
        val fallbacks = records.count { it.fellBackToQueued }
        val rate = fallbacks.toDouble() / records.size
        if (rate <= config.fallbackRateThreshold) return

        val pct = "%.0f".format(rate * 100)
        emit(
            "S1",
            "$pct% of streaming attempts fall back to queued, " +
                "doubling ingestion cost. Consider using " +
                "QueuedIngestClient directly, or increase " +
                "dataSizeFactor in ManagedStreamingPolicy.",
            span,
        )
    }

    // ── S2: Streaming large payloads ────────────────────────────────

    private fun evaluateS2StreamingPayloadSize(
        records: List<OperationRecord>,
        span: Span? = null,
    ) {
        val streamingOps =
            records.filter {
                it.kind == IngestTelemetryAttributes.KIND_STREAMING &&
                    it.bytesSource > 0
            }
        if (streamingOps.isEmpty()) return

        val avgMb =
            streamingOps.map { it.bytesSource }.average() / (1024 * 1024)
        if (avgMb <= config.avgStreamingSizeMbThreshold) return

        emit(
            "S2",
            "Average streaming payload is ${"%.1f".format(avgMb)}MB. " +
                "Streaming uses engine compute (higher COGS " +
                "than queued). For data >4MB, switch to " +
                "QueuedIngestClient.",
            span,
        )
    }

    // ── S3: No compression on compressible formats ──────────────────

    private fun evaluateS3NoCompression(
        records: List<OperationRecord>,
        span: Span? = null,
    ) {
        val compressibleFormats =
            setOf("csv", "json", "tsv", "scsv", "sohsv", "txt")
        val uncompressed =
            records.filter {
                it.format.lowercase() in compressibleFormats &&
                    it.compressionType.lowercase() == "none"
            }
        if (uncompressed.size < config.minOpsForCompressionCheck) {
            return
        }

        val topFormat =
            uncompressed
                .groupBy { it.format }
                .maxByOrNull { it.value.size }
                ?.key ?: return

        emit(
            "S3",
            "You're ingesting $topFormat without compression. " +
                "Enabling GZIP typically reduces transfer " +
                "size by 60-80%, directly cutting network " +
                "and storage costs.",
            span,
        )
    }

    // ── S4: Poor compression ratio ──────────────────────────────────

    private fun evaluateS4PoorCompression(
        records: List<OperationRecord>,
        span: Span? = null,
    ) {
        val compressed =
            records.filter {
                it.bytesSource > 0 &&
                    it.bytesCompressed > 0 &&
                    it.compressionType.lowercase() != "none"
            }
        if (compressed.isEmpty()) return

        val avgRatio =
            compressed
                .map { it.bytesCompressed.toDouble() / it.bytesSource }
                .average()
        if (avgRatio <= config.compressionRatioThreshold) return

        val ratioStr = "%.1f".format(1.0 / avgRatio)
        emit(
            "S4",
            "Compression ratio is only $ratioStr:1. Consider " +
                "switching to a columnar format (Parquet) " +
                "for better compression, or verify data " +
                "isn't pre-compressed.",
            span,
        )
    }

    // ── S5: Many single-blob ingestions ─────────────────────────────

    private fun evaluateS5SmallBatches(
        records: List<OperationRecord>,
        span: Span? = null,
    ) {
        val queuedOps =
            records.filter {
                it.kind == IngestTelemetryAttributes.KIND_QUEUED
            }
        if (queuedOps.isEmpty()) return

        val avgBatch = queuedOps.map { it.batchSize }.average()
        if (avgBatch >= config.avgBatchSizeThreshold) return

        emit(
            "S5",
            "Average batch size is ${"%.1f".format(avgBatch)} " +
                "blob(s). Kusto supports up to 70 blobs " +
                "per batch. Consolidating sources into " +
                "fewer, larger batches reduces " +
                "per-operation API overhead.",
            span,
        )
    }

    // ── S6: High retry rate ─────────────────────────────────────────

    private fun evaluateS6HighRetryRate(
        records: List<OperationRecord>,
        span: Span? = null,
    ) {
        val totalRetries = records.sumOf { it.retries }
        val rate = totalRetries.toDouble() / records.size
        if (rate <= config.retryRateThreshold) return

        val wastedMb = records.sumOf { it.bytesWasted } / (1024.0 * 1024.0)
        val pct = "%.0f".format(rate * 100)
        emit(
            "S6",
            "$pct% of ingestion attempts require retries, " +
                "wasting ${"%.1f".format(wastedMb)}MB in " +
                "duplicate transfers. Check cluster health " +
                "or increase retry backoff intervals.",
            span,
        )
    }

    // ── S7: Excessive polling ───────────────────────────────────────

    private fun evaluateS7ExcessivePolling(
        records: List<OperationRecord>,
        span: Span? = null,
    ) {
        val opsWithPolls = records.filter { it.polls > 0 }
        if (opsWithPolls.isEmpty()) return

        val avgPolls = opsWithPolls.map { it.polls }.average()
        if (avgPolls <= config.pollsPerIngestThreshold) return

        emit(
            "S7",
            "Averaging ${"%.0f".format(avgPolls)} status polls " +
                "per ingestion. Consider increasing " +
                "polling interval to reduce management " +
                "plane API costs.",
            span,
        )
    }

    // ── S8: High wasted bytes ratio ─────────────────────────────────

    private fun evaluateS8WastedBytes(
        records: List<OperationRecord>,
        span: Span? = null,
    ) {
        val totalSent =
            records.filter { it.bytesSource > 0 }.sumOf { it.bytesSource }
        if (totalSent == 0L) return

        val totalWasted = records.sumOf { it.bytesWasted }
        val rate = totalWasted.toDouble() / totalSent
        if (rate <= config.wastedBytesRateThreshold) return

        val pct = "%.0f".format(rate * 100)
        val cause =
            if (
                records.count { it.fellBackToQueued } >
                records.count { it.retries > 0 }
            ) {
                "streaming fallback"
            } else {
                "retries"
            }
        emit(
            "S8",
            "$pct% of bytes transferred are wasted on failed " +
                "attempts. Primary cause: $cause. Tune " +
                "ManagedStreamingPolicy to reduce " +
                "throwaway work.",
            span,
        )
    }

    // ── Emission ────────────────────────────────────────────────────

    private fun emit(
        suggestionId: String,
        message: String,
        span: Span? = null,
    ) {
        val now = Instant.now(clock)
        val last = lastEmitted[suggestionId]
        if (
            last != null &&
            now.isBefore(last.plus(config.suggestionCooldown))
        ) {
            return // cooldown active
        }
        lastEmitted[suggestionId] = now

        // 1. SLF4J warning — always available
        logger.warn("[KUSTO-ADVISOR] {}: {}", suggestionId, message)

        // 2. OTel span event — attach to the provided span, or try
        //    Span.current() as fallback
        val targetSpan = span ?: Span.current()
        if (targetSpan.spanContext.isValid) {
            targetSpan.addEvent(
                "kusto.advisor.suggestion",
                Attributes.of(
                    IngestTelemetryAttributes.SUGGESTION_ID,
                    suggestionId,
                    IngestTelemetryAttributes.SUGGESTION_MESSAGE,
                    message,
                ),
            )
        }

        // 3. OTel counter — for customer monitoring
        telemetry
            ?.suggestionCount
            ?.add(
                1,
                Attributes.of(
                    IngestTelemetryAttributes.SUGGESTION_ID,
                    suggestionId,
                ),
            )
    }
}
