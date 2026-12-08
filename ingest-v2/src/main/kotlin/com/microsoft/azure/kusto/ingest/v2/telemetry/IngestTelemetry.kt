// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.telemetry

import io.opentelemetry.api.GlobalOpenTelemetry
import io.opentelemetry.api.OpenTelemetry
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.metrics.DoubleHistogram
import io.opentelemetry.api.metrics.LongCounter
import io.opentelemetry.api.metrics.LongUpDownCounter
import io.opentelemetry.api.metrics.Meter
import io.opentelemetry.api.trace.Span
import io.opentelemetry.api.trace.SpanKind
import io.opentelemetry.api.trace.StatusCode
import io.opentelemetry.api.trace.Tracer
import io.opentelemetry.context.Context
import java.util.concurrent.TimeUnit

/**
 * Central telemetry registry for ingest-v2.
 *
 * Holds all OTel instruments (metrics + tracer) used across the ingestion
 * pipeline. When no OTel SDK is installed, all instruments are automatic no-ops
 * with zero overhead.
 *
 * Use [IngestTelemetry.create] or [IngestTelemetry.fromGlobal] to obtain an
 * instance, then pass it through client builders.
 */
class IngestTelemetry
private constructor(
    openTelemetry: OpenTelemetry,
    private val ownedSdk: io.opentelemetry.sdk.OpenTelemetrySdk? = null,
) {

    private val meter: Meter = openTelemetry.getMeter(INSTRUMENTATION_SCOPE)

    val tracer: Tracer = openTelemetry.getTracer(INSTRUMENTATION_SCOPE)

    // ── Operational metrics ─────────────────────────────────────────

    /**
     * One duration per logical SDK call, including in-call retries and
     * fallback, not queued ingestion completion latency. Bucket advice covers
     * slow uploads beyond OTel's default 10-second bound; caller-configured
     * Views take priority.
     */
    val ingestDuration: DoubleHistogram =
        meter.histogramBuilder("kusto.ingest.duration")
            .setDescription("Ingestion SDK call duration")
            .setUnit("ms")
            .setExplicitBucketBoundariesAdvice(
                DURATION_BUCKET_BOUNDARIES_MS,
            )
            .build()

    /**
     * Inclusive stage totals per logical call, phase, stage outcome and path.
     * Upload uses [uploadDuration] instead, avoiding a duplicate measurement.
     */
    val stageDuration: DoubleHistogram =
        meter.histogramBuilder("kusto.ingest.stage.duration")
            .setDescription(
                "Inclusive ingestion stage time per SDK call and execution group",
            )
            .setUnit("ms")
            .setExplicitBucketBoundariesAdvice(
                DURATION_BUCKET_BOUNDARIES_MS,
            )
            .build()

    /** Logical SDK calls; queued success means submission accepted. */
    val ingestCount: LongCounter =
        meter.counterBuilder("kusto.ingest.count")
            .setDescription("Completed logical ingestion SDK calls")
            .build()

    /** Currently in-flight ingestion operations. */
    val activeOperations: LongUpDownCounter =
        meter.upDownCounterBuilder("kusto.ingest.active_operations")
            .setDescription("Currently in-flight ingestion operations")
            .build()

    // ── COGS / cost-optimization metrics ────────────────────────────

    /**
     * Total bytes sent across all attempts including retries. Direct network +
     * storage cost driver.
     */
    val bytesSent: LongCounter =
        meter.counterBuilder("kusto.ingest.bytes.sent")
            .setDescription("Total bytes sent including retries")
            .setUnit("By")
            .build()

    /** Original uncompressed source size per operation. */
    val bytesSource: DoubleHistogram =
        meter.histogramBuilder("kusto.ingest.bytes.source")
            .setDescription("Original uncompressed source size")
            .setUnit("By")
            .build()

    /** Size after compression per operation. */
    val bytesCompressed: DoubleHistogram =
        meter.histogramBuilder("kusto.ingest.bytes.compressed")
            .setDescription("Size after compression")
            .setUnit("By")
            .build()

    /**
     * Bytes sent in failed attempts (retries + failed streaming before
     * fallback). Direct measure of throwaway work.
     */
    val bytesWasted: LongCounter =
        meter.counterBuilder("kusto.ingest.bytes.wasted")
            .setDescription("Bytes sent in failed attempts")
            .setUnit("By")
            .build()

    /**
     * Complete uploader-call duration, including configuration, compression and
     * internal retries, not pure network transfer. Failed/cancelled uploads are
     * retained with stage and logical-call outcomes.
     */
    val uploadDuration: DoubleHistogram =
        meter.histogramBuilder("kusto.ingest.upload.duration")
            .setDescription(
                "Inclusive upload pipeline time per SDK call and execution group",
            )
            .setUnit("ms")
            .setExplicitBucketBoundariesAdvice(
                DURATION_BUCKET_BOUNDARIES_MS,
            )
            .build()

    /** Number of retry attempts. */
    val retryCount: LongCounter =
        meter.counterBuilder("kusto.ingest.retry.count")
            .setDescription("Retry attempts")
            .build()

    /** Streaming → queued fallback count. */
    val streamingFallbackCount: LongCounter =
        meter.counterBuilder("kusto.ingest.streaming_fallback.count")
            .setDescription("Streaming to queued fallback count")
            .build()

    /** Number of blobs per batch request. */
    val batchSize: DoubleHistogram =
        meter.histogramBuilder("kusto.ingest.batch.size")
            .setDescription("Number of blobs per batch request")
            .build()

    /** Status polling API call count. */
    val pollCount: LongCounter =
        meter.counterBuilder("kusto.ingest.poll.count")
            .setDescription("Status polling API calls")
            .build()

    /** Advisor suggestion emission count. */
    val suggestionCount: LongCounter =
        meter.counterBuilder("kusto.ingest.suggestion.count")
            .setDescription("Advisor suggestions emitted")
            .build()

    // ── Span helpers ────────────────────────────────────────────────

    /**
     * Starts a new span for an ingestion operation.
     *
     * @param name Span name (e.g. "kusto.ingest", "kusto.ingest.upload")
     * @param attributes Pre-built attributes to attach
     * @param parentContext Optional parent context for nesting
     * @return The started [Span] — caller must call [Span.end]
     */
    fun startSpan(
        name: String,
        attributes: Attributes = Attributes.empty(),
        parentContext: Context = Context.current(),
    ): Span {
        return tracer.spanBuilder(name)
            .setParent(parentContext)
            .setSpanKind(SpanKind.CLIENT)
            .setAllAttributes(attributes)
            .startSpan()
    }

    /** Records an exception on the span and sets error status. */
    fun recordException(
        span: Span,
        exception: Exception,
        isPermanent: Boolean = false,
    ) {
        span.recordException(exception)
        span.setStatus(StatusCode.ERROR, exception.message ?: "Unknown error")
        span.setAttribute(
            IngestTelemetryAttributes.ERROR_TYPE,
            exception::class.simpleName ?: "Unknown",
        )
        span.setAttribute(
            IngestTelemetryAttributes.ERROR_PERMANENT,
            isPermanent,
        )
    }

    /**
     * Shuts down the owned OTel SDK (if one was created internally via
     * [withTelemetryToKusto]). Shutdown attempts a final span/metric export,
     * including histogram buckets; delivery to Kusto is not guaranteed.
     *
     * No-op if the OTel instance was supplied externally via
     * [withOpenTelemetry] — the caller owns that lifecycle.
     */
    fun close() {
        // Bounded so an unreachable telemetry cluster can't stall client close.
        ownedSdk?.shutdown()?.join(SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS)
    }

    companion object {
        private const val SHUTDOWN_TIMEOUT_SECONDS = 10L

        private const val INSTRUMENTATION_SCOPE =
            "com.microsoft.azure.kusto.ingest.v2"

        // Retain the existing short-call boundaries and distinguish longer calls
        // through five minutes. These are measurement ranges, not latency goals.
        private val DURATION_BUCKET_BOUNDARIES_MS =
            listOf(
                0.0,
                5.0,
                10.0,
                25.0,
                50.0,
                75.0,
                100.0,
                250.0,
                500.0,
                750.0,
                1_000.0,
                2_500.0,
                5_000.0,
                7_500.0,
                10_000.0,
                30_000.0,
                60_000.0,
                120_000.0,
                300_000.0,
            )

        /** Create from a specific [OpenTelemetry] instance. */
        fun create(openTelemetry: OpenTelemetry): IngestTelemetry {
            return IngestTelemetry(openTelemetry)
        }

        /**
         * Create from an [OpenTelemetrySdk] that this telemetry instance owns
         * and will shut down when [close] is called.
         */
        internal fun createOwned(
            sdk: io.opentelemetry.sdk.OpenTelemetrySdk,
        ): IngestTelemetry {
            return IngestTelemetry(sdk, ownedSdk = sdk)
        }

        /**
         * Create from [GlobalOpenTelemetry]. Returns no-op instruments if no
         * SDK is installed.
         */
        fun fromGlobal(): IngestTelemetry {
            return IngestTelemetry(GlobalOpenTelemetry.get())
        }
    }
}
