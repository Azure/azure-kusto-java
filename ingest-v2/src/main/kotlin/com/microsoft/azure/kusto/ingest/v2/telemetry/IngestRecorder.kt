// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.telemetry

import com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestException
import com.microsoft.azure.kusto.ingest.v2.common.models.ExtendedIngestResponse
import com.microsoft.azure.kusto.ingest.v2.common.models.IngestKind
import com.microsoft.azure.kusto.ingest.v2.source.BlobSource
import com.microsoft.azure.kusto.ingest.v2.source.CompressionType
import com.microsoft.azure.kusto.ingest.v2.source.FileSource
import com.microsoft.azure.kusto.ingest.v2.source.IngestionSource
import com.microsoft.azure.kusto.ingest.v2.source.LocalSource
import com.microsoft.azure.kusto.ingest.v2.source.StreamSource
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.trace.Span
import io.opentelemetry.api.trace.SpanKind
import io.opentelemetry.api.trace.StatusCode
import io.opentelemetry.context.Context
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.withContext
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext

/**
 * Cross-cutting helper that wraps a single ingestion call with the full set of
 * OTel + advisor recording. Pulled into one place so each client doesn't have
 * to repeat the boilerplate.
 *
 * Behavior:
 * - If [telemetry] is null this becomes a pass-through without recording.
 * - On success: records `ingest.duration`, `ingest.count{outcome=success}`.
 * - On failure: records `ingest.duration`, `ingest.count{outcome=failure}` with
 *   terminal failure diagnostics, sets span error status.
 * - Recognized cancellations use `outcome=cancelled`, not a failure category.
 * - Always: increments / decrements `active_operations`, ends span, feeds an
 *   [OperationRecord] into [advisor].
 *
 * Nesting: the outermost call (e.g.
 * [com.microsoft.azure.kusto.ingest.v2.client.ManagedStreamingIngestClient])
 * owns the logical-call count and duration. Inner calls made on its behalf
 * (streaming attempts, queued fallback) emit child spans and share details with
 * the outer [OutcomeAccumulator], so one user call is counted exactly once. The
 * active operation is tracked via a coroutine context element, not the OTel
 * thread-local context.
 *
 * `kusto.ingest.kind` reports the effective submission path, while
 * `kusto.ingest.client_kind` retains the outer client's identity across
 * fallback. Queued success means submission accepted, not ingestion completed.
 *
 * Duration uses monotonic elapsed time around the recorded body, including
 * source preparation, upload, submission and any in-call retry/fallback waits.
 * It excludes application work or Java-future scheduling before recording,
 * initial span/instrument setup, and metric/advisor processing after the body.
 * Separate polling for final queued ingestion is not part of this interval.
 */
internal object IngestRecorder {
    private val logger =
        org.slf4j.LoggerFactory.getLogger(IngestRecorder::class.java)

    /**
     * Minimal data passed back from the ingestion block so the recorder can
     * compute COGS and advisor metrics without re-deriving them.
     */
    data class Outcome(
        val bytesSource: Long = -1,
        val bytesCompressed: Long = -1,
        val bytesWasted: Long = 0,
        val retries: Int = 0,
        val fellBackToQueued: Boolean = false,
        val batchSize: Int = 1,
        val polls: Int = 0,
    )

    suspend fun <T> record(
        telemetry: IngestTelemetry?,
        advisor: IngestionAdvisor?,
        spanName: String,
        kind: IngestKind,
        database: String,
        table: String,
        source: IngestionSource?,
        clientKind: String = kind.toAttr(),
        submissionShape: String = IngestTelemetryAttributes.SHAPE_SINGLE,
        sourceType: String? = source?.attrSourceType(),
        block: suspend (span: Span?, outcome: OutcomeAccumulator) -> T,
    ): T {
        if (telemetry == null) {
            // Fast path: no telemetry configured.
            return block(null, OutcomeAccumulator())
        }

        val parent = currentCoroutineContext()[ActiveRecording]
        if (parent != null) {
            return recordNested(telemetry, parent, spanName, kind, block)
        }

        val attrs =
            Attributes.builder()
                .put(IngestTelemetryAttributes.DATABASE, database)
                .put(IngestTelemetryAttributes.TABLE, table)
                .put(IngestTelemetryAttributes.CLIENT_KIND, clientKind)
                .put(
                    IngestTelemetryAttributes.SUBMISSION_SHAPE,
                    submissionShape,
                )
                .put(
                    IngestTelemetryAttributes.INGEST_KIND,
                    kind.toAttr(),
                )
                .apply {
                    sourceType?.let {
                        put(IngestTelemetryAttributes.SOURCE_TYPE, it)
                    }
                    source?.let {
                        put(
                            IngestTelemetryAttributes
                                .COMPRESSION_TYPE,
                            it.compressionType.toAttr(),
                        )
                    }
                }
                .build()

        val span =
            telemetry.startSpan(
                name = spanName,
                attributes = attrs,
                parentContext = Context.current(),
            )

        telemetry.activeOperations.add(1, attrs)
        val routing = IngestRouting(span)
        if (clientKind != IngestTelemetryAttributes.CLIENT_MANAGED_STREAMING) {
            routing.select(IngestRouteReason.EXPLICIT_CLIENT, kind)
        }
        val outcome = OutcomeAccumulator(routing)
        // Nested attempts share this outer interval, including time between them.
        val t0 = System.nanoTime()
        var thrown: Exception? = null
        var result: T? = null

        try {
            val r =
                withContext(
                    ActiveRecording(
                        span,
                        outcome,
                        telemetry,
                        attrs,
                        // Managed preparation/waits are outside a concrete child path.
                        kind.takeUnless {
                            clientKind ==
                                IngestTelemetryAttributes
                                    .CLIENT_MANAGED_STREAMING
                        },
                    ),
                ) {
                    block(span, outcome)
                }
            result = r
            return r
        } catch (ex: Exception) {
            thrown = ex
            if (!ex.isRecognizedCancellation()) {
                telemetry.recordException(
                    span,
                    ex,
                    (ex as? IngestException)?.isPermanent ?: false,
                )
            }
            throw ex
        } finally {
            val durationMs = (System.nanoTime() - t0) / 1_000_000.0
            val outcomeAttr =
                when {
                    thrown == null ->
                        IngestTelemetryAttributes.OUTCOME_SUCCESS
                    thrown.isRecognizedCancellation() ->
                        IngestTelemetryAttributes.OUTCOME_CANCELLED
                    else -> IngestTelemetryAttributes.OUTCOME_FAILURE
                }
            val effectiveKind =
                (result as? ExtendedIngestResponse)?.ingestionType
                    ?: outcome.kind
                    ?: kind
            val finalAttrs =
                attrs.toBuilder()
                    .put(
                        IngestTelemetryAttributes.INGEST_KIND,
                        effectiveKind.toAttr(),
                    )
                    .put(IngestTelemetryAttributes.OUTCOME, outcomeAttr)
                    .put(
                        IngestTelemetryAttributes.ROUTE_REASON,
                        routing.reason.value,
                    )
                    .apply {
                        if (
                            thrown != null &&
                            outcomeAttr ==
                            IngestTelemetryAttributes
                                .OUTCOME_FAILURE
                        ) {
                            // Earlier failed attempts may have recovered; only
                            // attach evidence matching the terminal exception.
                            val failure =
                                outcome.failure?.takeIf {
                                    it.appliesTo(thrown)
                                }
                                    ?: IngestFailure(
                                        thrown,
                                        IngestFailureStage
                                            .UNKNOWN,
                                    )
                            put(
                                IngestTelemetryAttributes
                                    .FAILURE_STAGE,
                                failure.stage.value,
                            )
                            put(
                                IngestTelemetryAttributes
                                    .ERROR_CATEGORY,
                                failure.errorCategory(),
                            )
                            put(
                                IngestTelemetryAttributes
                                    .ERROR_TYPE,
                                thrown::class.simpleName
                                    ?: "Unknown",
                            )
                            failure.observedHttpStatus()?.let {
                                put(
                                    IngestTelemetryAttributes
                                        .HTTP_STATUS,
                                    it.toLong(),
                                )
                            }
                        }
                    }
                    .build()
            span.setAllAttributes(finalAttrs)
            span.setAttribute(
                IngestTelemetryAttributes.RETRIES,
                outcome.retries.toLong(),
            )
            span.setAttribute(
                IngestTelemetryAttributes.FALLBACK_TO_QUEUED,
                outcome.fellBackToQueued,
            )
            if (outcome.bytesSource >= 0) {
                span.setAttribute(
                    IngestTelemetryAttributes.SOURCE_BYTES,
                    outcome.bytesSource,
                )
            }
            (result as? ExtendedIngestResponse)
                ?.ingestResponse
                ?.ingestionOperationId
                // Queued ingest without tracking returns an empty ID.
                ?.takeIf { it.isNotBlank() }
                ?.let {
                    span.setAttribute(
                        IngestTelemetryAttributes.OPERATION_ID,
                        it,
                    )
                }

            telemetry.ingestDuration.record(durationMs, finalAttrs)
            telemetry.ingestCount.add(1, finalAttrs)
            telemetry.activeOperations.add(-1, attrs)
            // Keep terminal failure labels off earlier successful/recovered stages.
            outcome.timings.record(
                telemetry,
                attrs.toBuilder()
                    .put(
                        IngestTelemetryAttributes.INGEST_KIND,
                        effectiveKind.toAttr(),
                    )
                    .put(IngestTelemetryAttributes.OUTCOME, outcomeAttr)
                    .build(),
            )

            // Source / compressed / wasted bytes — emit only when populated.
            if (outcome.bytesSource >= 0) {
                telemetry.bytesSource.record(
                    outcome.bytesSource.toDouble(),
                    finalAttrs,
                )
            }
            if (outcome.bytesCompressed >= 0) {
                telemetry.bytesCompressed.record(
                    outcome.bytesCompressed.toDouble(),
                    finalAttrs,
                )
            }
            if (outcome.bytesWasted > 0) {
                telemetry.bytesWasted.add(outcome.bytesWasted, finalAttrs)
            }
            if (outcome.retries > 0) {
                telemetry.retryCount.add(outcome.retries.toLong(), finalAttrs)
            }
            if (outcome.fellBackToQueued) {
                telemetry.streamingFallbackCount.add(1, finalAttrs)
            }
            if (outcome.polls > 0) {
                telemetry.pollCount.add(outcome.polls.toLong(), finalAttrs)
            }
            if (outcome.batchSize > 1) {
                telemetry.batchSize.record(
                    outcome.batchSize.toDouble(),
                    finalAttrs,
                )
            }

            try {
                advisor?.record(
                    OperationRecord(
                        kind = effectiveKind.toAttr(),
                        bytesSource = outcome.bytesSource,
                        bytesCompressed = outcome.bytesCompressed,
                        bytesWasted = outcome.bytesWasted,
                        retries = outcome.retries,
                        fellBackToQueued = outcome.fellBackToQueued,
                        compressionType =
                        source?.compressionType?.toAttr()
                            ?: "none",
                        batchSize = outcome.batchSize,
                        polls = outcome.polls,
                        target = "$database.$table",
                    ),
                    span,
                )
            } catch (e: Exception) {
                logger.warn("Ingestion advisor failed; ignoring", e)
            }

            span.end()
        }
    }

    /**
     * Inner call made on behalf of an outer recorded operation: emit only a
     * child span (e.g. `kusto.ingest.streaming` per attempt) and share the
     * outer accumulator. No extra logical-call count/duration; stage timing
     * contributes to the same outer call.
     */
    private suspend fun <T> recordNested(
        telemetry: IngestTelemetry,
        parent: ActiveRecording,
        spanName: String,
        kind: IngestKind,
        block: suspend (span: Span?, outcome: OutcomeAccumulator) -> T,
    ): T {
        val child =
            telemetry.startSpan(
                name = "$spanName.${kind.toAttr()}",
                attributes =
                Attributes.of(
                    IngestTelemetryAttributes.INGEST_KIND,
                    kind.toAttr(),
                ),
                parentContext = Context.root().with(parent.span),
            )
        // The last path tried decides the reported kind, even if it fails.
        parent.outcome.kind = kind
        try {
            return withContext(
                ActiveRecording(
                    child,
                    parent.outcome,
                    telemetry,
                    parent.attributes,
                    kind,
                ),
            ) {
                block(child, parent.outcome)
            }
        } catch (ex: Exception) {
            if (!ex.isRecognizedCancellation()) {
                telemetry.recordException(
                    child,
                    ex,
                    (ex as? IngestException)?.isPermanent ?: false,
                )
            }
            throw ex
        } finally {
            child.end()
        }
    }

    /**
     * Returns the accumulator of the operation currently being recorded in this
     * coroutine, or null when telemetry is off / no operation is active.
     */
    suspend fun currentOutcome(): OutcomeAccumulator? =
        currentCoroutineContext()[ActiveRecording]?.outcome

    /**
     * Uses one wrapper for failure provenance and timing. Nested failure stages
     * remain more specific; elapsed stage times are inclusive, not additive.
     * Exceptions and SDK retry decisions are unchanged.
     */
    suspend fun <T> recordStage(
        stage: IngestFailureStage,
        timingStage: IngestStage = stage.timingStage(),
        block: suspend () -> T,
    ): T {
        val outcome = currentOutcome() ?: return block()
        val recording = FailureRecording()
        return recordTiming(timingStage) {
            try {
                withContext(recording) { block() }
            } catch (ex: Exception) {
                val nested = outcome.failure
                if (nested == null || !nested.appliesTo(ex)) {
                    outcome.failure =
                        IngestFailure(ex, stage, recording.httpStatus)
                }
                throw ex
            }
        }
    }

    /**
     * Scope only telemetry metadata; do not infer fallback from queued routing.
     */
    suspend fun <T> withAttempt(
        phase: IngestAttemptPhase,
        block: suspend () -> T,
    ): T {
        if (currentOutcome() == null) return block()
        return withContext(AttemptRecording(phase)) { block() }
    }

    /**
     * Time one execution once, then aggregate by bounded labels at call
     * completion. Child spans retain individual executions; metrics contain
     * per-call totals.
     */
    suspend fun <T> recordTiming(
        stage: IngestStage,
        phase: IngestAttemptPhase? = null,
        block: suspend () -> T,
    ): T {
        val context = currentCoroutineContext()
        val active = context[ActiveRecording] ?: return block()
        val executionPhase =
            phase
                ?: context[AttemptRecording]?.phase
                ?: IngestAttemptPhase.INITIAL
        val key =
            IngestTimingKey(
                stage,
                executionPhase,
                active.kind,
                IngestTelemetryAttributes.OUTCOME_SUCCESS,
            )
        val parentSpan = context[TimingRecording]?.span ?: active.span
        val span =
            active.telemetry.tracer
                .spanBuilder("kusto.ingest.stage.${stage.value}")
                .setParent(Context.root().with(parentSpan))
                .setSpanKind(SpanKind.INTERNAL)
                .setAllAttributes(key.attributes(active.attributes))
                .startSpan()
        val started = System.nanoTime()
        var thrown: Exception? = null
        try {
            return withContext(TimingRecording(span)) { block() }
        } catch (ex: Exception) {
            thrown = ex
            throw ex
        } finally {
            val elapsed = System.nanoTime() - started
            val outcome =
                when {
                    thrown == null ->
                        IngestTelemetryAttributes.OUTCOME_SUCCESS
                    thrown.isRecognizedCancellation() ->
                        IngestTelemetryAttributes.OUTCOME_CANCELLED
                    else -> IngestTelemetryAttributes.OUTCOME_FAILURE
                }
            active.outcome.timings.add(key.copy(outcome = outcome), elapsed)
            span.setAttribute(IngestTelemetryAttributes.STAGE_OUTCOME, outcome)
            if (
                thrown != null &&
                outcome == IngestTelemetryAttributes.OUTCOME_FAILURE
            ) {
                span.recordException(thrown)
                span.setStatus(
                    StatusCode.ERROR,
                    thrown.message ?: "Stage failed",
                )
            }
            span.end()
        }
    }

    /** Retains response status before error-body decoding can fail. */
    suspend fun recordHttpFailure(status: Int) {
        currentCoroutineContext()[FailureRecording]?.httpStatus = status
    }

    private class ActiveRecording(
        val span: Span,
        val outcome: OutcomeAccumulator,
        val telemetry: IngestTelemetry,
        val attributes: Attributes,
        val kind: IngestKind?,
    ) : AbstractCoroutineContextElement(ActiveRecording) {
        companion object Key : CoroutineContext.Key<ActiveRecording>
    }

    private class TimingRecording(val span: Span) :
        AbstractCoroutineContextElement(TimingRecording) {
        companion object Key : CoroutineContext.Key<TimingRecording>
    }

    private class AttemptRecording(val phase: IngestAttemptPhase) :
        AbstractCoroutineContextElement(AttemptRecording) {
        companion object Key : CoroutineContext.Key<AttemptRecording>
    }

    private class FailureRecording(var httpStatus: Int? = null) :
        AbstractCoroutineContextElement(FailureRecording) {
        companion object Key : CoroutineContext.Key<FailureRecording>
    }

    /** Mutable holder the inner block uses to report observed metrics. */
    class OutcomeAccumulator(val routing: IngestRouting? = null) {
        val timings = IngestTimings()
        var bytesSource: Long = -1
        var bytesCompressed: Long = -1
        var bytesWasted: Long = 0
        var retries: Int = 0
        var fellBackToQueued: Boolean = false
        var batchSize: Int = 1
        var polls: Int = 0

        /**
         * Last observed failure; emitted only if it matches the terminal error.
         */
        var failure: IngestFailure? = null

        /** Overrides the reported kind when the result doesn't carry one. */
        var kind: IngestKind? = null
    }

    private fun IngestKind.toAttr(): String =
        when (this) {
            IngestKind.STREAMING -> IngestTelemetryAttributes.KIND_STREAMING
            IngestKind.QUEUED -> IngestTelemetryAttributes.KIND_QUEUED
        }

    private fun CompressionType.toAttr(): String =
        when (this) {
            CompressionType.GZIP -> "gzip"
            CompressionType.ZIP -> "zip"
            CompressionType.NONE -> "none"
        }

    private fun IngestionSource.attrSourceType(): String =
        when (this) {
            is BlobSource -> IngestTelemetryAttributes.SOURCE_BLOB
            is FileSource -> IngestTelemetryAttributes.SOURCE_FILE
            is StreamSource -> IngestTelemetryAttributes.SOURCE_STREAM
            is LocalSource -> IngestTelemetryAttributes.SOURCE_FILE
            else -> "unknown"
        }

    /**
     * Best-effort source size lookup. Returns -1 if the source doesn't
     * advertise a size. Never throws.
     */
    fun safeSourceSize(source: IngestionSource): Long {
        return runCatching {
            when (source) {
                is BlobSource -> source.size() ?: -1L
                is LocalSource -> source.size() ?: -1L
                else -> -1L
            }
        }
            .getOrDefault(-1L)
    }
}
