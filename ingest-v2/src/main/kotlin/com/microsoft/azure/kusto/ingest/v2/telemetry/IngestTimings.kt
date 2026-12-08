// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.telemetry

import com.microsoft.azure.kusto.ingest.v2.common.models.IngestKind
import io.opentelemetry.api.common.Attributes

internal enum class IngestStage(val value: String) {
    VALIDATION("validation"),
    SOURCE_PREPARE("source_prepare"),
    CONFIGURATION("configuration"),
    UPLOAD("upload"),
    QUEUED_SUBMIT("queued_submit"),
    STREAMING_REQUEST("streaming_request"),
    RETRY_WAIT("retry_wait"),
    UNKNOWN("unknown"),
}

/** Managed-streaming execution role, not transport/storage retry coverage. */
internal enum class IngestAttemptPhase(val value: String) {
    INITIAL("initial"),
    RETRY("retry"),
    FALLBACK("fallback"),
}

internal fun IngestFailureStage.timingStage(): IngestStage =
    when (this) {
        IngestFailureStage.VALIDATION -> IngestStage.VALIDATION
        IngestFailureStage.CONFIGURATION -> IngestStage.CONFIGURATION
        IngestFailureStage.PREPARE_UPLOAD -> IngestStage.SOURCE_PREPARE
        IngestFailureStage.QUEUED_SUBMIT -> IngestStage.QUEUED_SUBMIT
        IngestFailureStage.STREAMING_ATTEMPT ->
            IngestStage.STREAMING_REQUEST
        IngestFailureStage.UNKNOWN -> IngestStage.UNKNOWN
    }

internal data class IngestTimingKey(
    val stage: IngestStage,
    val phase: IngestAttemptPhase,
    val kind: IngestKind?,
    val outcome: String,
) {
    fun attributes(base: Attributes): Attributes =
        base.toBuilder()
            .put(IngestTelemetryAttributes.STAGE, stage.value)
            .put(IngestTelemetryAttributes.ATTEMPT_PHASE, phase.value)
            .put(
                IngestTelemetryAttributes.STAGE_KIND,
                kind?.name?.lowercase() ?: "shared",
            )
            .put(IngestTelemetryAttributes.STAGE_OUTCOME, outcome)
            .build()
}

/**
 * Bounded per-call totals, not an unbounded list of retry observations.
 * Durations are inclusive: configuration inside upload must not be added to
 * upload again.
 */
internal class IngestTimings {
    private val nanosByKey = mutableMapOf<IngestTimingKey, Long>()

    @Synchronized
    fun add(key: IngestTimingKey, nanos: Long) {
        nanosByKey[key] = (nanosByKey[key] ?: 0L) + nanos
    }

    @Synchronized
    fun record(telemetry: IngestTelemetry, attributes: Attributes) {
        for ((key, nanos) in nanosByKey) {
            // The broad upload pipeline keeps its existing instrument and boundary.
            val histogram =
                if (key.stage == IngestStage.UPLOAD) {
                    telemetry.uploadDuration
                } else {
                    telemetry.stageDuration
                }
            histogram.record(nanos / 1_000_000.0, key.attributes(attributes))
        }
    }
}
