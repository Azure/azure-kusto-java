// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.telemetry

import com.microsoft.azure.kusto.ingest.v2.common.models.IngestKind
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.trace.Span

/** Reasons observed at SDK decision branches, not inferred from error text. */
internal enum class IngestRouteReason(val value: String) {
    EXPLICIT_CLIENT("explicit_client"),
    STREAMING_SELECTED("streaming_selected"),
    SIZE_THRESHOLD("size_threshold"),
    POLICY_SELECTED("policy_selected"),
    STREAMING_RECOVERY("streaming_recovery"),
    NOT_SELECTED("not_selected"),
}

/**
 * Shared by nested clients so they cannot overwrite the outer routing history.
 */
internal class IngestRouting(private val rootSpan: Span) {
    var reason: IngestRouteReason = IngestRouteReason.NOT_SELECTED
        private set

    fun select(reason: IngestRouteReason, kind: IngestKind) {
        this.reason = reason
        rootSpan.setAttribute(
            IngestTelemetryAttributes.ROUTE_REASON,
            reason.value,
        )
        rootSpan.addEvent(
            "kusto.ingest.route",
            Attributes.builder()
                .put(
                    IngestTelemetryAttributes.ROUTE_REASON,
                    reason.value,
                )
                .put(
                    IngestTelemetryAttributes.INGEST_KIND,
                    kind.name.lowercase(),
                )
                .build(),
        )
    }
}
