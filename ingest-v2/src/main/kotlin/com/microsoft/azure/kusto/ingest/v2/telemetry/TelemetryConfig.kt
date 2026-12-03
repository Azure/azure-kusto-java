// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.telemetry

import com.azure.core.credential.TokenCredential
import io.opentelemetry.api.OpenTelemetry

/**
 * Names of the ADX tables that the direct-to-Kusto exporters write to. Defaults
 * match the official ADX OpenTelemetry Connector schema so the same dashboard
 * works whether you use this SDK exporter or the official connector.
 */
data class TelemetryTables(
    val tracesTable: String = "OTELTraces",
    val metricsTable: String = "OTELMetrics",
) {
    companion object {
        @JvmStatic fun defaults(): TelemetryTables = TelemetryTables()
    }
}

/**
 * Resolved telemetry configuration that the builders thread through to the
 * client + uploader. Sealed so each subtype names a distinct deployment mode.
 * - [Disabled]: no-op telemetry; zero overhead. This is the default.
 * - [External]: caller supplies an [OpenTelemetry] instance (e.g. from the OTel
 *   Java agent or `GlobalOpenTelemetry`). The SDK never closes it.
 * - [OwnedKusto]: SDK constructs an internal `OpenTelemetrySdk` that exports
 *   directly into ADX via [KustoSpanExporter] / [KustoMetricExporter]. The SDK
 *   shuts it down on `IngestClient.close()`.
 */
sealed class TelemetryConfig {
    object Disabled : TelemetryConfig()

    data class External(val openTelemetry: OpenTelemetry) : TelemetryConfig()

    data class OwnedKusto(
        val clusterUri: String,
        val database: String,
        val credential: TokenCredential,
        val tables: TelemetryTables = TelemetryTables.defaults(),
        val metricExportIntervalMs: Long =
            DEFAULT_METRIC_EXPORT_INTERVAL_MS,
        val skipSecurityChecks: Boolean = false,
    ) : TelemetryConfig() {
        init {
            require(clusterUri.isNotBlank()) { "clusterUri must not be blank" }
            require(database.isNotBlank()) { "database must not be blank" }
            require(metricExportIntervalMs > 0) {
                "metricExportIntervalMs must be positive"
            }
        }
    }

    companion object {
        const val DEFAULT_METRIC_EXPORT_INTERVAL_MS: Long = 60_000L
    }
}
