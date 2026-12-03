// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.telemetry

import java.time.Duration

/**
 * Configuration for the [IngestionAdvisor].
 *
 * @property enabled Whether the advisor is active. When false, [record] calls
 *   are no-ops.
 * @property windowSize Number of recent operations to keep in the rolling
 *   window. Suggestions are evaluated over this window.
 * @property evaluationInterval How many operations between evaluations.
 * @property suggestionCooldown Minimum time between repeated emissions of the
 *   same suggestion.
 * @property fallbackRateThreshold S1: max acceptable fallback rate (0.0–1.0).
 * @property avgStreamingSizeMbThreshold S2: avg streaming payload above which
 *   we suggest queued (MB).
 * @property minOpsForCompressionCheck S3/S4: minimum uncompressed ops before
 *   suggesting compression.
 * @property compressionRatioThreshold S4: ratios above this are "poor"
 *   (compressed/source).
 * @property avgBatchSizeThreshold S5: avg batch size below which we suggest
 *   consolidation.
 * @property retryRateThreshold S6: max acceptable retry rate (0.0–1.0).
 * @property pollsPerIngestThreshold S7: max acceptable polls per ingest.
 * @property wastedBytesRateThreshold S8: max acceptable wasted-bytes ratio
 *   (0.0–1.0).
 */
data class IngestionAdvisorConfig(
    val enabled: Boolean = true,
    val windowSize: Int = 100,
    val evaluationInterval: Int = 50,
    val suggestionCooldown: Duration = Duration.ofMinutes(5),
    val fallbackRateThreshold: Double = 0.10,
    val avgStreamingSizeMbThreshold: Double = 4.0,
    val minOpsForCompressionCheck: Int = 50,
    val compressionRatioThreshold: Double = 0.80,
    val avgBatchSizeThreshold: Double = 2.0,
    val retryRateThreshold: Double = 0.30,
    val pollsPerIngestThreshold: Double = 10.0,
    val wastedBytesRateThreshold: Double = 0.05,
) {
    init {
        require(windowSize > 0) { "windowSize must be positive" }
        require(evaluationInterval > 0) {
            "evaluationInterval must be positive"
        }
    }
}
