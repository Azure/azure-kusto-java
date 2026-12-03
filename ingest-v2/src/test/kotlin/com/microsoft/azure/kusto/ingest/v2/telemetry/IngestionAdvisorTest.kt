// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.telemetry

import io.opentelemetry.api.OpenTelemetry
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.time.ZoneId
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class IngestionAdvisorTest {
    private lateinit var metricReader: InMemoryMetricReader
    private lateinit var telemetry: IngestTelemetry
    private lateinit var fixedClock: Clock
    private var logOutput = mutableListOf<String>()

    @BeforeEach
    fun setup() {
        metricReader = InMemoryMetricReader.create()
        val otel: OpenTelemetry =
            OpenTelemetrySdk.builder()
                .setMeterProvider(
                    SdkMeterProvider.builder()
                        .registerMetricReader(metricReader)
                        .build(),
                )
                .build()
        telemetry = IngestTelemetry.create(otel)
        fixedClock =
            Clock.fixed(
                Instant.parse("2026-01-01T00:00:00Z"),
                ZoneId.of("UTC"),
            )
        logOutput.clear()
    }

    private fun createAdvisor(
        config: IngestionAdvisorConfig =
            IngestionAdvisorConfig(
                windowSize = 10,
                evaluationInterval = 5,
                suggestionCooldown = Duration.ofMinutes(5),
            ),
    ): IngestionAdvisor {
        return IngestionAdvisor(
            config = config,
            telemetry = telemetry,
            clock = fixedClock,
        )
    }

    @Test
    fun `S1 - high fallback rate triggers suggestion`() {
        val advisor = createAdvisor()
        // 4 out of 5 ops fell back — 80% > 10% threshold
        repeat(4) {
            advisor.record(
                OperationRecord(
                    kind = "queued",
                    fellBackToQueued = true,
                    format = "csv",
                ),
            )
        }
        advisor.record(OperationRecord(kind = "streaming", format = "csv"))

        val metrics = metricReader.collectAllMetrics()
        val suggestions =
            metrics.filter { it.name == "kusto.ingest.suggestion.count" }
        assertTrue(suggestions.isNotEmpty())
    }

    @Test
    fun `S2 - large streaming payloads triggers suggestion`() {
        val advisor = createAdvisor()
        val largeSize = 5L * 1024 * 1024 // 5MB avg
        repeat(5) {
            advisor.record(
                OperationRecord(
                    kind = "streaming",
                    bytesSource = largeSize,
                    format = "csv",
                ),
            )
        }

        val metrics = metricReader.collectAllMetrics()
        val suggestions =
            metrics.filter { it.name == "kusto.ingest.suggestion.count" }
        assertTrue(suggestions.isNotEmpty())
    }

    @Test
    fun `S3 - no compression on csv triggers suggestion`() {
        val advisor =
            createAdvisor(
                IngestionAdvisorConfig(
                    windowSize = 60,
                    evaluationInterval = 55,
                    minOpsForCompressionCheck = 50,
                    suggestionCooldown = Duration.ofMinutes(5),
                ),
            )
        repeat(55) {
            advisor.record(
                OperationRecord(
                    kind = "queued",
                    format = "csv",
                    compressionType = "none",
                ),
            )
        }

        val metrics = metricReader.collectAllMetrics()
        val suggestions =
            metrics.filter { it.name == "kusto.ingest.suggestion.count" }
        assertTrue(suggestions.isNotEmpty())
    }

    @Test
    fun `S4 - poor compression ratio triggers suggestion`() {
        val advisor = createAdvisor()
        repeat(5) {
            advisor.record(
                OperationRecord(
                    kind = "queued",
                    bytesSource = 1000,
                    // 0.9 ratio > 0.8 threshold
                    bytesCompressed = 900,
                    format = "csv",
                    compressionType = "gzip",
                ),
            )
        }

        val metrics = metricReader.collectAllMetrics()
        val suggestions =
            metrics.filter { it.name == "kusto.ingest.suggestion.count" }
        assertTrue(suggestions.isNotEmpty())
    }

    @Test
    fun `S5 - small batch sizes triggers suggestion`() {
        val advisor = createAdvisor()
        repeat(5) {
            advisor.record(
                OperationRecord(
                    kind = "queued",
                    // avg < 2 threshold
                    batchSize = 1,
                    format = "csv",
                ),
            )
        }

        val metrics = metricReader.collectAllMetrics()
        val suggestions =
            metrics.filter { it.name == "kusto.ingest.suggestion.count" }
        assertTrue(suggestions.isNotEmpty())
    }

    @Test
    fun `S6 - high retry rate triggers suggestion`() {
        val advisor = createAdvisor()
        repeat(5) {
            advisor.record(
                OperationRecord(
                    kind = "streaming",
                    // avg 2 retries/op > 0.3 threshold
                    retries = 2,
                    format = "csv",
                ),
            )
        }

        val metrics = metricReader.collectAllMetrics()
        val suggestions =
            metrics.filter { it.name == "kusto.ingest.suggestion.count" }
        assertTrue(suggestions.isNotEmpty())
    }

    @Test
    fun `S7 - excessive polling triggers suggestion`() {
        val advisor = createAdvisor()
        repeat(5) {
            advisor.record(
                OperationRecord(
                    kind = "queued",
                    // avg 15 > 10 threshold
                    polls = 15,
                    format = "csv",
                ),
            )
        }

        val metrics = metricReader.collectAllMetrics()
        val suggestions =
            metrics.filter { it.name == "kusto.ingest.suggestion.count" }
        assertTrue(suggestions.isNotEmpty())
    }

    @Test
    fun `S8 - high wasted bytes triggers suggestion`() {
        val advisor = createAdvisor()
        repeat(5) {
            advisor.record(
                OperationRecord(
                    kind = "streaming",
                    bytesSource = 1000,
                    // 10% > 5% threshold
                    bytesWasted = 100,
                    format = "csv",
                ),
            )
        }

        val metrics = metricReader.collectAllMetrics()
        val suggestions =
            metrics.filter { it.name == "kusto.ingest.suggestion.count" }
        assertTrue(suggestions.isNotEmpty())
    }

    @Test
    fun `cooldown prevents repeated suggestions`() {
        val advisor = createAdvisor()
        // Trigger S5 twice in quick succession
        repeat(10) {
            advisor.record(
                OperationRecord(
                    kind = "queued",
                    batchSize = 1,
                    format = "csv",
                ),
            )
        }

        val metrics = metricReader.collectAllMetrics()
        val suggestions =
            metrics.filter { it.name == "kusto.ingest.suggestion.count" }
        // S5 should fire only once due to cooldown
        if (suggestions.isNotEmpty()) {
            val totalCount =
                suggestions
                    .flatMap { it.longSumData.points }
                    .sumOf { it.value }
            assertEquals(
                1,
                totalCount,
                "S5 should only fire once due to cooldown",
            )
        }
    }

    @Test
    fun `disabled advisor does not emit`() {
        val advisor =
            createAdvisor(
                IngestionAdvisorConfig(
                    enabled = false,
                    windowSize = 10,
                    evaluationInterval = 5,
                ),
            )
        repeat(5) {
            advisor.record(
                OperationRecord(
                    kind = "queued",
                    batchSize = 1,
                    format = "csv",
                ),
            )
        }

        val metrics = metricReader.collectAllMetrics()
        val suggestions =
            metrics.filter { it.name == "kusto.ingest.suggestion.count" }
        assertTrue(
            suggestions.isEmpty() ||
                suggestions
                    .flatMap { it.longSumData.points }
                    .sumOf { it.value } == 0L,
        )
    }

    @Test
    fun `below threshold does not trigger`() {
        val advisor = createAdvisor()
        // Healthy operations — no suggestion should fire
        repeat(5) {
            advisor.record(
                OperationRecord(
                    kind = "queued",
                    batchSize = 10,
                    bytesSource = 1000,
                    bytesCompressed = 200,
                    retries = 0,
                    polls = 2,
                    bytesWasted = 0,
                    format = "parquet",
                    compressionType = "gzip",
                ),
            )
        }

        val metrics = metricReader.collectAllMetrics()
        val suggestions =
            metrics.filter { it.name == "kusto.ingest.suggestion.count" }
        assertTrue(
            suggestions.isEmpty() ||
                suggestions
                    .flatMap { it.longSumData.points }
                    .sumOf { it.value } == 0L,
        )
    }
}
