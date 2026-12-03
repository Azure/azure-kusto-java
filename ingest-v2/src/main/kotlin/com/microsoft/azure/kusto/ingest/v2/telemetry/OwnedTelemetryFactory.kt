// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.telemetry

import com.microsoft.azure.kusto.ingest.v2.IngestClientBase
import com.microsoft.azure.kusto.ingest.v2.KustoBaseApiClient
import com.microsoft.azure.kusto.ingest.v2.UPLOAD_CONTAINER_MAX_CONCURRENCY
import com.microsoft.azure.kusto.ingest.v2.UPLOAD_CONTAINER_MAX_DATA_SIZE_BYTES
import com.microsoft.azure.kusto.ingest.v2.common.DefaultConfigurationCache
import com.microsoft.azure.kusto.ingest.v2.common.models.ClientDetails
import com.microsoft.azure.kusto.ingest.v2.uploader.ManagedUploader
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader
import io.opentelemetry.sdk.resources.Resource
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.export.BatchSpanProcessor
import org.slf4j.LoggerFactory
import java.time.Duration

/**
 * Builds an [IngestTelemetry] backed by an internally-owned `OpenTelemetrySdk`
 * that exports directly into Azure Data Explorer via [KustoSpanExporter] and
 * [KustoMetricExporter].
 *
 * Used only when a user opts in via `withTelemetryToKusto(...)`. The returned
 * [IngestTelemetry] owns the SDK and shuts it down on [IngestTelemetry.close].
 */
internal object OwnedTelemetryFactory {
    private val logger =
        LoggerFactory.getLogger(OwnedTelemetryFactory::class.java)

    /** Marks the resource so dashboards can filter SDK-emitted telemetry. */
    private const val SERVICE_NAME = "kusto-ingest-v2"

    /**
     * Builds an [IngestTelemetry] for the given [TelemetryConfig.OwnedKusto].
     *
     * Spins up its own [DefaultConfigurationCache], [KustoBaseApiClient], and
     * [ManagedUploader] dedicated to telemetry — this isolates the export path
     * from the user's primary ingestion configuration so a problem on one side
     * cannot cascade into the other (within the bounds of the chosen cluster).
     */
    fun build(cfg: TelemetryConfig.OwnedKusto): IngestTelemetry {
        val clientDetails =
            ClientDetails.fromConnectorDetails(
                name = "TelemetryExporter",
                version = "1.0.0",
                sendUser = false,
            )

        val dmUrl =
            IngestClientBase.getIngestionEndpoint(cfg.clusterUri)
                ?: cfg.clusterUri

        val configurationCache =
            DefaultConfigurationCache(
                dmUrl = dmUrl,
                tokenCredential = cfg.credential,
                skipSecurityChecks = cfg.skipSecurityChecks,
                clientDetails = clientDetails,
            )

        val apiClient =
            KustoBaseApiClient(
                dmUrl = dmUrl,
                tokenCredential = cfg.credential,
                skipSecurityChecks = cfg.skipSecurityChecks,
                clientDetails = clientDetails,
            )

        val uploader =
            ManagedUploader.builder()
                .withConfigurationCache(configurationCache)
                .withTokenCredential(cfg.credential)
                .withMaxConcurrency(UPLOAD_CONTAINER_MAX_CONCURRENCY)
                .withMaxDataSize(UPLOAD_CONTAINER_MAX_DATA_SIZE_BYTES)
                .build()

        val spanExporter =
            KustoSpanExporter(
                apiClient = apiClient,
                uploader = uploader,
                database = cfg.database,
                table = cfg.tables.tracesTable,
            )

        val metricExporter =
            KustoMetricExporter(
                apiClient = apiClient,
                uploader = uploader,
                database = cfg.database,
                table = cfg.tables.metricsTable,
            )

        val resource =
            Resource.getDefault()
                .toBuilder()
                .put("service.name", SERVICE_NAME)
                .build()

        // BatchSpanProcessor with conservative defaults to keep memory bounded
        // even under high ingest QPS. exportTimeout is short so a stuck
        // observability cluster cannot block user ingestion threads.
        val tracerProvider =
            SdkTracerProvider.builder()
                .setResource(resource)
                .addSpanProcessor(
                    BatchSpanProcessor.builder(spanExporter)
                        .setScheduleDelay(Duration.ofSeconds(5))
                        .setExporterTimeout(
                            Duration.ofSeconds(30),
                        )
                        .setMaxQueueSize(2048)
                        .setMaxExportBatchSize(512)
                        .build(),
                )
                .build()

        val meterProvider =
            SdkMeterProvider.builder()
                .setResource(resource)
                .registerMetricReader(
                    PeriodicMetricReader.builder(metricExporter)
                        .setInterval(
                            Duration.ofMillis(
                                cfg
                                    .metricExportIntervalMs,
                            ),
                        )
                        .build(),
                )
                .build()

        val sdk =
            OpenTelemetrySdk.builder()
                .setTracerProvider(tracerProvider)
                .setMeterProvider(meterProvider)
                .build()

        logger.info(
            "Built owned OpenTelemetrySdk exporting to {} ({}.{} traces, {}.{} metrics)",
            cfg.clusterUri,
            cfg.database,
            cfg.tables.tracesTable,
            cfg.database,
            cfg.tables.metricsTable,
        )

        return IngestTelemetry.createOwned(sdk)
    }
}
