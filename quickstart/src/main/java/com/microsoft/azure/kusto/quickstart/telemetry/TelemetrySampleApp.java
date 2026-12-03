package com.microsoft.azure.kusto.quickstart.telemetry;

import com.azure.identity.AzureCliCredentialBuilder;
import com.microsoft.azure.kusto.ingest.v2.builders.QueuedIngestClientBuilder;
import com.microsoft.azure.kusto.ingest.v2.client.IngestionOperation;
import com.microsoft.azure.kusto.ingest.v2.client.QueuedIngestClient;
import com.microsoft.azure.kusto.ingest.v2.common.models.ExtendedIngestResponse;
import com.microsoft.azure.kusto.ingest.v2.models.Format;
import com.microsoft.azure.kusto.ingest.v2.source.StreamSource;
import com.microsoft.azure.kusto.ingest.v2.telemetry.IngestionAdvisorConfig;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.exporter.logging.LoggingMetricExporter;
import io.opentelemetry.exporter.logging.LoggingSpanExporter;
import io.opentelemetry.exporter.otlp.metrics.OtlpGrpcMetricExporter;
import io.opentelemetry.exporter.otlp.trace.OtlpGrpcSpanExporter;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.BatchSpanProcessor;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

/**
 * End-to-end sample demonstrating ingest-v2 client-side telemetry with
 * OpenTelemetry.
 *
 * <h2>What this sample shows</h2>
 * <ul>
 *   <li>Setting up OTel SDK with exporters</li>
 *   <li>Passing OTel instance to ingest-v2 builders via {@code withOpenTelemetry()}</li>
 *   <li>Configuring the IngestionAdvisor for smart COGS suggestions</li>
 *   <li>Ingesting data and observing telemetry output</li>
 * </ul>
 *
 * <h2>Prerequisites</h2>
 * <ol>
 *   <li>Set env var {@code DM_CONNECTION_STRING} to your Kusto DM endpoint</li>
 *   <li>Set env var {@code KUSTO_DB} to your database name (default: e2e)</li>
 *   <li>Set env var {@code KUSTO_TABLE} to your table name (default: TelemetryTest)</li>
 * </ol>
 *
 * <h2>Running modes</h2>
 *
 * <h3>Mode 1: Console output (default — no collector needed)</h3>
 * Telemetry is printed to stdout via the OTel logging exporter.
 * <pre>
 * export DM_CONNECTION_STRING=https://ingest-mycluster.region.kusto.windows.net
 * mvn -pl quickstart exec:java \
 *   -Dexec.mainClass="com.microsoft.azure.kusto.quickstart.telemetry.TelemetrySampleApp"
 * </pre>
 *
 * <h3>Mode 2: With Azure Data Explorer + Grafana</h3>
 * Telemetry flows: App → OTel Collector → ADX tables → Grafana (ADX datasource).
 * <pre>
 * # 1. Create OTel tables in your ADX cluster (run once):
 * #    Execute quickstart/setup-otel-tables.kql in Kusto Web Explorer
 *
 * # 2. Start OTel Collector + Grafana:
 * docker compose -f quickstart/docker-compose-telemetry.yml up -d
 *
 * # 3. Run with OTLP export:
 * export OTEL_EXPORTER=otlp
 * mvn -pl quickstart exec:java \
 *   -Dexec.mainClass="com.microsoft.azure.kusto.quickstart.telemetry.TelemetrySampleApp"
 *
 * # 4. Open Grafana at http://localhost:3000 (admin/admin)
 * #    Use Azure Data Explorer datasource with KQL queries from
 * #    quickstart/dashboard-queries.kql
 * </pre>
 *
 * <h2>Dashboard queries</h2>
 * See {@code quickstart/dashboard-queries.kql} for 12 pre-built KQL panels
 * covering throughput, latency, compression, wasted bytes, fallback rate,
 * advisor suggestions, batch size, and trace exploration.
 */
public class TelemetrySampleApp {

    public static void main(String[] args) throws Exception {
        // ── 1. Read configuration from environment ──────────────────
        String dmUrl = System.getenv("DM_CONNECTION_STRING");
        String database = System.getenv("KUSTO_DB");
        String table = System.getenv("KUSTO_TABLE");
        boolean useOtlp = "otlp".equalsIgnoreCase(System.getenv("OTEL_EXPORTER"));

        if (dmUrl == null || dmUrl.isBlank()) {
            System.err.println("Set DM_CONNECTION_STRING env var (e.g. https://ingest-mycluster.region.kusto.windows.net)");
            System.exit(1);
        }
        if (database == null) database = "e2e";
        if (table == null) table = "TelemetryTest";

        // ── 2. Set up OpenTelemetry SDK ─────────────────────────────
        //
        // By default, uses the LoggingExporter which prints all spans
        // and metrics to stdout — great for verifying telemetry works
        // without any external infrastructure.
        //
        // Set OTEL_EXPORTER=otlp to switch to OTLP gRPC (localhost:4317)
        // for Grafana/OTel Collector.
        OpenTelemetrySdk openTelemetry = useOtlp
                ? createOtlpOpenTelemetry()
                : createLoggingOpenTelemetry();

        System.out.println("╔══════════════════════════════════════════════════════╗");
        System.out.println("║  Kusto ingest-v2 Telemetry Sample                   ║");
        System.out.println("║  Exporter: " + (useOtlp ? "OTLP gRPC (localhost:4317)" : "Logging (stdout)        ") + "       ║");
        System.out.println("╚══════════════════════════════════════════════════════╝");

        // ── 3. Build ingest client with telemetry enabled ───────────
        //
        // Two key builder methods:
        //   .withOpenTelemetry(otel)   — passes your OTel SDK instance
        //   .withAdvisor(true, config) — enables the COGS advisor
        //
        // The advisor analyzes the last 100 operations and emits
        // suggestions via SLF4J WARN logs + OTel span events when it
        // detects anti-patterns (see IngestionAdvisorConfig for thresholds).
        var credential = new AzureCliCredentialBuilder().build();

        IngestionAdvisorConfig advisorConfig = new IngestionAdvisorConfig(
                /* enabled */                    true,
                /* windowSize */                 100,
                /* evaluationInterval */         50,
                /* suggestionCooldown */         Duration.ofMinutes(5),
                /* fallbackRateThreshold */      0.10,
                /* avgStreamingSizeMbThreshold */4.0,
                /* minOpsForCompressionCheck */  50,
                /* compressionRatioThreshold */  0.80,
                /* avgBatchSizeThreshold */      2.0,
                /* retryRateThreshold */         0.30,
                /* pollsPerIngestThreshold */    10.0,
                /* wastedBytesRateThreshold */   0.05
        );

        System.out.println("\n▸ Building QueuedIngestClient with telemetry + advisor...");

        QueuedIngestClient client = QueuedIngestClientBuilder
                .create(dmUrl)
                .withAuthentication(credential)
                .withOpenTelemetry(openTelemetry)          // ← telemetry
                .withAdvisor(true, advisorConfig)           // ← COGS advisor
                .withClientDetails("TelemetrySample", "1.0.0", null)
                .build();

        System.out.println("  ✓ Client built with OpenTelemetry and IngestionAdvisor enabled");

        // ── 4. Ingest data ──────────────────────────────────────────
        //
        // Each ingestion call now automatically:
        //  - Creates an OTel span "kusto.ingest" with db/table/kind attrs
        //  - Records kusto.ingest.duration, kusto.ingest.count, etc.
        //  - Records kusto.ingest.bytes.sent, bytes.source, bytes.compressed
        //  - Feeds the operation into the IngestionAdvisor
        System.out.println("\n▸ Ingesting sample CSV data...");

        String csvData = "Name,Age,City\nAlice,30,Seattle\nBob,25,Portland\n";
        var streamSource = new StreamSource(
                new ByteArrayInputStream(csvData.getBytes(StandardCharsets.UTF_8)),
                Format.csv
        );

        try {
            ExtendedIngestResponse response = client.ingestAsyncJava(
                    database, table, streamSource, null
            ).get();
            System.out.println("  ✓ Ingestion completed. Operation ID: "
                    + response.getIngestResponse().getIngestionOperationId()
                    + ", Kind: " + response.getIngestionType());

            // ── 5. Check operation status (triggers poll metrics) ───
            IngestionOperation operation = new IngestionOperation(
                    response.getIngestResponse().getIngestionOperationId(),
                    database, table,
                    response.getIngestionType()
            );
            var status = client.getOperationSummaryAsyncJava(operation).get();
            System.out.println("  ✓ Operation status: " + status);
        } catch (Exception e) {
            System.out.println("  ✗ Ingestion failed: " + e.getMessage());
            System.out.println("  (Telemetry was still emitted — check spans/metrics below)");
        }

        // ── 6. Cleanup ──────────────────────────────────────────────
        client.close();

        // Flush remaining telemetry before exit
        System.out.println("\n▸ Flushing telemetry...");
        openTelemetry.close();

        System.out.println("\n════════════════════════════════════════════════════════");
        System.out.println("Done! Telemetry output appears above (spans + metrics).");
        System.out.println("Advisor suggestions (if any) appear as WARN logs");
        System.out.println("prefixed with [KUSTO-ADVISOR].");
        System.out.println("════════════════════════════════════════════════════════");
    }

    /**
     * Creates OTel SDK with Logging exporter (prints to stdout).
     * Use this for local development and demos without a collector.
     */
    private static OpenTelemetrySdk createLoggingOpenTelemetry() {
        Resource resource = Resource.getDefault()
                .merge(Resource.create(Attributes.of(
                        AttributeKey.stringKey("service.name"), "kusto-ingest-v2-sample",
                        AttributeKey.stringKey("service.version"), "1.0.0"
                )));

        SdkTracerProvider tracerProvider = SdkTracerProvider.builder()
                .addSpanProcessor(SimpleSpanProcessor.create(
                        LoggingSpanExporter.create()))
                .setResource(resource)
                .build();

        SdkMeterProvider meterProvider = SdkMeterProvider.builder()
                .registerMetricReader(PeriodicMetricReader.builder(
                        LoggingMetricExporter.create()
                ).setInterval(Duration.ofSeconds(5)).build())
                .setResource(resource)
                .build();

        return OpenTelemetrySdk.builder()
                .setTracerProvider(tracerProvider)
                .setMeterProvider(meterProvider)
                .build();
    }

    /**
     * Creates OTel SDK with OTLP gRPC exporters for Grafana / OTel Collector.
     * Requires an OTel Collector at localhost:4317.
     */
    private static OpenTelemetrySdk createOtlpOpenTelemetry() {
        Resource resource = Resource.getDefault()
                .merge(Resource.create(Attributes.of(
                        AttributeKey.stringKey("service.name"), "kusto-ingest-v2-sample",
                        AttributeKey.stringKey("service.version"), "1.0.0"
                )));

        SdkTracerProvider tracerProvider = SdkTracerProvider.builder()
                .addSpanProcessor(BatchSpanProcessor.builder(
                        OtlpGrpcSpanExporter.builder()
                                .setEndpoint("http://localhost:4317")
                                .build()
                ).build())
                .setResource(resource)
                .build();

        SdkMeterProvider meterProvider = SdkMeterProvider.builder()
                .registerMetricReader(PeriodicMetricReader.builder(
                        OtlpGrpcMetricExporter.builder()
                                .setEndpoint("http://localhost:4317")
                                .build()
                ).setInterval(Duration.ofSeconds(10)).build())
                .setResource(resource)
                .build();

        return OpenTelemetrySdk.builder()
                .setTracerProvider(tracerProvider)
                .setMeterProvider(meterProvider)
                .build();
    }
}

