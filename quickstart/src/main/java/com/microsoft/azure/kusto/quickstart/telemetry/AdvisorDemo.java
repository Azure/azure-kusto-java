package com.microsoft.azure.kusto.quickstart.telemetry;

import com.azure.identity.AzureCliCredentialBuilder;
import com.microsoft.azure.kusto.ingest.v2.builders.QueuedIngestClientBuilder;
import com.microsoft.azure.kusto.ingest.v2.client.QueuedIngestClient;
import com.microsoft.azure.kusto.ingest.v2.models.Format;
import com.microsoft.azure.kusto.ingest.v2.source.StreamSource;
import com.microsoft.azure.kusto.ingest.v2.telemetry.IngestionAdvisorConfig;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.exporter.logging.LoggingMetricExporter;
import io.opentelemetry.exporter.logging.LoggingSpanExporter;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

/**
 * Demo that triggers IngestionAdvisor smart suggestions by performing
 * multiple small ingestions with aggressive thresholds.
 *
 * <p>This demonstrates the COGS advisor detecting anti-patterns and
 * emitting actionable suggestions via SLF4J WARN logs and OTel metrics.
 *
 * <h2>Usage</h2>
 * <pre>
 * # Direct-to-Kusto (DEFAULT — zero infrastructure, no collector needed):
 * export DM_CONNECTION_STRING=https://ingest-mycluster.region.kusto.windows.net
 * mvn -pl quickstart exec:java \
 *   -Dexec.mainClass="com.microsoft.azure.kusto.quickstart.telemetry.AdvisorDemo"
 *
 * # Console logging (for debugging):
 * export OTEL_EXPORTER=logging
 * mvn -pl quickstart exec:java \
 *   -Dexec.mainClass="com.microsoft.azure.kusto.quickstart.telemetry.AdvisorDemo"
 * </pre>
 */
public class AdvisorDemo {

    private static final int INGESTION_COUNT = 10;

    public static void main(String[] args) throws Exception {
        String dmUrl = System.getenv("DM_CONNECTION_STRING");
        String database = System.getenv("KUSTO_DB");
        String table = System.getenv("KUSTO_TABLE");
        String exporterMode = System.getenv("OTEL_EXPORTER"); // null=kusto, "logging"

        if (dmUrl == null || dmUrl.isBlank()) {
            System.err.println("Set DM_CONNECTION_STRING env var");
            System.exit(1);
        }
        if (database == null) database = "e2e";
        if (table == null) table = "TelemetryTest";

        boolean useLogging = "logging".equalsIgnoreCase(exporterMode);
        boolean useKusto = !useLogging; // default: direct-to-Kusto

        System.out.println("╔══════════════════════════════════════════════════════╗");
        System.out.println("║  IngestionAdvisor Smart Suggestions Demo            ║");
        System.out.println("║  Telemetry: " + (useKusto ? "Direct-to-Kusto (zero infra)" : "Logging (stdout)             ") + "       ║");
        System.out.println("╚══════════════════════════════════════════════════════╝");

        // Aggressive advisor config: small window, evaluate after every 3 ops,
        // zero cooldown so suggestions repeat immediately for demo purposes.
        IngestionAdvisorConfig advisorConfig = new IngestionAdvisorConfig(
                /* enabled */                    true,
                /* windowSize */                 10,
                /* evaluationInterval */         3,     // evaluate every 3 ops
                /* suggestionCooldown */         Duration.ZERO, // no cooldown for demo
                /* fallbackRateThreshold */      0.10,
                /* avgStreamingSizeMbThreshold */4.0,
                /* minOpsForCompressionCheck */  2,     // lowered from 50
                /* compressionRatioThreshold */  0.80,
                /* avgBatchSizeThreshold */      2.0,
                /* retryRateThreshold */         0.30,
                /* pollsPerIngestThreshold */    10.0,
                /* wastedBytesRateThreshold */   0.05
        );

        var credential = new AzureCliCredentialBuilder().build();
        var builder = QueuedIngestClientBuilder
                .create(dmUrl)
                .withAuthentication(credential)
                .withAdvisor(true, advisorConfig)
                .withClientDetails("AdvisorDemo", "1.0.0", null);

        OpenTelemetrySdk otel = null;
        if (useKusto) {
            // Zero-infra: telemetry goes directly into Kusto tables
            builder.withTelemetryToKusto(database);
        } else {
            otel = createLoggingOtel();
            builder.withOpenTelemetry(otel);
        }

        QueuedIngestClient client = builder.build();

        System.out.println("\n▸ Performing " + INGESTION_COUNT
                + " small CSV ingestions (no compression)...");
        System.out.println("  Advisor evaluates every 3 ops. Watch for [KUSTO-ADVISOR] WARN logs.\n");

        // Send multiple small uncompressed CSV payloads.
        // This should trigger:
        //   S5 (small batch size — each ingest has 1 blob, threshold is 2)
        //   S3 (no compression on CSV — if enough uncompressed ops seen)
        for (int i = 1; i <= INGESTION_COUNT; i++) {
            String csv = "Name,Age,City\nUser" + i + "," + (20 + i) + ",City" + i + "\n";
            var source = new StreamSource(
                    new ByteArrayInputStream(csv.getBytes(StandardCharsets.UTF_8)),
                    Format.csv
            );
            try {
                var response = client.ingestAsyncJava(database, table, source, null).get();
                System.out.println("  [" + i + "/" + INGESTION_COUNT + "] ✓ Ingested (kind="
                        + response.getIngestionType() + ")");
            } catch (Exception e) {
                System.out.println("  [" + i + "/" + INGESTION_COUNT + "] ✗ Failed: "
                        + e.getMessage());
            }

            // Small delay to let metrics flush
            if (i % 3 == 0) {
                Thread.sleep(2000);
            }
        }

        System.out.println("\n▸ Flushing telemetry...");
        client.close();
        if (otel != null) otel.close();

        System.out.println("\n════════════════════════════════════════════════════════");
        System.out.println("Demo complete!");
        System.out.println("  • [KUSTO-ADVISOR] suggestions appear as WARN logs above");
        System.out.println("  • kusto.ingest.suggestion.count metric tracks triggers");
        if (useKusto) {
            System.out.println("  • Telemetry is in your ADX cluster. Query:");
            System.out.println("      OTELTraces | take 10");
            System.out.println("      OTELMetrics | where MetricName startswith 'kusto' | take 10");
        }
        System.out.println("════════════════════════════════════════════════════════");
    }

    private static OpenTelemetrySdk createLoggingOtel() {
        Resource res = resource();
        return OpenTelemetrySdk.builder()
                .setTracerProvider(SdkTracerProvider.builder()
                        .addSpanProcessor(SimpleSpanProcessor.create(LoggingSpanExporter.create()))
                        .setResource(res).build())
                .setMeterProvider(SdkMeterProvider.builder()
                        .registerMetricReader(PeriodicMetricReader.builder(
                                LoggingMetricExporter.create()
                        ).setInterval(Duration.ofSeconds(5)).build())
                        .setResource(res).build())
                .build();
    }

    private static Resource resource() {
        return Resource.getDefault().merge(Resource.create(Attributes.of(
                AttributeKey.stringKey("service.name"), "kusto-advisor-demo",
                AttributeKey.stringKey("service.version"), "1.0.0"
        )));
    }
}
