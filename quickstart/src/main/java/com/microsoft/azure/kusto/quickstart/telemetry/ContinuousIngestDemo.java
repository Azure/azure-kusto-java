package com.microsoft.azure.kusto.quickstart.telemetry;

import com.azure.identity.AzureCliCredentialBuilder;
import com.microsoft.azure.kusto.ingest.v2.builders.ManagedStreamingIngestClientBuilder;
import com.microsoft.azure.kusto.ingest.v2.builders.QueuedIngestClientBuilder;
import com.microsoft.azure.kusto.ingest.v2.builders.StreamingIngestClientBuilder;
import com.microsoft.azure.kusto.ingest.v2.client.IngestClient;
import com.microsoft.azure.kusto.ingest.v2.common.models.ExtendedIngestResponse;
import com.microsoft.azure.kusto.ingest.v2.models.Format;
import com.microsoft.azure.kusto.ingest.v2.source.StreamSource;
import com.microsoft.azure.kusto.ingest.v2.telemetry.IngestionAdvisorConfig;
import com.microsoft.azure.kusto.ingest.v2.telemetry.TelemetryTables;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Continuous ingestion load generator that exports SDK telemetry to ADX
 * for query-based analysis over an extended period.
 *
 * <p>Each ingestion is sent through one of the three ingest-v2 clients in turn
 * (queued, streaming, managed streaming), so telemetry covers all of them.
 * Every client writes its own telemetry to OTELTraces / OTELMetrics in
 * {@code KUSTO_DB} on the same cluster.
 *
 * <pre>
 * export DM_CONNECTION_STRING=https://ingest-sdkse2etestppe.westus2.kusto.windows.net
 * export DURATION_MINUTES=5 INTERVAL_SECONDS=10   # optional
 * export FAILURE_RATE=0.1   # optional: share of ingestions sent to a missing table
 * mvn -pl quickstart exec:java \
 *   -Dexec.mainClass="com.microsoft.azure.kusto.quickstart.telemetry.ContinuousIngestDemo"
 * </pre>
 */
public class ContinuousIngestDemo {

    private static final DateTimeFormatter FMT =
            DateTimeFormatter.ofPattern("HH:mm:ss").withZone(ZoneId.systemDefault());
    private static final Random RNG = new Random();

    public static void main(String[] args) throws Exception {
        String dmUrl = System.getenv("DM_CONNECTION_STRING");
        String database = System.getenv("KUSTO_DB");
        String table = System.getenv("KUSTO_TABLE");
        int durationMinutes = Integer.parseInt(
                System.getenv().getOrDefault("DURATION_MINUTES", "60"));
        int intervalSeconds = Integer.parseInt(
                System.getenv().getOrDefault("INTERVAL_SECONDS", "30"));
        double failureRate = Double.parseDouble(
                System.getenv().getOrDefault("FAILURE_RATE", "0"));
        long metricIntervalMs = 1000L * Integer.parseInt(
                System.getenv().getOrDefault("METRIC_EXPORT_SECONDS", "15"));

        if (dmUrl == null || dmUrl.isBlank()) {
            System.err.println("Set DM_CONNECTION_STRING env var");
            System.exit(1);
        }
        if (database == null) database = "e2e";
        if (table == null) table = "TelemetryTest";
        // Streaming ingestion talks to the engine endpoint, queued to the DM one.
        String engineUrl = System.getenv().getOrDefault(
                "ENGINE_URL", dmUrl.replace("://ingest-", "://"));

        System.out.println("╔══════════════════════════════════════════════════════════╗");
        System.out.println("║  Continuous Ingestion — SDK Telemetry Demo              ║");
        System.out.println("╠══════════════════════════════════════════════════════════╣");
        System.out.println("║  Cluster:   " + pad(dmUrl, 43) + "║");
        System.out.println("║  Database:  " + pad(database, 43) + "║");
        System.out.println("║  Table:     " + pad(table, 43) + "║");
        System.out.println("║  Duration:  " + pad(durationMinutes + " minutes", 43) + "║");
        System.out.println("║  Interval:  " + pad(intervalSeconds + "s between batches", 43) + "║");
        System.out.println("║  Telemetry: Direct-to-Kusto (OTELTraces + OTELMetrics)  ║");
        System.out.println("╚══════════════════════════════════════════════════════════╝");
        System.out.println();

        var credential = new AzureCliCredentialBuilder().build();
        var advisorConfig = new IngestionAdvisorConfig(
                true, 20, 5, Duration.ofMinutes(2),
                0.10, 4.0, 5, 0.80, 2.0, 0.30, 10.0, 0.05);

        TelemetryTables tables = TelemetryTables.defaults();
        Map<String, IngestClient> clients = new LinkedHashMap<>();
        clients.put("queued", QueuedIngestClientBuilder.create(dmUrl)
                .withAuthentication(credential)
                .withAdvisor(true, advisorConfig)
                .withTelemetryToKusto(engineUrl, database, credential, tables, metricIntervalMs)
                .withClientDetails("ContinuousIngestDemo", "1.0.0", null)
                .build());
        clients.put("streaming", StreamingIngestClientBuilder.create(engineUrl)
                .withAuthentication(credential)
                .withAdvisor(true, advisorConfig)
                .withTelemetryToKusto(engineUrl, database, credential, tables, metricIntervalMs)
                .withClientDetails("ContinuousIngestDemo", "1.0.0", null)
                .build());
        clients.put("managed", ManagedStreamingIngestClientBuilder.create(dmUrl)
                .withAuthentication(credential)
                .withAdvisor(true, advisorConfig)
                .withTelemetryToKusto(engineUrl, database, credential, tables, metricIntervalMs)
                .withClientDetails("ContinuousIngestDemo", "1.0.0", null)
                .build());
        String[] kinds = clients.keySet().toArray(new String[0]);

        Instant deadline = Instant.now().plusSeconds(durationMinutes * 60L);
        AtomicInteger totalOps = new AtomicInteger(0);
        AtomicInteger totalErrors = new AtomicInteger(0);
        long totalBytesIngested = 0;
        int batchNum = 0;

        System.out.println("▸ Starting continuous ingestion until "
                + FMT.format(deadline) + " ...\n");

        while (Instant.now().isBefore(deadline)) {
            batchNum++;
            int batchSize = 1 + RNG.nextInt(5); // 1-5 ingestions per batch
            System.out.printf("[%s] Batch #%d — ingesting %d records...%n",
                    FMT.format(Instant.now()), batchNum, batchSize);

            for (int i = 0; i < batchSize; i++) {
                try {
                    String csv = generateCsvPayload(totalOps.get() + i);
                    byte[] csvBytes = csv.getBytes(StandardCharsets.UTF_8);
                    totalBytesIngested += csvBytes.length;
                    var source = new StreamSource(
                            new ByteArrayInputStream(csvBytes),
                            Format.csv
                    );
                    String kind = kinds[(totalOps.get() + totalErrors.get()) % kinds.length];
                    // Exercise failure diagnostics with a missing target table.
                    String target = RNG.nextDouble() < failureRate
                            ? table + "_DoesNotExist" : table;
                    ExtendedIngestResponse resp = clients.get(kind)
                            .ingestAsyncJava(database, target, source, null).get();
                    System.out.printf("  ✓ %-9s → submitted via %s (%.1f KB)%n",
                            kind, resp.getIngestionType(), csvBytes.length / 1024.0);
                    totalOps.incrementAndGet();
                } catch (Exception e) {
                    totalErrors.incrementAndGet();
                    System.out.printf("  ✗ Error: %s%n", e.getMessage());
                }
            }

            System.out.printf("  ✓ Done (%d calls: %d ok, %d failed, %.1f KB total)%n",
                    totalOps.get() + totalErrors.get(), totalOps.get(), totalErrors.get(),
                    totalBytesIngested / 1024.0);

            // Sleep with jitter
            long sleepMs = (intervalSeconds * 1000L)
                    + RNG.nextInt(intervalSeconds * 500);
            long remaining = Duration.between(Instant.now(), deadline).toMinutes();
            System.out.printf("  ⏳ Next batch in %ds (%d min remaining)%n%n",
                    sleepMs / 1000, remaining);
            Thread.sleep(sleepMs);
        }

        System.out.println("▸ Flushing telemetry...");
        for (IngestClient c : clients.values()) {
            c.close();
        }

        System.out.println();
        System.out.println("════════════════════════════════════════════════════════════");
        System.out.printf("  Completed: %d batches, %d ingest calls (%d ok, %d failed)%n",
                batchNum, totalOps.get() + totalErrors.get(), totalOps.get(), totalErrors.get());
        System.out.printf("  Total bytes ingested: %.2f MB%n",
                totalBytesIngested / (1024.0 * 1024.0));
        System.out.println("  Query exported telemetry using the examples in quickstart/DEMO.md.");
        System.out.println("════════════════════════════════════════════════════════════");
    }

    private static String generateCsvPayload(int seq) {
        String[] cities = {"Seattle", "Mumbai", "London", "Tokyo", "Berlin",
                "Sydney", "Toronto", "Sao Paulo"};
        // Vary payload sizes to produce realistic COGS patterns:
        //   30% tiny  (5-20 rows, ~200B-1KB)  → triggers S5 small batch warning
        //   40% medium (50-200 rows, ~3-15KB)  → normal operational size
        //   20% large  (500-2000 rows, ~30-120KB) → shows blob size distribution
        //   10% extra-large (5000-10000 rows, ~300KB-600KB) → realistic production size
        double r = RNG.nextDouble();
        int rows;
        if (r < 0.30) {
            rows = 5 + RNG.nextInt(16);       // 5-20 rows
        } else if (r < 0.70) {
            rows = 50 + RNG.nextInt(151);     // 50-200 rows
        } else if (r < 0.90) {
            rows = 500 + RNG.nextInt(1501);   // 500-2000 rows
        } else {
            rows = 5000 + RNG.nextInt(5001);  // 5000-10000 rows
        }
        StringBuilder sb = new StringBuilder(rows * 60);
        sb.append("Name,Age,City,Timestamp,Value\n");
        for (int r2 = 0; r2 < rows; r2++) {
            sb.append("User").append(seq).append("_").append(r2).append(",");
            sb.append(20 + RNG.nextInt(50)).append(",");
            sb.append(cities[RNG.nextInt(cities.length)]).append(",");
            sb.append(Instant.now()).append(",");
            sb.append(String.format("%.2f", RNG.nextDouble() * 1000)).append("\n");
        }
        return sb.toString();
    }

    private static String pad(String s, int width) {
        if (s.length() >= width) return s.substring(0, width);
        return s + " ".repeat(width - s.length());
    }
}
