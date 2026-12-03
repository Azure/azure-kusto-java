// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.quickstart.selftuning;

import com.azure.identity.AzureCliCredentialBuilder;
import com.microsoft.azure.kusto.ingest.v2.builders.QueuedIngestClientBuilder;
import com.microsoft.azure.kusto.ingest.v2.client.QueuedIngestClient;
import com.microsoft.azure.kusto.ingest.v2.common.models.IngestRequestPropertiesBuilder;
import com.microsoft.azure.kusto.ingest.v2.models.Format;
import com.microsoft.azure.kusto.ingest.v2.models.IngestRequestProperties;
import com.microsoft.azure.kusto.ingest.v2.source.CompressionType;
import com.microsoft.azure.kusto.ingest.v2.source.FileSource;

import java.io.BufferedWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * Seeds a Kusto cluster with synthetic OTEL ingestion telemetry shaped exactly
 * the way {@code KustoMetricExporter} would emit it. Used to populate a Tier-1
 * "Ingestion Insights" dashboard for leadership demos before the SDK starts
 * producing real telemetry in production.
 *
 * <p>Generates 7 days of hourly metric rollups for 5 synthetic tenants, each
 * designed to surface a different antipattern (healthy baseline, no-compression
 * on JSON, single-blob batches, streaming-too-big with fallbacks, retry storms).
 *
 * <p>Env vars:
 * <ul>
 * <li>{@code SEED_DM_URL} — DM ingest URI (default: PPE)</li>
 * <li>{@code SEED_DB} — target database (default: {@code e2e})</li>
 * <li>{@code SEED_TABLE} — target table (default: {@code OTELMetrics})</li>
 * <li>{@code SEED_OUT} — output JSON file (default: temp file)</li>
 * <li>{@code SEED_DRY_RUN=1} — generate file only, skip ingestion</li>
 * </ul>
 */
public final class DashboardSeeder {

    private static final String DEFAULT_DM_URL =
            "https://ingest-sdkse2etestppe.westus2.kusto.windows.net";
    private static final String DEFAULT_DB = "e2e";
    private static final String DEFAULT_TABLE = "OTELMetrics";

    private static final DateTimeFormatter ISO = DateTimeFormatter.ISO_INSTANT;
    private static final long ONE_HOUR_SEC = 3600L;

    public static void main(String[] args) throws Exception {
        String dmUrl   = getenvOr("SEED_DM_URL", DEFAULT_DM_URL);
        String db      = getenvOr("SEED_DB", DEFAULT_DB);
        String table   = getenvOr("SEED_TABLE", DEFAULT_TABLE);
        boolean dryRun = "1".equals(System.getenv("SEED_DRY_RUN"));

        Path outFile;
        String envOut = System.getenv("SEED_OUT");
        outFile = (envOut == null || envOut.isEmpty())
                ? Files.createTempFile("otelmetrics-seed-", ".multijson")
                : Paths.get(envOut);

        System.out.printf(Locale.ROOT,
                "Seeding plan%n  DM      : %s%n  db.table: %s.%s%n  outFile : %s%n  dryRun  : %s%n%n",
                dmUrl, db, table, outFile, dryRun);

        long rows = writeSeedFile(outFile);
        long bytes = Files.size(outFile);
        System.out.printf(Locale.ROOT,
                "Wrote %,d rows (%,d bytes) to %s%n%n", rows, bytes, outFile);

        if (dryRun) {
            printNextSteps(db, table, outFile);
            return;
        }

        ingest(dmUrl, db, table, outFile);
        printDashboardQueries(db, table);
    }

    // ── Data generation ────────────────────────────────────────────────────

    private static long writeSeedFile(Path out) throws Exception {
        Random rnd = new Random(424242L);
        List<Tenant> tenants = buildTenants();

        long endSec   = Instant.now().getEpochSecond();
        long startSec = endSec - 7 * 24 * ONE_HOUR_SEC;
        long rowCount = 0;

        try (BufferedWriter w = Files.newBufferedWriter(out)) {
            for (long ts = startSec; ts < endSec; ts += ONE_HOUR_SEC) {
                Instant bucket = Instant.ofEpochSecond(ts);
                double diurnal = diurnalFactor(bucket);
                for (Tenant t : tenants) {
                    rowCount += emitTenantHour(w, t, bucket, diurnal, rnd);
                }
            }
        }
        return rowCount;
    }

    private static int emitTenantHour(
            BufferedWriter w, Tenant t, Instant ts, double diurnal, Random rnd) throws Exception {

        String iso = ISO.format(ts);
        int n = (int) Math.max(1, t.opsPerHour * diurnal * (0.85 + rnd.nextDouble() * 0.30));
        int errors    = poisson(t.errorsPerHour * diurnal, rnd);
        int retries   = poisson(t.retriesPerHour * diurnal, rnd);
        int fallbacks = poisson(t.fallbacksPerHour * diurnal, rnd);
        int polls     = (int) Math.max(0, n * t.pollsPerOp);
        long bytesSrc      = (long) (n * t.avgSourceBytes * (0.9 + rnd.nextDouble() * 0.2));
        long bytesComp     = (long) (bytesSrc * t.avgCompressionRatio);
        long bytesSent     = bytesComp + (long) (fallbacks * t.avgSourceBytes); // wasted retries
        long bytesWasted   = (long) (fallbacks * t.avgSourceBytes);
        double durP50  = t.durP50Ms * (0.85 + rnd.nextDouble() * 0.30);
        double durP99  = t.durP99Ms * (0.85 + rnd.nextDouble() * 0.30);

        int rows = 0;

        // Counters
        rows += writeCounter(w, iso, "kusto.ingest.count",                    "1",  n,         t);
        rows += writeCounter(w, iso, "kusto.ingest.errors",                   "1",  errors,    t);
        rows += writeCounter(w, iso, "kusto.ingest.retry.count",              "1",  retries,   t);
        rows += writeCounter(w, iso, "kusto.ingest.streaming_fallback.count", "1",  fallbacks, t);
        rows += writeCounter(w, iso, "kusto.ingest.poll.count",               "1",  polls,     t);
        rows += writeCounter(w, iso, "kusto.ingest.bytes.sent",               "By", bytesSent, t);
        rows += writeCounter(w, iso, "kusto.ingest.bytes.wasted",             "By", bytesWasted, t);

        // Histograms (sum + count + min + max)
        rows += writeHistogram(w, iso, "kusto.ingest.duration",
                "ms", durP50 * n, n, durP50 * 0.3, durP99, t);
        rows += writeHistogram(w, iso, "kusto.ingest.bytes.source",
                "By", bytesSrc, n, t.avgSourceBytes * 0.3, t.avgSourceBytes * 3, t);
        rows += writeHistogram(w, iso, "kusto.ingest.bytes.compressed",
                "By", bytesComp, n, t.avgSourceBytes * t.avgCompressionRatio * 0.3,
                t.avgSourceBytes * t.avgCompressionRatio * 3, t);
        rows += writeHistogram(w, iso, "kusto.ingest.batch.size",
                "1", t.avgBatchSize * n, n, 1, t.avgBatchSize * 3, t);

        // Advisor suggestions per hour (only when applicable)
        for (String sid : t.activeSuggestions) {
            int fires = poisson(t.suggestionFireRate * diurnal, rnd);
            if (fires > 0) {
                rows += writeSuggestion(w, iso, fires, sid, t);
            }
        }
        return rows;
    }

    private static int writeCounter(BufferedWriter w, String iso, String name,
                                    String unit, double value, Tenant t) throws Exception {
        w.write(buildRow(iso, name, "Sum", unit, name, value, t.baseAttrs(), t.host));
        w.newLine();
        return 1;
    }

    private static int writeHistogram(BufferedWriter w, String iso, String name, String unit,
                                      double sum, long count, double min, double max,
                                      Tenant t) throws Exception {
        String attrs = t.baseAttrs();
        w.write(buildRow(iso, name + "_sum",   "Histogram", unit, name + " (sum)",   sum,           attrs, t.host));
        w.newLine();
        w.write(buildRow(iso, name + "_count", "Histogram", unit, name + " (count)", (double) count, attrs, t.host));
        w.newLine();
        w.write(buildRow(iso, name + "_min",   "Histogram", unit, name + " (min)",   min,            attrs, t.host));
        w.newLine();
        w.write(buildRow(iso, name + "_max",   "Histogram", unit, name + " (max)",   max,            attrs, t.host));
        w.newLine();
        return 4;
    }

    private static int writeSuggestion(BufferedWriter w, String iso, int fires,
                                       String sid, Tenant t) throws Exception {
        String attrs = t.suggestionAttrs(sid);
        w.write(buildRow(iso, "kusto.ingest.suggestion.count", "Sum", "1",
                "Advisor suggestions emitted", (double) fires, attrs, t.host));
        w.newLine();
        return 1;
    }

    private static String buildRow(String ts, String name, String type, String unit, String desc,
                                   double value, String metricAttrs, String host) {
        StringBuilder sb = new StringBuilder(384);
        sb.append("{\"Timestamp\":\"").append(ts).append("\",")
          .append("\"MetricName\":\"").append(name).append("\",")
          .append("\"MetricType\":\"").append(type).append("\",")
          .append("\"MetricUnit\":\"").append(unit).append("\",")
          .append("\"MetricDescription\":\"").append(esc(desc)).append("\",")
          .append("\"MetricValue\":").append(formatDouble(value)).append(",")
          .append("\"Host\":\"").append(host).append("\",")
          .append("\"ResourceAttributes\":{\"service.name\":\"kusto-ingest-v2\",\"sdk.version\":\"0.0.1-beta\"},")
          .append("\"MetricAttributes\":").append(metricAttrs)
          .append("}");
        return sb.toString();
    }

    private static String formatDouble(double v) {
        if (v == Math.floor(v) && !Double.isInfinite(v)) {
            return String.format(Locale.ROOT, "%.1f", v);
        }
        return String.format(Locale.ROOT, "%.4f", v);
    }

    private static String esc(String s) {
        return s.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    private static int poisson(double lambda, Random rnd) {
        if (lambda <= 0) return 0;
        // Simple Knuth Poisson sampler — fine up to lambda ~ 30
        if (lambda > 30) {
            // approximate by Gaussian for large lambda
            return (int) Math.max(0, Math.round(lambda + rnd.nextGaussian() * Math.sqrt(lambda)));
        }
        double L = Math.exp(-lambda);
        int k = 0;
        double p = 1.0;
        do {
            k++;
            p *= rnd.nextDouble();
        } while (p > L);
        return k - 1;
    }

    private static double diurnalFactor(Instant ts) {
        int hour = (int) ((ts.getEpochSecond() / 3600) % 24);
        // Weekday-ish: busy 9-18, quiet 0-6
        double base = 0.55 + 0.45 * Math.sin((hour - 6) * Math.PI / 12.0);
        return Math.max(0.25, base);
    }

    // ── Tenants ────────────────────────────────────────────────────────────

    private static List<Tenant> buildTenants() {
        List<Tenant> list = new ArrayList<>();

        // 1. Healthy baseline — the gold standard
        list.add(new Tenant("salesdb", "SalesEvents", "csv", "gzip", "queued",
                /*opsPerHour*/  50,
                /*errors*/      0.1,
                /*retries*/     0.5,
                /*fallbacks*/   0.0,
                /*pollsPerOp*/  3,
                /*srcBytes*/    4_000_000,
                /*compRatio*/   0.15,
                /*durP50ms*/    800,
                /*durP99ms*/    2500,
                /*batchSize*/   150,
                /*suggestions*/ List.of(),
                /*sFireRate*/   0.0,
                /*host*/        "vm-sales-eastus-01.contoso.com"));

        // 2. No-compression on big JSON — Antipattern S3/S4
        list.add(new Tenant("logsdb", "AppLogs", "json", "none", "queued",
                30,
                2.0,
                4.0,
                0.0,
                4,
                12_000_000,
                1.00,
                1200,
                4500,
                40,
                List.of("S3", "S4"),
                1.0,
                "vm-logs-westus-03.contoso.com"));

        // 3. Single-blob batches with poll storm — Antipattern S5/S7
        list.add(new Tenant("metricsdb", "HostMetrics", "csv", "gzip", "queued",
                500,
                0.5,
                1.0,
                0.0,
                12,
                50_000,
                0.20,
                350,
                900,
                1,
                List.of("S5", "S7"),
                2.0,
                "vm-metrics-northeu-09.contoso.com"));

        // 4. Streaming with payloads near the 10 MB cap — Antipattern S1/S2/S8
        list.add(new Tenant("iotdb", "SensorData", "csv", "gzip", "streaming",
                200,
                3.0,
                6.0,
                40.0,
                1,
                6_500_000,
                0.18,
                450,
                1800,
                1,
                List.of("S1", "S2", "S8"),
                1.5,
                "vm-iot-westeu-12.contoso.com"));

        // 5. Retry storm with excessive polling — Antipattern S6/S7
        list.add(new Tenant("auditdb", "SecurityAudit", "json", "gzip", "queued",
                100,
                8.0,
                25.0,
                0.0,
                15,
                900_000,
                0.22,
                2200,
                7500,
                50,
                List.of("S6", "S7"),
                1.0,
                "vm-audit-eastus-05.contoso.com"));

        return list;
    }

    /** A synthetic tenant with one or more deliberately-bad behaviours. */
    private static final class Tenant {
        final String database;
        final String tableName;
        final String format;
        final String compression;
        final String kind;
        final double opsPerHour;
        final double errorsPerHour;
        final double retriesPerHour;
        final double fallbacksPerHour;
        final double pollsPerOp;
        final double avgSourceBytes;
        final double avgCompressionRatio;
        final double durP50Ms;
        final double durP99Ms;
        final double avgBatchSize;
        final List<String> activeSuggestions;
        final double suggestionFireRate;
        final String host;

        Tenant(String database, String tableName, String format, String compression, String kind,
               double opsPerHour, double errorsPerHour, double retriesPerHour, double fallbacksPerHour,
               double pollsPerOp, double avgSourceBytes, double avgCompressionRatio,
               double durP50Ms, double durP99Ms, double avgBatchSize,
               List<String> activeSuggestions, double suggestionFireRate, String host) {
            this.database = database;
            this.tableName = tableName;
            this.format = format;
            this.compression = compression;
            this.kind = kind;
            this.opsPerHour = opsPerHour;
            this.errorsPerHour = errorsPerHour;
            this.retriesPerHour = retriesPerHour;
            this.fallbacksPerHour = fallbacksPerHour;
            this.pollsPerOp = pollsPerOp;
            this.avgSourceBytes = avgSourceBytes;
            this.avgCompressionRatio = avgCompressionRatio;
            this.durP50Ms = durP50Ms;
            this.durP99Ms = durP99Ms;
            this.avgBatchSize = avgBatchSize;
            this.activeSuggestions = activeSuggestions;
            this.suggestionFireRate = suggestionFireRate;
            this.host = host;
        }

        String baseAttrs() {
            return "{"
                    + "\"kusto.cluster.url\":\"https://demo.westus2.kusto.windows.net\","
                    + "\"kusto.database\":\"" + database + "\","
                    + "\"kusto.table\":\"" + tableName + "\","
                    + "\"kusto.ingest.kind\":\"" + kind + "\","
                    + "\"kusto.source.format\":\"" + format + "\","
                    + "\"kusto.source.compression\":\"" + compression + "\","
                    + "\"kusto.ingest.outcome\":\"success\""
                    + "}";
        }

        String suggestionAttrs(String suggestionId) {
            return "{"
                    + "\"kusto.cluster.url\":\"https://demo.westus2.kusto.windows.net\","
                    + "\"kusto.database\":\"" + database + "\","
                    + "\"kusto.table\":\"" + tableName + "\","
                    + "\"kusto.advisor.suggestion_id\":\"" + suggestionId + "\","
                    + "\"kusto.advisor.suggestion_message\":\"" + suggestionMessage(suggestionId) + "\""
                    + "}";
        }

        private static String suggestionMessage(String sid) {
            switch (sid) {
                case "S1": return "High streaming->queued fallback rate; switch route or split files.";
                case "S2": return "Streaming payloads near the 10 MB cap; consider queued ingestion.";
                case "S3": return "Compressible payloads sent without compression; enable gzip.";
                case "S4": return "Poor compression ratio; payload may already be compressed.";
                case "S5": return "Many single-blob batches; aggregate before ingestion.";
                case "S6": return "High retry rate; investigate transient errors.";
                case "S7": return "Excessive status polling; tune polling backoff.";
                case "S8": return "Large share of bytes wasted on failed attempts.";
                default:   return "Advisor suggestion " + sid;
            }
        }
    }

    // ── Ingestion ──────────────────────────────────────────────────────────

    private static void ingest(String dmUrl, String db, String table, Path out) throws Exception {
        System.out.println("Authenticating via Azure CLI (run `az login` first)...");

        try (QueuedIngestClient client = QueuedIngestClientBuilder.create(dmUrl)
                .withAuthentication(new AzureCliCredentialBuilder().build())
                .withClientDetails("DashboardSeeder", "1.0.0", null)
                .build()) {

            IngestRequestProperties props = IngestRequestPropertiesBuilder.create().build();
            FileSource src = new FileSource(
                    out, Format.multijson, UUID.randomUUID(), CompressionType.NONE);

            System.out.printf("Submitting %s to %s.%s ...%n", out.getFileName(), db, table);
            CompletableFuture<?> fut = client.ingestAsyncJava(db, table, src, props);
            Object resp = fut.get();
            System.out.println("Submitted. Response: " + resp);
            System.out.println();
            System.out.println("Note: queued ingestion is asynchronous. Allow up to a few");
            System.out.println("minutes for the rows to appear in the table.");
        }
    }

    // ── Help text ──────────────────────────────────────────────────────────

    private static void printNextSteps(String db, String table, Path out) {
        System.out.println("Dry-run complete. To ingest the file manually with kusto.cli:");
        System.out.printf("  .ingest into table %s ('%s') with (format='multijson')%n%n",
                table, out);
        printDashboardQueries(db, table);
    }

    private static void printDashboardQueries(String db, String table) {
        System.out.println("─── Dashboard quickstart queries ".repeat(1));
        System.out.printf("Run these on database '%s', table '%s':%n%n", db, table);
        System.out.println("// 1) Egress cost by tenant (last 7d)");
        System.out.println(table + " | where MetricName == \"kusto.ingest.bytes.sent\"");
        System.out.println("| extend db=tostring(MetricAttributes[\"kusto.database\"]),");
        System.out.println("         tbl=tostring(MetricAttributes[\"kusto.table\"])");
        System.out.println("| summarize bytes_on_wire = sum(MetricValue) by db, tbl");
        System.out.println("| order by bytes_on_wire desc");
        System.out.println();
        System.out.println("// 2) Wasted bytes ratio — money set on fire");
        System.out.println("let sent  = " + table + " | where MetricName == \"kusto.ingest.bytes.sent\"");
        System.out.println("           | summarize s=sum(MetricValue) by tbl=tostring(MetricAttributes[\"kusto.table\"]);");
        System.out.println("let waste = " + table + " | where MetricName == \"kusto.ingest.bytes.wasted\"");
        System.out.println("           | summarize w=sum(MetricValue) by tbl=tostring(MetricAttributes[\"kusto.table\"]);");
        System.out.println("sent | join kind=leftouter waste on tbl | extend waste_pct = 100.0 * w / s");
        System.out.println("     | project tbl, bytes_sent=s, bytes_wasted=w, waste_pct | order by waste_pct desc");
        System.out.println();
        System.out.println("// 3) Top advisor suggestions firing in your fleet");
        System.out.println(table + " | where MetricName == \"kusto.ingest.suggestion.count\"");
        System.out.println("| extend sid=tostring(MetricAttributes[\"kusto.advisor.suggestion_id\"])");
        System.out.println("| summarize fires = sum(MetricValue) by sid | order by fires desc");
        System.out.println();
        System.out.println("// 4) p99 ingestion latency over time");
        System.out.println(table + " | where MetricName == \"kusto.ingest.duration_max\"");
        System.out.println("| summarize p99 = max(MetricValue) by bin(Timestamp, 1h),");
        System.out.println("         tbl=tostring(MetricAttributes[\"kusto.table\"])");
        System.out.println("| render timechart");
        System.out.println();
        System.out.println("See quickstart/.../selftuning/dashboard.kql for the full pack.");
    }

    private static String getenvOr(String key, String defaultValue) {
        String v = System.getenv(key);
        return (v == null || v.isEmpty()) ? defaultValue : v;
    }

    private DashboardSeeder() {}
}
