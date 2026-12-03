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
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * Seeds an OTELTraces table with synthetic ingestion spans shaped exactly the
 * way {@code KustoSpanExporter} emits them. Used to populate the trace-side
 * tiles of the sdk-telemetry dashboard.
 *
 * <p>Each ingestion operation produces:
 * <ul>
 *   <li>One parent {@code kusto.ingest} CLIENT span carrying db/table/format
 *       attributes and the final outcome.</li>
 *   <li>One child {@code kusto.ingest.upload} CLIENT span for the blob upload
 *       step, with duration + size attributes.</li>
 * </ul>
 *
 * <p>Env vars:
 * <ul>
 * <li>{@code SEED_DM_URL} — DM ingest URI (default: PPE)</li>
 * <li>{@code SEED_DB} — target database (default: {@code sdk_telemetry})</li>
 * <li>{@code SEED_TABLE} — target table (default: {@code OTELTraces})</li>
 * <li>{@code SEED_OUT} — output JSON file (default: temp file)</li>
 * <li>{@code SEED_OPS} — number of operations to generate (default: 600)</li>
 * <li>{@code SEED_DRY_RUN=1} — generate file only, skip ingestion</li>
 * </ul>
 */
public final class TraceSeeder {

    private static final String DEFAULT_DM_URL =
            "https://ingest-sdkse2etestppe.westus2.kusto.windows.net";
    private static final String DEFAULT_DB = "sdk_telemetry";
    private static final String DEFAULT_TABLE = "OTELTraces";

    private static final DateTimeFormatter ISO = DateTimeFormatter.ISO_INSTANT;

    public static void main(String[] args) throws Exception {
        String dmUrl   = getenvOr("SEED_DM_URL", DEFAULT_DM_URL);
        String db      = getenvOr("SEED_DB", DEFAULT_DB);
        String table   = getenvOr("SEED_TABLE", DEFAULT_TABLE);
        boolean dryRun = "1".equals(System.getenv("SEED_DRY_RUN"));
        int totalOps   = Integer.parseInt(getenvOr("SEED_OPS", "600"));

        Path outFile;
        String envOut = System.getenv("SEED_OUT");
        outFile = (envOut == null || envOut.isEmpty())
                ? Files.createTempFile("oteltraces-seed-", ".multijson")
                : Paths.get(envOut);

        System.out.printf(Locale.ROOT,
                "Seeding plan%n  DM      : %s%n  db.table: %s.%s%n  outFile : %s%n  ops     : %d%n  dryRun  : %s%n%n",
                dmUrl, db, table, outFile, totalOps, dryRun);

        long rows = writeSeedFile(outFile, totalOps);
        long bytes = Files.size(outFile);
        System.out.printf(Locale.ROOT,
                "Wrote %,d span rows (%,d bytes) to %s%n%n", rows, bytes, outFile);

        if (dryRun) return;

        ingest(dmUrl, db, table, outFile);
    }

    // ── Data generation ────────────────────────────────────────────────────

    private static long writeSeedFile(Path out, int totalOps) throws Exception {
        Random rnd = new Random(987654L);
        List<TenantProfile> tenants = buildTenants();

        long endSec   = Instant.now().getEpochSecond();
        long startSec = endSec - 24 * 3600L;     // last 24h
        long rowCount = 0;

        try (BufferedWriter w = Files.newBufferedWriter(out)) {
            for (int i = 0; i < totalOps; i++) {
                TenantProfile t = tenants.get(rnd.nextInt(tenants.size()));
                long opStartSec = startSec + (long) (rnd.nextDouble() * (endSec - startSec));
                rowCount += emitOperation(w, t, opStartSec, rnd);
            }
        }
        return rowCount;
    }

    private static int emitOperation(
            BufferedWriter w, TenantProfile t, long startSec, Random rnd) throws Exception {

        String traceId  = hex(rnd, 32);
        String ingestId = hex(rnd, 16);
        String uploadId = hex(rnd, 16);

        // Realistic latency model: upload is 30-70% of total
        double totalMs    = sampleLogNormal(t.durP50Ms, t.durSpread, rnd);
        double uploadMs   = totalMs * (0.30 + rnd.nextDouble() * 0.40);
        double queueWaitMs = 50 + rnd.nextDouble() * 200;

        long startNs        = startSec * 1_000_000_000L
                + (long) (rnd.nextDouble() * 1_000_000_000L);
        long uploadStartNs  = startNs + (long) (queueWaitMs * 1_000_000L);
        long uploadEndNs    = uploadStartNs + (long) (uploadMs * 1_000_000L);
        long endNs          = startNs + (long) (totalMs * 1_000_000L);

        // Outcome: error rate per tenant
        boolean failed = rnd.nextDouble() < t.errorRate;
        String status = failed ? "ERROR" : "OK";

        long sourceBytes     = (long) (t.avgSourceBytes * (0.5 + rnd.nextDouble()));
        long compressedBytes = (long) (sourceBytes * t.compressionRatio);

        // Parent ingest span
        StringBuilder ingestAttrs = new StringBuilder();
        ingestAttrs.append('{')
            .append("\"kusto.cluster.url\":\"https://demo.westus2.kusto.windows.net\",")
            .append("\"kusto.database\":\"").append(t.database).append("\",")
            .append("\"kusto.table\":\"").append(t.tableName).append("\",")
            .append("\"kusto.ingest.kind\":\"").append(t.kind).append("\",")
            .append("\"kusto.source.type\":\"stream\",")
            .append("\"kusto.source.format\":\"").append(t.format).append("\",")
            .append("\"kusto.source.compression\":\"").append(t.compression).append("\",")
            .append("\"kusto.ingest.operation_id\":\"").append(UUID.randomUUID()).append("\",")
            .append("\"kusto.ingest.outcome\":\"").append(failed ? "failure" : "success").append("\"");
        if (failed) {
            ingestAttrs.append(",\"kusto.error.type\":\"").append(t.commonError).append("\"")
                       .append(",\"kusto.error.permanent\":").append(t.errorPermanent);
        }
        ingestAttrs.append('}');

        // Optional advisor event on ~25% of operations
        String events = "[]";
        if (rnd.nextDouble() < 0.25 && !t.suggestionIds.isEmpty()) {
            String sid = t.suggestionIds.get(rnd.nextInt(t.suggestionIds.size()));
            long evtNs = startNs + (long) (totalMs * 0.7 * 1_000_000L);
            events = buildAdvisorEvent(sid, suggestionMessage(sid), evtNs);
        }

        w.write(buildSpan(traceId, ingestId, "", "kusto.ingest", status,
                startNs, endNs, ingestAttrs.toString(), events, t.host));
        w.newLine();

        // Child upload span
        String uploadAttrs = "{"
                + "\"kusto.source.size_bytes\":" + sourceBytes + ","
                + "\"kusto.upload.compressed_bytes\":" + compressedBytes + ","
                + "\"kusto.upload.container_index\":" + rnd.nextInt(4) + ","
                + "\"kusto.upload.attempt\":1"
                + "}";
        w.write(buildSpan(traceId, uploadId, ingestId, "kusto.ingest.upload", "OK",
                uploadStartNs, uploadEndNs, uploadAttrs, "[]", t.host));
        w.newLine();

        return 2;
    }

    private static String buildSpan(String traceId, String spanId, String parentId,
                                    String name, String status,
                                    long startNs, long endNs,
                                    String traceAttrs, String events, String host) {
        StringBuilder sb = new StringBuilder(512);
        sb.append('{')
          .append("\"TraceID\":\"").append(traceId).append("\",")
          .append("\"SpanID\":\"").append(spanId).append("\",")
          .append("\"ParentID\":\"").append(parentId).append("\",")
          .append("\"SpanName\":\"").append(name).append("\",")
          .append("\"SpanStatus\":\"").append(status).append("\",")
          .append("\"SpanKind\":\"SPAN_KIND_CLIENT\",")
          .append("\"StartTime\":\"").append(epochNanosToIso(startNs)).append("\",")
          .append("\"EndTime\":\"").append(epochNanosToIso(endNs)).append("\",")
          .append("\"ResourceAttributes\":{")
          .append("\"service.name\":\"kusto-ingest-v2\",")
          .append("\"sdk.version\":\"0.0.1-beta\",")
          .append("\"host.name\":\"").append(host).append("\"},")
          .append("\"TraceAttributes\":").append(traceAttrs).append(',')
          .append("\"Events\":").append(events).append(',')
          .append("\"Links\":[]")
          .append('}');
        return sb.toString();
    }

    private static String buildAdvisorEvent(String sid, String message, long epochNanos) {
        return "[{\"Name\":\"kusto.advisor.suggestion\","
                + "\"Timestamp\":\"" + epochNanosToIso(epochNanos) + "\","
                + "\"Attributes\":{"
                + "\"kusto.advisor.suggestion_id\":\"" + sid + "\","
                + "\"kusto.advisor.suggestion_message\":\"" + message + "\""
                + "}}]";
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

    private static double sampleLogNormal(double median, double spread, Random rnd) {
        double z = rnd.nextGaussian();
        return Math.max(1, median * Math.exp(spread * z));
    }

    private static String epochNanosToIso(long nanos) {
        Instant i = Instant.ofEpochSecond(nanos / 1_000_000_000L,
                                           nanos % 1_000_000_000L);
        return ISO.format(i);
    }

    private static String hex(Random rnd, int chars) {
        StringBuilder sb = new StringBuilder(chars);
        for (int i = 0; i < chars; i++) {
            sb.append(Integer.toHexString(rnd.nextInt(16)));
        }
        return sb.toString();
    }

    // ── Tenants ────────────────────────────────────────────────────────────

    private static List<TenantProfile> buildTenants() {
        return List.of(
                new TenantProfile("salesdb",   "SalesEvents",   "csv",  "gzip", "queued",
                        800,  0.6, 0.002, "StorageTransient", false, 4_000_000, 0.15,
                        List.of(), "vm-sales-eastus-01.contoso.com"),
                new TenantProfile("logsdb",    "AppLogs",       "json", "none", "queued",
                        1200, 0.7, 0.073, "AuthenticationFailed", true, 12_000_000, 1.00,
                        List.of("S3", "S4"), "vm-logs-westus-03.contoso.com"),
                new TenantProfile("metricsdb", "HostMetrics",   "csv",  "gzip", "queued",
                        350,  0.5, 0.001, "ThrottlingException", false, 50_000, 0.20,
                        List.of("S5", "S7"), "vm-metrics-northeu-09.contoso.com"),
                new TenantProfile("iotdb",     "SensorData",    "csv",  "gzip", "streaming",
                        450,  0.6, 0.015, "PayloadTooLarge", true, 6_500_000, 0.18,
                        List.of("S1", "S2", "S8"), "vm-iot-westeu-12.contoso.com"),
                new TenantProfile("auditdb",   "SecurityAudit", "json", "gzip", "queued",
                        2200, 0.8, 0.088, "TransientServiceError", false, 900_000, 0.22,
                        List.of("S6", "S7"), "vm-audit-eastus-05.contoso.com")
        );
    }

    private static final class TenantProfile {
        final String database, tableName, format, compression, kind;
        final double durP50Ms, durSpread, errorRate;
        final String commonError;
        final boolean errorPermanent;
        final double avgSourceBytes, compressionRatio;
        final List<String> suggestionIds;
        final String host;

        TenantProfile(String database, String tableName, String format, String compression,
                      String kind, double durP50Ms, double durSpread, double errorRate,
                      String commonError, boolean errorPermanent,
                      double avgSourceBytes, double compressionRatio,
                      List<String> suggestionIds, String host) {
            this.database = database;
            this.tableName = tableName;
            this.format = format;
            this.compression = compression;
            this.kind = kind;
            this.durP50Ms = durP50Ms;
            this.durSpread = durSpread;
            this.errorRate = errorRate;
            this.commonError = commonError;
            this.errorPermanent = errorPermanent;
            this.avgSourceBytes = avgSourceBytes;
            this.compressionRatio = compressionRatio;
            this.suggestionIds = suggestionIds;
            this.host = host;
        }
    }

    // ── Ingestion ──────────────────────────────────────────────────────────

    private static void ingest(String dmUrl, String db, String table, Path out) throws Exception {
        System.out.println("Authenticating via Azure CLI (run `az login` first)...");

        try (QueuedIngestClient client = QueuedIngestClientBuilder.create(dmUrl)
                .withAuthentication(new AzureCliCredentialBuilder().build())
                .withClientDetails("TraceSeeder", "1.0.0", null)
                .build()) {

            IngestRequestProperties props = IngestRequestPropertiesBuilder.create().build();
            FileSource src = new FileSource(
                    out, Format.multijson, UUID.randomUUID(), CompressionType.NONE);

            System.out.printf("Submitting %s to %s.%s ...%n", out.getFileName(), db, table);
            CompletableFuture<?> fut = client.ingestAsyncJava(db, table, src, props);
            Object resp = fut.get();
            System.out.println("Submitted. Response: " + resp);
        }
    }

    private static String getenvOr(String key, String defaultValue) {
        String v = System.getenv(key);
        return (v == null || v.isEmpty()) ? defaultValue : v;
    }

    private TraceSeeder() {}
}
