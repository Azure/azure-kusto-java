// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.quickstart.selftuning;

import com.azure.identity.AzureCliCredentialBuilder;
import com.microsoft.azure.kusto.ingest.v2.builders.QueuedIngestClientBuilder;
import com.microsoft.azure.kusto.ingest.v2.builders.StreamingIngestClientBuilder;
import com.microsoft.azure.kusto.ingest.v2.client.QueuedIngestClient;
import com.microsoft.azure.kusto.ingest.v2.client.StreamingIngestClient;
import com.microsoft.azure.kusto.ingest.v2.models.Format;
import com.microsoft.azure.kusto.ingest.v2.source.CompressionType;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.zip.GZIPOutputStream;

/**
 * Live A/B demo of the self-tuning ingest router.
 *
 * <p><b>Defaults</b> target the PPE cluster used by the SDK team:
 * <pre>
 *   ingest URI: https://ingest-sdkse2etestppe.westus2.kusto.windows.net
 *   database:   e2e
 *   table:      SelfTuningPocSink   (configurable via env)
 * </pre>
 *
 * <p><b>Auth:</b> Azure CLI ({@code az login}). Same as every other demo here.
 *
 * <p><b>Run:</b>
 * <pre>
 *   az login
 *   mvn -pl ingest-v2 install -DskipTests   # the quickstart module depends on the installed jar
 *   mvn -pl quickstart compile exec:java \
 *     -Dexec.mainClass=com.microsoft.azure.kusto.quickstart.selftuning.SelfTuningDemo
 * </pre>
 *
 * <p>Optional env vars:
 * <ul>
 *   <li>{@code SELFTUNE_DM_URL}     — override ingest URI</li>
 *   <li>{@code SELFTUNE_DB}         — override database (default {@code e2e})</li>
 *   <li>{@code SELFTUNE_TABLE}      — override table     (default {@code SelfTuningPocSink})</li>
 *   <li>{@code SELFTUNE_DRY_RUN=1}  — skip live calls; print decisions only (good for offline rehearsal)</li>
 *   <li>{@code SELFTUNE_QUIET=1}    — suppress per-decision logs in the table-friendly summary mode</li>
 * </ul>
 *
 * <p>The demo runs the same workload twice and prints a side-by-side
 * scoreboard: BASELINE (today's defaults) vs SMART (router + compression
 * advisor). Numbers and dollar-equivalents are real because the cluster is
 * real.
 */
public final class SelfTuningDemo {

    private static final String DEFAULT_DM = "https://ingest-sdkse2etestppe.westus2.kusto.windows.net";
    private static final String DEFAULT_DB = "e2e";
    private static final String DEFAULT_TABLE = "SelfTuningPocSink";

    public static void main(String[] args) throws Exception {
        String dmUrl  = envOr("SELFTUNE_DM_URL", DEFAULT_DM);
        String db     = envOr("SELFTUNE_DB",     DEFAULT_DB);
        String table  = envOr("SELFTUNE_TABLE",  DEFAULT_TABLE);
        boolean dryRun = "1".equals(System.getenv("SELFTUNE_DRY_RUN"));
        boolean quiet  = "1".equals(System.getenv("SELFTUNE_QUIET"));

        banner(dmUrl, db, table, dryRun);

        // Build the workload once so both phases see the exact same payloads.
        List<Workload> ws = buildWorkload(table);
        System.out.printf("%nBuilt %d ingestions across the workload mix.%n%n", ws.size());

        Scoreboard baseline = new Scoreboard("BASELINE");
        Scoreboard smart    = new Scoreboard("SMART");

        if (dryRun) {
            runPhase(null, null, db, ws, baseline, false, quiet);
            runPhase(null, null, db, ws, smart,    true,  quiet);
        } else {
            var credential = new AzureCliCredentialBuilder().build();

            StreamingIngestClient streaming = StreamingIngestClientBuilder.create(dmUrl)
                    .withAuthentication(credential)
                    .withClientDetails("SelfTuningDemo", "1.0.0", null)
                    .build();
            QueuedIngestClient queued = QueuedIngestClientBuilder.create(dmUrl)
                    .withAuthentication(credential)
                    .withClientDetails("SelfTuningDemo", "1.0.0", null)
                    .build();

            try {
                System.out.println("──────────────── PHASE 1/2: BASELINE (defaults) ────────────────");
                runPhase(streaming, queued, db, ws, baseline, false, quiet);
                System.out.println();
                System.out.println("──────────────── PHASE 2/2: SMART (router + advisor) ───────────");
                runPhase(streaming, queued, db, ws, smart, true, quiet);
            } finally {
                streaming.close();
                queued.close();
            }
        }

        Scoreboard.render(baseline, smart);
        printDemoNotes(dryRun);
    }

    private static void runPhase(StreamingIngestClient streaming, QueuedIngestClient queued,
                                 String db, List<Workload> ws, Scoreboard sb,
                                 boolean smartEnabled, boolean quiet) {
        java.util.function.Consumer<String> logger = quiet ? s -> {} : System.out::println;

        if (streaming == null || queued == null) {
            // Dry-run: simulate decisions only — useful for rehearsing the demo offline.
            DryRouter dr = new DryRouter(sb, logger, smartEnabled);
            for (Workload w : ws) dr.ingest(db, w.table, w.payload, w.format, w.compression);
            return;
        }

        SmartIngestRouter router = new SmartIngestRouter(streaming, queued, sb, logger, smartEnabled);
        for (Workload w : ws) {
            router.ingest(db, w.table, w.payload, w.format, w.compression);
        }
    }

    /**
     * Workload mix designed to exercise every decision branch.
     * We send to the same table so the router's per-table history kicks in
     * predictably for the demo.
     */
    private static List<Workload> buildWorkload(String table) {
        List<Workload> out = new ArrayList<>();
        Random rnd = new Random(42); // deterministic

        // 10x small CSV — both phases should pick streaming.
        for (int i = 0; i < 10; i++) {
            String csv = "Id,Name,City\n" + i + ",User" + i + ",City" + (i % 5) + "\n";
            out.add(new Workload(table, csv.getBytes(StandardCharsets.UTF_8), Format.csv, CompressionType.NONE));
        }

        // 5x large uncompressed CSV — baseline streams-then-falls-back; smart routes queued.
        for (int i = 0; i < 5; i++) {
            out.add(new Workload(table, makeBigCsv(6_500_000, rnd), Format.csv, CompressionType.NONE));
        }

        // 5x already-gzipped CSV — baseline is unaware; smart skips redundant compression.
        for (int i = 0; i < 5; i++) {
            byte[] raw = makeMediumCsv(1_000_000, rnd);
            out.add(new Workload(table, gzip(raw), Format.csv, CompressionType.GZIP));
        }

        // 5x parquet-magic payload — smart recognizes it as already columnar/compressed.
        for (int i = 0; i < 5; i++) {
            out.add(new Workload(table, makeParquetLike(2_000_000, rnd), Format.parquet, CompressionType.NONE));
        }

        // 5x highly compressible JSON — smart auto-gzips; baseline ships raw.
        for (int i = 0; i < 5; i++) {
            out.add(new Workload(table, makeRepetitiveJson(3_000_000), Format.json, CompressionType.NONE));
        }

        return out;
    }

    private static byte[] makeBigCsv(int approxBytes, Random rnd) {
        StringBuilder sb = new StringBuilder(approxBytes + 64);
        sb.append("Id,Value,Note\n");
        int i = 0;
        while (sb.length() < approxBytes) {
            sb.append(i++).append(",").append(rnd.nextLong()).append(",")
                    .append("payload-").append(rnd.nextInt()).append('\n');
        }
        return sb.toString().getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] makeMediumCsv(int approxBytes, Random rnd) {
        return makeBigCsv(approxBytes, rnd);
    }

    private static byte[] makeRepetitiveJson(int approxBytes) {
        // Highly compressible by design.
        StringBuilder sb = new StringBuilder(approxBytes + 64);
        String row = "{\"event\":\"login\",\"user\":\"alice\",\"region\":\"westus2\",\"status\":\"ok\"}\n";
        while (sb.length() < approxBytes) sb.append(row);
        return sb.toString().getBytes(StandardCharsets.UTF_8);
    }

    /** Synthetic Parquet-like blob — leading magic + random body + trailing magic. */
    private static byte[] makeParquetLike(int approxBytes, Random rnd) {
        byte[] body = new byte[approxBytes];
        rnd.nextBytes(body);
        body[0] = 'P'; body[1] = 'A'; body[2] = 'R'; body[3] = '1';
        body[body.length - 4] = 'P'; body[body.length - 3] = 'A';
        body[body.length - 2] = 'R'; body[body.length - 1] = '1';
        return body;
    }

    private static byte[] gzip(byte[] in) {
        try {
            ByteArrayOutputStream bos = new ByteArrayOutputStream(in.length / 2);
            try (GZIPOutputStream gz = new GZIPOutputStream(bos)) {
                gz.write(in);
            }
            return bos.toByteArray();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private static String envOr(String k, String def) {
        String v = System.getenv(k);
        return (v == null || v.isBlank()) ? def : v;
    }

    private static void banner(String dm, String db, String table, boolean dryRun) {
        System.out.println("╔══════════════════════════════════════════════════════════════════╗");
        System.out.println("║   ingest-v2 SELF-TUNING POC — live A/B against ADX              ║");
        System.out.println("╚══════════════════════════════════════════════════════════════════╝");
        System.out.printf ("  cluster   : %s%n", dm);
        System.out.printf ("  database  : %s%n", db);
        System.out.printf ("  table     : %s%n", table);
        System.out.printf ("  mode      : %s%n", dryRun ? "DRY-RUN (no live calls)" : "LIVE");
        System.out.println();
        System.out.println("  Phase 1 (BASELINE) = today's defaults:");
        System.out.println("      streaming up to the hard size limit, no compression sniffing.");
        System.out.println("  Phase 2 (SMART)    = router + compression advisor:");
        System.out.println("      payload-size-aware routing, per-table fallback memory,");
        System.out.println("      magic-byte compression detection, gzip auto-apply for text.");
    }

    private static void printDemoNotes(boolean dryRun) {
        System.out.println("Notes:");
        System.out.println("  • Identical workload was used in both phases.");
        System.out.println("  • SMART decisions are recorded with rationale (re-run without");
        System.out.println("    SELFTUNE_QUIET=1 to see them inline).");
        if (dryRun) {
            System.out.println("  • DRY-RUN: latency numbers are simulated; bytes-on-wire and");
            System.out.println("    routing/compression deltas are real because they only depend");
            System.out.println("    on the workload + advisor logic.");
        } else {
            System.out.println("  • Bytes-on-wire delta = direct customer egress savings.");
            System.out.println("  • Wasted-bytes delta  = doomed streaming attempts the router");
            System.out.println("    avoided up-front (vs paid-then-fall-back baseline).");
        }
        System.out.println("  • Next step: roll these heuristics into ManagedStreamingPolicy +");
        System.out.println("    a SelfTuningPolicy.AUTO opt-in flag on the v2 builders.");
        System.out.println();
    }

    /** Workload item — one logical ingestion request. */
    private static final class Workload {
        final String table;
        final byte[] payload;
        final Format format;
        final CompressionType compression;

        Workload(String table, byte[] payload, Format format, CompressionType compression) {
            this.table = table;
            this.payload = payload;
            this.format = format;
            this.compression = compression;
        }
    }

    /**
     * Offline dry-runner: reproduces the same routing + compression decisions
     * that {@link SmartIngestRouter} makes, but does not contact the cluster.
     * Used when {@code SELFTUNE_DRY_RUN=1}. Latency is simulated as 0 so the
     * demo still produces a coherent scoreboard for rehearsals.
     */
    private static final class DryRouter {
        private final Scoreboard sb;
        private final java.util.function.Consumer<String> logger;
        private final boolean smart;

        DryRouter(Scoreboard sb, java.util.function.Consumer<String> logger, boolean smart) {
            this.sb = sb; this.logger = logger; this.smart = smart;
        }

        void ingest(String db, String table, byte[] payload, Format format, CompressionType comp) {
            byte[] toSend = payload;
            long onWire = payload.length;
            String compLabel;

            if (smart) {
                CompressionAdvisor.Decision d = CompressionAdvisor.advise(
                        java.util.Arrays.copyOf(payload, Math.min(payload.length, CompressionAdvisor.SAMPLE_BYTES)),
                        payload.length, format, comp != CompressionType.NONE);
                switch (d.recommendation) {
                    case ALREADY_COMPRESSED_SKIP:
                        compLabel = "skip-redundant-gzip";
                        sb.recordCompressionSkip();
                        break;
                    case COMPRESS_GZIP:
                        byte[] gz = gzip(payload);
                        if (gz != null && gz.length < payload.length) {
                            toSend = gz; onWire = gz.length;
                            compLabel = "gzip-applied";
                            sb.recordCompressionApplied();
                        } else {
                            compLabel = "gzip-unhelpful";
                        }
                        break;
                    default:
                        compLabel = "keep-as-is";
                }
            } else {
                compLabel = "baseline";
            }

            // Routing
            boolean toStreaming;
            String reason;
            if (smart) {
                if (onWire > SmartIngestRouter.STREAMING_HARD_LIMIT) {
                    toStreaming = false;
                    reason = "exceeds streaming hard limit";
                } else if (onWire > SmartIngestRouter.STREAMING_SOFT_LIMIT) {
                    toStreaming = false;
                    reason = "exceeds streaming soft limit (4 MB)";
                } else {
                    toStreaming = true;
                    reason = "size in streaming sweet-spot";
                }
            } else {
                toStreaming = onWire <= SmartIngestRouter.STREAMING_HARD_LIMIT;
                reason = "baseline: size-cap only";
                // Baseline behaviour: large payloads still attempt streaming first
                // and fail. Reflect that wasted attempt.
                if (onWire > SmartIngestRouter.STREAMING_SOFT_LIMIT && onWire <= SmartIngestRouter.STREAMING_HARD_LIMIT) {
                    sb.recordStreamingFallback();
                    sb.recordWastedBytes(onWire);
                }
            }

            sb.recordRoutingChoice(toStreaming);
            logger.accept(String.format(
                    "  [%s] %s/%s  %s  route=%s  compression=%s  (%s)",
                    smart ? "SMART" : "BASE ",
                    db, table, Scoreboard.human(payload.length),
                    toStreaming ? "STREAMING" : "QUEUED", compLabel, reason));

            sb.recordSuccess(0L, payload.length, onWire);
        }
    }
}
