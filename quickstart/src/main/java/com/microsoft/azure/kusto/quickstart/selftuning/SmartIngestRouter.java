// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.quickstart.selftuning;

import com.microsoft.azure.kusto.ingest.v2.IngestV2Kt;
import com.microsoft.azure.kusto.ingest.v2.client.QueuedIngestClient;
import com.microsoft.azure.kusto.ingest.v2.client.StreamingIngestClient;
import com.microsoft.azure.kusto.ingest.v2.common.models.ExtendedIngestResponse;
import com.microsoft.azure.kusto.ingest.v2.common.models.IngestKind;
import com.microsoft.azure.kusto.ingest.v2.models.Format;
import com.microsoft.azure.kusto.ingest.v2.source.CompressionType;
import com.microsoft.azure.kusto.ingest.v2.source.StreamSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Locale;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.GZIPOutputStream;

/**
 * Smart self-tuning router for ingest-v2.
 *
 * <p>Wraps a {@link StreamingIngestClient} and a {@link QueuedIngestClient}
 * and decides per-call which to use, based on:
 * <ul>
 *   <li><b>Hard size limit</b> — if the payload exceeds the streaming body
 *       size limit, route directly to queued. The default
 *       {@code ManagedStreamingIngestClient} does this <i>after</i> a wasted
 *       streaming attempt; we do it before.</li>
 *   <li><b>Per-table size history</b> — a sliding window of recent payload
 *       sizes per table. If p95 over the window is &gt; 4 MB, future ingestions
 *       skip streaming.</li>
 *   <li><b>Per-table fallback cooldown</b> — if streaming has fallen back
 *       repeatedly for a table, route directly to queued for a cooldown
 *       window (replicates the engine-side hint).</li>
 *   <li><b>Compression auto-select</b> — every payload is sniffed by
 *       {@link CompressionAdvisor}. Already-compressed data is sent as-is;
 *       highly-compressible text is gzipped before send.</li>
 * </ul>
 *
 * <p>All decisions are recorded in the supplied {@link Scoreboard} and printed
 * via {@code logger.accept(...)} so leadership can see the SDK explaining
 * itself in real time.
 *
 * <p>This POC class is intentionally Java + standalone so it reads as a
 * design sketch for what we'd integrate into the real
 * {@code ManagedStreamingIngestClient} / {@code ManagedStreamingPolicy}
 * surface. Nothing here mutates the SDK; the same plumbing exists in the
 * advisor + telemetry layer (see {@code IngestionAdvisor.kt}).
 */
public final class SmartIngestRouter {

    /** Cap (in bytes) above which we skip streaming. Mirrors the SDK's hard limit, with a safety margin. */
    public static final long STREAMING_HARD_LIMIT = IngestV2Kt.STREAMING_MAX_REQ_BODY_SIZE;
    /** Soft cap: if observed p95 size for a table exceeds this, prefer queued. */
    public static final long STREAMING_SOFT_LIMIT = 4L * 1024 * 1024; // 4 MB
    /** How many recent ops we remember per table. */
    public static final int WINDOW_SIZE = 32;
    /** After this many fallbacks in the window, force queued for a cooldown. */
    public static final int FALLBACK_TRIP_COUNT = 3;

    private final StreamingIngestClient streaming;
    private final QueuedIngestClient queued;
    private final Scoreboard scoreboard;
    private final java.util.function.Consumer<String> logger;
    private final boolean smartEnabled;

    private final ConcurrentHashMap<String, TableHistory> histories = new ConcurrentHashMap<>();

    public SmartIngestRouter(StreamingIngestClient streaming, QueuedIngestClient queued,
                             Scoreboard scoreboard, java.util.function.Consumer<String> logger,
                             boolean smartEnabled) {
        this.streaming = streaming;
        this.queued = queued;
        this.scoreboard = scoreboard;
        this.logger = logger == null ? s -> {} : logger;
        this.smartEnabled = smartEnabled;
    }

    /**
     * Ingest one payload synchronously. The router picks streaming vs queued,
     * potentially gzips, executes, and records both the decision and the
     * outcome on the scoreboard.
     */
    public void ingest(String database, String table, byte[] payload, Format format,
                       CompressionType userCompression) {
        String key = database + "." + table;
        TableHistory hist = histories.computeIfAbsent(key, k -> new TableHistory());

        // --- Decision phase ---
        Routing routing;
        Compression compression;
        long bytesOnWire;
        byte[] payloadToSend;
        CompressionType compressionToUse;

        if (smartEnabled) {
            // Compression first (so size on wire informs routing).
            byte[] sample = head(payload, CompressionAdvisor.SAMPLE_BYTES);
            CompressionAdvisor.Decision cDec = CompressionAdvisor.advise(
                    sample, payload.length, format, userCompression != CompressionType.NONE);
            switch (cDec.recommendation) {
                case ALREADY_COMPRESSED_SKIP:
                    payloadToSend = payload;
                    compressionToUse = userCompression == CompressionType.NONE
                            ? CompressionType.NONE : userCompression;
                    bytesOnWire = payload.length;
                    compression = new Compression("skip-redundant-gzip", cDec.reason, payload.length, payload.length);
                    scoreboard.recordCompressionSkip();
                    break;
                case COMPRESS_GZIP:
                    byte[] gzipped = gzip(payload);
                    if (gzipped != null && gzipped.length < payload.length) {
                        payloadToSend = gzipped;
                        compressionToUse = CompressionType.GZIP;
                        bytesOnWire = gzipped.length;
                        compression = new Compression("gzip-applied", cDec.reason, payload.length, gzipped.length);
                        scoreboard.recordCompressionApplied();
                    } else {
                        payloadToSend = payload;
                        compressionToUse = userCompression;
                        bytesOnWire = payload.length;
                        compression = new Compression("gzip-unhelpful", "estimate didn't pan out", payload.length, payload.length);
                    }
                    break;
                case KEEP_AS_IS:
                default:
                    payloadToSend = payload;
                    compressionToUse = userCompression;
                    bytesOnWire = payload.length;
                    compression = new Compression("keep-as-is", cDec.reason, payload.length, payload.length);
                    break;
            }
            routing = decideRoute(hist, bytesOnWire);
        } else {
            // Baseline: behave like a naive caller — never sniff, route purely
            // by hard limit (mirrors what the SDK does after the failed attempt).
            payloadToSend = payload;
            compressionToUse = userCompression;
            bytesOnWire = payload.length;
            compression = new Compression("baseline", "no compression decision", payload.length, payload.length);
            routing = new Routing(bytesOnWire <= STREAMING_HARD_LIMIT ? Path.STREAMING : Path.QUEUED,
                    "baseline: size-cap only");
        }

        // --- Log the decision so the demo is self-explanatory ---
        logger.accept(String.format(Locale.ROOT,
                "  [%s] %s/%s  %s  route=%s  compression=%s  (%s)",
                smartEnabled ? "SMART" : "BASE ",
                database, table,
                Scoreboard.human(payload.length),
                routing.path,
                compression.label,
                smartEnabled ? routing.reason : "fixed defaults"));

        scoreboard.recordRoutingChoice(routing.path == Path.STREAMING);

        // --- Execute ---
        long t0 = System.nanoTime();
        boolean fallback = false;
        boolean success = false;
        Exception failure = null;

        try {
            if (routing.path == Path.STREAMING) {
                StreamSource src = new StreamSource(
                        new ByteArrayInputStream(payloadToSend), format, compressionToUse);
                try {
                    ExtendedIngestResponse resp =
                            streaming.ingestAsyncJava(database, table, src, null).get();
                    success = true;
                    if (resp.getIngestionType() == IngestKind.QUEUED) {
                        // Shouldn't happen for the streaming client, but keep it explicit.
                        scoreboard.recordStreamingFallback();
                        hist.recordFallback();
                    }
                } catch (Exception ex) {
                    // Baseline behaviour: fall back to queued on streaming failure.
                    fallback = true;
                    scoreboard.recordStreamingFallback();
                    scoreboard.recordWastedBytes(payloadToSend.length);
                    hist.recordFallback();
                    logger.accept("    ↳ streaming failed: " + classify(ex)
                            + " — falling back to queued");
                    StreamSource src2 = new StreamSource(
                            new ByteArrayInputStream(payloadToSend), format, compressionToUse);
                    queued.ingestAsyncJava(database, table, src2, null).get();
                    success = true;
                }
            } else {
                StreamSource src = new StreamSource(
                        new ByteArrayInputStream(payloadToSend), format, compressionToUse);
                queued.ingestAsyncJava(database, table, src, null).get();
                success = true;
            }
        } catch (Exception ex) {
            failure = ex;
            logger.accept("    ↳ FAILED: " + classify(ex));
        }

        long latency = System.nanoTime() - t0;
        if (success) {
            scoreboard.recordSuccess(latency, payload.length, bytesOnWire);
        } else {
            scoreboard.recordFailure(latency, payload.length, bytesOnWire);
            scoreboard.recordWastedBytes(payloadToSend.length);
        }
        hist.recordSize(payload.length);
    }

    /** Decide route given the current observed state for the table. */
    private Routing decideRoute(TableHistory hist, long bytesOnWire) {
        if (bytesOnWire > STREAMING_HARD_LIMIT) {
            return new Routing(Path.QUEUED,
                    String.format("payload %s > streaming hard limit %s",
                            Scoreboard.human(bytesOnWire), Scoreboard.human(STREAMING_HARD_LIMIT)));
        }
        if (hist.recentFallbacks() >= FALLBACK_TRIP_COUNT) {
            return new Routing(Path.QUEUED,
                    String.format("table tripped: %d recent streaming fallbacks", hist.recentFallbacks()));
        }
        long p95 = hist.p95Size();
        if (p95 > STREAMING_SOFT_LIMIT) {
            return new Routing(Path.QUEUED,
                    String.format("table p95 size %s > soft limit %s — table is bulk-shaped",
                            Scoreboard.human(p95), Scoreboard.human(STREAMING_SOFT_LIMIT)));
        }
        if (bytesOnWire < 64 * 1024) {
            return new Routing(Path.STREAMING, "tiny payload — streaming is the right tool");
        }
        return new Routing(Path.STREAMING, "size in streaming sweet-spot");
    }

    private static byte[] gzip(byte[] in) {
        try {
            ByteArrayOutputStream bos = new ByteArrayOutputStream(in.length / 2);
            try (GZIPOutputStream gz = new GZIPOutputStream(bos)) {
                gz.write(in);
            }
            return bos.toByteArray();
        } catch (Exception e) {
            return null;
        }
    }

    private static byte[] head(byte[] in, int n) {
        if (in.length <= n) return in;
        byte[] out = new byte[n];
        System.arraycopy(in, 0, out, 0, n);
        return out;
    }

    private static String classify(Throwable t) {
        Throwable root = t;
        while (root.getCause() != null && root.getCause() != root) root = root.getCause();
        String msg = root.getMessage();
        return root.getClass().getSimpleName() + (msg == null ? "" : ": " + truncate(msg, 140));
    }

    private static String truncate(String s, int n) {
        return s.length() <= n ? s : s.substring(0, n) + "...";
    }

    enum Path { STREAMING, QUEUED }

    private static final class Routing {
        final Path path;
        final String reason;
        Routing(Path p, String r) { this.path = p; this.reason = r; }
    }

    private static final class Compression {
        final String label;
        final String reason;
        final long bytesIn;
        final long bytesOut;
        Compression(String l, String r, long in, long out) {
            this.label = l; this.reason = r; this.bytesIn = in; this.bytesOut = out;
        }
    }

    /** Per-table sliding window over recent ingestion sizes + fallback events. */
    private static final class TableHistory {
        private final Deque<Long> sizes = new ArrayDeque<>();
        private final AtomicInteger recentFallbacks = new AtomicInteger();

        synchronized void recordSize(long size) {
            sizes.addLast(size);
            while (sizes.size() > WINDOW_SIZE) sizes.pollFirst();
        }

        void recordFallback() {
            recentFallbacks.incrementAndGet();
        }

        int recentFallbacks() {
            return recentFallbacks.get();
        }

        synchronized long p95Size() {
            if (sizes.isEmpty()) return 0;
            long[] arr = sizes.stream().mapToLong(Long::longValue).toArray();
            java.util.Arrays.sort(arr);
            int idx = (int) Math.ceil(0.95 * arr.length) - 1;
            if (idx < 0) idx = 0;
            return arr[idx];
        }
    }
}
