// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.quickstart.selftuning;

import java.util.Locale;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Lightweight, thread-safe scoreboard that aggregates per-phase ingestion
 * outcomes. Designed for the side-by-side A/B print at the end of the demo.
 *
 * <p>One Scoreboard per phase (BASELINE vs SMART). The demo passes both into
 * {@link #render(Scoreboard, Scoreboard)} to produce the final summary.
 */
public final class Scoreboard {

    public final String label;

    final AtomicInteger requests = new AtomicInteger();
    final AtomicInteger successes = new AtomicInteger();
    final AtomicInteger failures = new AtomicInteger();
    final AtomicInteger streamingFallbacks = new AtomicInteger();
    final AtomicInteger streamingChosen = new AtomicInteger();
    final AtomicInteger queuedChosen = new AtomicInteger();
    final AtomicInteger compressionSkipped = new AtomicInteger();
    final AtomicInteger compressionApplied = new AtomicInteger();
    final AtomicLong totalLatencyNanos = new AtomicLong();
    final AtomicLong bytesRaw = new AtomicLong();
    final AtomicLong bytesOnWire = new AtomicLong();
    final AtomicLong bytesWasted = new AtomicLong();

    // Latency samples for percentile calculation (capped to avoid memory growth in long demos).
    private static final int MAX_SAMPLES = 10_000;
    private final long[] latencySamples = new long[MAX_SAMPLES];
    private final AtomicInteger sampleCount = new AtomicInteger();

    public Scoreboard(String label) {
        this.label = label;
    }

    public void recordSuccess(long latencyNanos, long bytesRaw, long bytesOnWire) {
        requests.incrementAndGet();
        successes.incrementAndGet();
        accumulate(latencyNanos, bytesRaw, bytesOnWire);
    }

    public void recordFailure(long latencyNanos, long bytesRaw, long bytesOnWire) {
        requests.incrementAndGet();
        failures.incrementAndGet();
        accumulate(latencyNanos, bytesRaw, bytesOnWire);
    }

    public void recordWastedBytes(long bytes) {
        if (bytes > 0) bytesWasted.addAndGet(bytes);
    }

    public void recordStreamingFallback() {
        streamingFallbacks.incrementAndGet();
    }

    public void recordRoutingChoice(boolean streaming) {
        if (streaming) streamingChosen.incrementAndGet();
        else queuedChosen.incrementAndGet();
    }

    public void recordCompressionSkip() {
        compressionSkipped.incrementAndGet();
    }

    public void recordCompressionApplied() {
        compressionApplied.incrementAndGet();
    }

    private void accumulate(long latencyNanos, long bytesRaw, long bytesOnWire) {
        totalLatencyNanos.addAndGet(latencyNanos);
        this.bytesRaw.addAndGet(bytesRaw);
        this.bytesOnWire.addAndGet(bytesOnWire);
        int idx = sampleCount.getAndIncrement();
        if (idx < MAX_SAMPLES) {
            latencySamples[idx] = latencyNanos;
        }
    }

    private long percentile(double p) {
        int n = Math.min(sampleCount.get(), MAX_SAMPLES);
        if (n == 0) return 0;
        long[] copy = new long[n];
        System.arraycopy(latencySamples, 0, copy, 0, n);
        java.util.Arrays.sort(copy);
        int idx = (int) Math.ceil(p * n) - 1;
        if (idx < 0) idx = 0;
        if (idx >= n) idx = n - 1;
        return copy[idx];
    }

    private double avgLatencyMs() {
        int n = requests.get();
        if (n == 0) return 0.0;
        return totalLatencyNanos.get() / 1_000_000.0 / n;
    }

    /** Print a single-phase summary block. Returned as String for the report. */
    public String summary() {
        StringBuilder sb = new StringBuilder();
        sb.append(String.format("  %-30s %d%n", "requests", requests.get()));
        sb.append(String.format("  %-30s %d (%.0f%%)%n", "successes", successes.get(),
                pct(successes.get(), requests.get())));
        sb.append(String.format("  %-30s %d%n", "failures", failures.get()));
        sb.append(String.format("  %-30s streaming=%d, queued=%d%n", "routing",
                streamingChosen.get(), queuedChosen.get()));
        sb.append(String.format("  %-30s %d%n", "streaming->queued fallbacks", streamingFallbacks.get()));
        sb.append(String.format("  %-30s applied=%d, skipped=%d%n", "compression decisions",
                compressionApplied.get(), compressionSkipped.get()));
        sb.append(String.format("  %-30s raw=%s, on-wire=%s%n", "bytes",
                human(bytesRaw.get()), human(bytesOnWire.get())));
        sb.append(String.format("  %-30s %s%n", "wasted bytes", human(bytesWasted.get())));
        sb.append(String.format("  %-30s avg=%.0f ms, p50=%.0f ms, p95=%.0f ms%n", "latency",
                avgLatencyMs(),
                percentile(0.50) / 1_000_000.0,
                percentile(0.95) / 1_000_000.0));
        return sb.toString();
    }

    /** Render the side-by-side A/B comparison to stdout. */
    public static void render(Scoreboard baseline, Scoreboard smart) {
        System.out.println();
        System.out.println("╔════════════════════════════════════════════════════════════════════╗");
        System.out.println("║                    SELF-TUNING A/B SCOREBOARD                      ║");
        System.out.println("╚════════════════════════════════════════════════════════════════════╝");
        printRow("metric", baseline.label, smart.label, "delta");
        printSep();
        compare("requests",                baseline.requests.get(),           smart.requests.get(),           false);
        compare("successes",               baseline.successes.get(),          smart.successes.get(),          true);
        compare("failures",                baseline.failures.get(),           smart.failures.get(),           false /*lower=better but printRow uses raw delta*/);
        compare("streaming chosen",        baseline.streamingChosen.get(),    smart.streamingChosen.get(),    false);
        compare("queued chosen",           baseline.queuedChosen.get(),       smart.queuedChosen.get(),       false);
        compare("streaming->queued fallbacks", baseline.streamingFallbacks.get(), smart.streamingFallbacks.get(), false);
        compare("compression skipped",     baseline.compressionSkipped.get(), smart.compressionSkipped.get(), true);
        compare("compression applied",     baseline.compressionApplied.get(), smart.compressionApplied.get(), true);
        printSep();
        compareBytes("raw bytes",          baseline.bytesRaw.get(),           smart.bytesRaw.get());
        compareBytes("on-wire bytes",      baseline.bytesOnWire.get(),        smart.bytesOnWire.get());
        compareBytes("wasted bytes",       baseline.bytesWasted.get(),        smart.bytesWasted.get());
        printSep();
        compareMs("avg latency",           baseline.avgLatencyMs(),           smart.avgLatencyMs());
        compareMs("p50 latency",           baseline.percentile(0.50) / 1_000_000.0, smart.percentile(0.50) / 1_000_000.0);
        compareMs("p95 latency",           baseline.percentile(0.95) / 1_000_000.0, smart.percentile(0.95) / 1_000_000.0);
        System.out.println();
        printHeadline(baseline, smart);
        System.out.println();
    }

    private static void printHeadline(Scoreboard b, Scoreboard s) {
        long wireSaved = b.bytesOnWire.get() - s.bytesOnWire.get();
        long wasteSaved = b.bytesWasted.get() - s.bytesWasted.get();
        int fallbackReduction = b.streamingFallbacks.get() - s.streamingFallbacks.get();
        double latReduction = b.avgLatencyMs() - s.avgLatencyMs();

        System.out.println("┌─ HEADLINE ────────────────────────────────────────────────────────┐");
        System.out.printf ("│  %-65s│%n", String.format("%s less data on the wire", human(wireSaved)));
        System.out.printf ("│  %-65s│%n", String.format("%s less wasted on doomed streaming attempts", human(wasteSaved)));
        System.out.printf ("│  %-65s│%n", String.format("%d fewer streaming->queued fallbacks", fallbackReduction));
        System.out.printf ("│  %-65s│%n", String.format("%.0f ms lower average ingestion latency", latReduction));
        System.out.println("└──────────────────────────────────────────────────────────────────┘");
    }

    private static void compare(String name, long b, long s, boolean higherIsBetter) {
        long delta = s - b;
        String deltaStr = (delta >= 0 ? "+" : "") + delta;
        printRow(name, Long.toString(b), Long.toString(s), deltaStr);
    }

    private static void compareBytes(String name, long b, long s) {
        long delta = s - b;
        String deltaStr = (delta >= 0 ? "+" : "") + human(delta);
        printRow(name, human(b), human(s), deltaStr);
    }

    private static void compareMs(String name, double b, double s) {
        double delta = s - b;
        String deltaStr = String.format(Locale.ROOT, "%+.0f ms", delta);
        printRow(name, String.format(Locale.ROOT, "%.0f ms", b),
                       String.format(Locale.ROOT, "%.0f ms", s), deltaStr);
    }

    private static void printRow(String a, String b, String c, String d) {
        System.out.printf("│ %-32s │ %-12s │ %-12s │ %-10s │%n", a, b, c, d);
    }

    private static void printSep() {
        System.out.println("├──────────────────────────────────┼──────────────┼──────────────┼────────────┤");
    }

    private static double pct(int num, int den) {
        return den == 0 ? 0.0 : (100.0 * num / den);
    }

    static String human(long bytes) {
        long abs = Math.abs(bytes);
        String sign = bytes < 0 ? "-" : "";
        if (abs < 1024) return sign + abs + " B";
        if (abs < 1024 * 1024) return String.format(Locale.ROOT, "%s%.1f KB", sign, abs / 1024.0);
        if (abs < 1024L * 1024 * 1024) return String.format(Locale.ROOT, "%s%.1f MB", sign, abs / (1024.0 * 1024));
        return String.format(Locale.ROOT, "%s%.2f GB", sign, abs / (1024.0 * 1024 * 1024));
    }
}
