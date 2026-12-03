// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.quickstart.selftuning;

import com.microsoft.azure.kusto.ingest.v2.models.Format;

import java.io.ByteArrayOutputStream;
import java.util.zip.GZIPOutputStream;

/**
 * Heuristic, zero-dependency compression advisor.
 *
 * <p>Two jobs:
 * <ol>
 *   <li><b>Detect already-compressed payloads.</b> Magic-byte sniff for gzip,
 *       zip, parquet, ORC, avro. If the payload is already compressed, gzipping
 *       again is pure CPU waste on both client and server.</li>
 *   <li><b>Recommend compression for compressible text.</b> Sample first 64 KB,
 *       compute gzip ratio, recommend gzip when ratio is &lt; 0.5 (i.e. we'd
 *       at least halve the on-wire bytes).</li>
 * </ol>
 *
 * <p>Worst case: returns {@link Recommendation#KEEP_AS_IS}. Never throws.
 */
public final class CompressionAdvisor {

    /** Bytes sampled from the head of a stream for ratio estimation. */
    public static final int SAMPLE_BYTES = 64 * 1024;

    /** Below this gzip ratio we recommend compressing. */
    public static final double GOOD_RATIO_THRESHOLD = 0.50;

    public enum Recommendation {
        /** Payload is already compressed; do NOT gzip again. */
        ALREADY_COMPRESSED_SKIP,
        /** Payload is text-like and compresses well; gzip recommended. */
        COMPRESS_GZIP,
        /** Either too small to bother, or compresses poorly. Leave alone. */
        KEEP_AS_IS
    }

    public static final class Decision {
        public final Recommendation recommendation;
        /** Compression ratio observed on the sampled head, or -1 if not measured. */
        public final double observedRatio;
        /** Estimated on-wire bytes saved per request, given the observed ratio. */
        public final long estimatedBytesSavedPerRequest;
        /** Human-readable rationale, surfaced in the demo's decision log. */
        public final String reason;

        Decision(Recommendation r, double ratio, long savedPerRequest, String reason) {
            this.recommendation = r;
            this.observedRatio = ratio;
            this.estimatedBytesSavedPerRequest = savedPerRequest;
            this.reason = reason;
        }
    }

    private CompressionAdvisor() {}

    /**
     * Inspect a payload and decide whether the SDK should compress, skip
     * compression, or leave the user-configured choice alone.
     *
     * @param sample first N bytes of the payload (N up to SAMPLE_BYTES)
     * @param totalSize known total size, or -1 if unknown
     * @param format declared data format (csv, json, parquet, ...)
     * @param userAlreadyCompressed true if the user already declared a
     *     non-NONE compression type on the source
     * @return Decision with rationale
     */
    public static Decision advise(byte[] sample, long totalSize, Format format, boolean userAlreadyCompressed) {
        if (sample == null || sample.length == 0) {
            return new Decision(Recommendation.KEEP_AS_IS, -1, 0, "empty sample");
        }

        // 1. Magic-byte sniff for already-compressed binary.
        if (looksLikeGzip(sample)) {
            return new Decision(Recommendation.ALREADY_COMPRESSED_SKIP, -1, 0,
                    "gzip magic detected (1f 8b) — re-compressing wastes CPU");
        }
        if (looksLikeZip(sample)) {
            return new Decision(Recommendation.ALREADY_COMPRESSED_SKIP, -1, 0,
                    "zip magic detected (PK) — already compressed");
        }
        if (looksLikeParquet(sample)) {
            return new Decision(Recommendation.ALREADY_COMPRESSED_SKIP, -1, 0,
                    "Parquet magic (PAR1) — columnar+compressed; gzip is redundant");
        }
        if (looksLikeOrc(sample)) {
            return new Decision(Recommendation.ALREADY_COMPRESSED_SKIP, -1, 0,
                    "ORC magic detected — already compressed");
        }
        if (looksLikeAvro(sample)) {
            return new Decision(Recommendation.ALREADY_COMPRESSED_SKIP, -1, 0,
                    "Avro container magic (Obj) — already compressed");
        }

        // 2. Format-based shortcut: never re-compress these.
        if (format == Format.parquet || format == Format.orc
                || format == Format.avro || format == Format.apacheavro) {
            return new Decision(Recommendation.ALREADY_COMPRESSED_SKIP, -1, 0,
                    "format=" + format + " is columnar/binary — gzip is redundant");
        }

        // 3. If user already compressed, respect their choice (but still warn upstream).
        if (userAlreadyCompressed) {
            return new Decision(Recommendation.KEEP_AS_IS, -1, 0,
                    "user-declared compression — respecting their choice");
        }

        // 4. Sample-based ratio for compressible text.
        if (sample.length < 1024) {
            return new Decision(Recommendation.KEEP_AS_IS, -1, 0,
                    "payload too small to benefit from compression");
        }

        double ratio = measureGzipRatio(sample);
        if (ratio > 0 && ratio < GOOD_RATIO_THRESHOLD) {
            long perReq = totalSize > 0
                    ? (long) (totalSize * (1.0 - ratio))
                    : (long) (sample.length * (1.0 - ratio));
            return new Decision(Recommendation.COMPRESS_GZIP, ratio, perReq,
                    String.format("ratio=%.2f on %d-byte sample — gzip would save ~%.0f%% bandwidth",
                            ratio, sample.length, (1.0 - ratio) * 100));
        }
        return new Decision(Recommendation.KEEP_AS_IS, ratio, 0,
                String.format("ratio=%.2f — not worth the CPU", ratio));
    }

    private static boolean looksLikeGzip(byte[] b) {
        return b.length >= 2 && (b[0] & 0xff) == 0x1f && (b[1] & 0xff) == 0x8b;
    }

    private static boolean looksLikeZip(byte[] b) {
        return b.length >= 2 && b[0] == 'P' && b[1] == 'K';
    }

    private static boolean looksLikeParquet(byte[] b) {
        return b.length >= 4 && b[0] == 'P' && b[1] == 'A' && b[2] == 'R' && b[3] == '1';
    }

    private static boolean looksLikeOrc(byte[] b) {
        return b.length >= 3 && b[0] == 'O' && b[1] == 'R' && b[2] == 'C';
    }

    private static boolean looksLikeAvro(byte[] b) {
        return b.length >= 4 && b[0] == 'O' && b[1] == 'b' && b[2] == 'j' && b[3] == 0x01;
    }

    private static double measureGzipRatio(byte[] sample) {
        try {
            ByteArrayOutputStream bos = new ByteArrayOutputStream(sample.length / 2);
            try (GZIPOutputStream gz = new GZIPOutputStream(bos)) {
                gz.write(sample);
            }
            int compressed = bos.size();
            if (compressed == 0) return -1;
            return (double) compressed / sample.length;
        } catch (Exception e) {
            return -1;
        }
    }
}
