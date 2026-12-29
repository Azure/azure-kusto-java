// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.source

import com.microsoft.azure.kusto.ingest.v2.models.Format
import java.io.ByteArrayInputStream
import java.io.InputStream
import java.util.UUID

/** Abstract base class for local ingestion sources (file or stream). */
abstract class LocalSource(
    format: Format,
    val leaveOpen: Boolean,
    compressionType: CompressionType = CompressionType.NONE,
    sourceId: UUID = UUID.randomUUID(),
) : IngestionSource(format, compressionType, sourceId) {
    protected var mStream: InputStream? = null

    /**
     * Indicates whether the stream should be compressed during upload. Binary
     * formats should not be compressed as they already have internal
     * compression.
     */
    val shouldCompress: Boolean
        get() =
            (compressionType == CompressionType.NONE) &&
                !FormatUtil.isBinaryFormat(format)

    /** Returns the data stream for ingestion. */
    abstract fun data(): InputStream

    /**
     * Returns the approximate size of the data in bytes. For files, returns the
     * exact file size. For streams, attempts to determine available bytes (may
     * not be accurate for all stream types). Returns null if size cannot be
     * determined.
     */
    abstract fun size(): Long?

    override fun close() {
        if (!leaveOpen) {
            mStream?.close()
        }
    }

    /**
     * Reads the data into memory, so it can be read again from the start with
     * `data().reset()`. Closes the original stream unless [leaveOpen].
     */
    internal fun readIntoMemory() {
        val stream = data()
        val bytes =
            if (leaveOpen) {
                stream.readBytes()
            } else {
                stream.use { it.readBytes() }
            }
        original = stream
        memory = bytes
        mStream = ByteArrayInputStream(bytes)
    }

    private var memory: ByteArray? = null
    private var original: InputStream? = null

    /** The data kept by [readIntoMemory], or null if it was not read. */
    internal fun memoryBytes(): ByteArray? = memory

    /**
     * Drops the data kept by [readIntoMemory] and puts back the original
     * stream, which has been read to its end (and closed unless [leaveOpen]).
     * Does nothing if the data was not read into memory.
     */
    internal fun releaseMemory() {
        if (memory == null) return
        mStream = original
        memory = null
        original = null
    }

    /** Generates a unique blob name for upload. */
    fun generateBlobName(): String {
        // Binary formats should not be compressed, so effective compression stays NONE
        val effectiveCompression =
            if (shouldCompress) {
                CompressionType.GZIP
            } else {
                compressionType
            }
        return "${sourceId}_${format.value}.$effectiveCompression"
    }

    /**
     * Returns the path or name for tracing purposes. Subclasses can override
     * this to provide specific information.
     */
    internal open fun getPathOrNameForTracing(): String {
        return name
    }
}
