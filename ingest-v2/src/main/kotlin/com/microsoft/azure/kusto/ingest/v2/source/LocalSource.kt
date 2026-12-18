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
        val original = data()
        val bytes =
            if (leaveOpen) {
                original.readBytes()
            } else {
                original.use { it.readBytes() }
            }
        mStream = ByteArrayInputStream(bytes).also { memory = it }
    }

    private var memory: InputStream? = null

    /**
     * Drops the data kept by [readIntoMemory]; the source then reads as empty.
     * Does nothing if the data was not read into memory.
     */
    internal fun releaseMemory() {
        if (memory != null && mStream === memory) {
            mStream = ByteArrayInputStream(ByteArray(0))
        }
        memory = null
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
