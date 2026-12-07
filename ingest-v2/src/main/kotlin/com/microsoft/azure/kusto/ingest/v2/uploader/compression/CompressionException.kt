// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.uploader.compression

import com.microsoft.azure.kusto.ingest.v2.common.utils.SasRedactor

/**
 * Exception thrown when compression operations fail.
 *
 * @param message The detail message
 * @param cause The underlying cause of the compression failure
 */
class CompressionException(message: String, cause: Throwable? = null) :
    RuntimeException(message, cause) {
    @Volatile private var redactedCause: Throwable? = null

    /** The cause with any SAS token removed from its chain. */
    override val cause: Throwable?
        get() {
            val raw = super.cause ?: return null
            redactedCause?.let {
                return it
            }
            // null means we are inside our own redaction pass (cycle)
            val redacted = SasRedactor.redactCause(this, raw) ?: return raw
            redactedCause = redacted
            return redacted
        }
}
