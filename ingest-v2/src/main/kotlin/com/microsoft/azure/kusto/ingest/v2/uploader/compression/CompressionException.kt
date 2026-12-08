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
    RuntimeException(
        SasRedactor.redact(message),
        cause?.let { SasRedactor.redactThrowable(it) },
    )
