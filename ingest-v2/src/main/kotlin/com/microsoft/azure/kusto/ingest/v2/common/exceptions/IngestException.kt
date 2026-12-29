// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.common.exceptions

import com.microsoft.azure.kusto.ingest.v2.common.utils.SasRedactor
import com.microsoft.azure.kusto.ingest.v2.uploader.models.UploadErrorCode

open class IngestException(
    message: String? = null,
    cause: Throwable? = null,
    val failureCode: Int? = null,
    failureSubCode: String? = null,
    val isPermanent: Boolean? = null,
) :
    Exception(
        message?.let { SasRedactor.redact(it) },
        cause?.let { SasRedactor.redactThrowable(it) },
    ) {
    val failureSubCode: String? = failureSubCode?.let { SasRedactor.redact(it) }

    // Only redacted text is stored, as these fields are Java-serialized.
    open val creationMessage: String? = message?.let { SasRedactor.redact(it) }

    override val message: String
        get() =
            creationMessage?.let { SasRedactor.redact(it) }
                ?: "Something went wrong calling Kusto client library (fallback message)."

    // The superclass (and therefore Java serialization) only ever sees the
    // redacted cause; the raw one stays in memory for internal use.
    @Transient private val originalCause: Throwable? = cause

    /** The original cause, for internal classification only. Never log it. */
    internal val rawCause: Throwable?
        @JvmSynthetic get() = originalCause ?: cause

    override fun toString(): String = message
}

/**
 * The request may have reached the service, but the client could not tell
 * whether the ingestion was accepted. Do not resubmit automatically: the data
 * may already be queued and would be ingested twice. Check the target table
 * before resubmitting. [isPermanent] is true so retry loops stop here.
 */
class IngestOutcomeUnknownException(
    message: String? = null,
    cause: Throwable? = null,
    failureCode: Int? = null,
) : IngestException(message, cause, failureCode, isPermanent = true)

class IngestRequestException(
    errorCode: String? = null,
    errorReason: String? = null,
    errorMessage: String? = null,
    dataSource: String? = null,
    databaseName: String? = null,
    clientRequestId: String? = null,
    activityId: String? = null,
    failureCode: Int? = null,
    failureSubCode: String? = null,
    isPermanent: Boolean? = true,
    message: String? = null,
    cause: Throwable? = null,
) :
    IngestException(
        message,
        cause,
        failureCode,
        failureSubCode.toString(),
        isPermanent,
    ) {
    val errorCode: String? = errorCode?.let { SasRedactor.redact(it) }
    val errorReason: String? = errorReason?.let { SasRedactor.redact(it) }
    val errorMessage: String? = errorMessage?.let { SasRedactor.redact(it) }
    val dataSource: String? = dataSource?.let { SasRedactor.redact(it) }
    val databaseName: String? = databaseName?.let { SasRedactor.redact(it) }
    val clientRequestId: String? =
        clientRequestId?.let { SasRedactor.redact(it) }
    val activityId: String? = activityId?.let { SasRedactor.redact(it) }

    override val message: String
        get() =
            SasRedactor.redact(
                creationMessage
                    ?: "${errorReason ?: ""} (${errorCode ?: ""}): ${errorMessage ?: ""}. This normally represents a permanent error, and retrying is unlikely to help.",
            )
}

class IngestServiceException(
    errorCode: String? = null,
    errorReason: String? = null,
    errorMessage: String? = null,
    dataSource: String? = null,
    clientRequestId: String? = null,
    activityId: String? = null,
    failureCode: Int? = 500,
    failureSubCode: String? = null,
    isPermanent: Boolean? = null,
    message: String? = null,
    cause: Throwable? = null,
) : IngestException(message, cause, failureCode, failureSubCode, isPermanent) {
    val errorCode: String? = errorCode?.let { SasRedactor.redact(it) }
    val errorReason: String? = errorReason?.let { SasRedactor.redact(it) }
    val errorMessage: String? = errorMessage?.let { SasRedactor.redact(it) }
    val dataSource: String? = dataSource?.let { SasRedactor.redact(it) }
    val clientRequestId: String? =
        clientRequestId?.let { SasRedactor.redact(it) }
    val activityId: String? = activityId?.let { SasRedactor.redact(it) }

    override val message: String
        get() =
            SasRedactor.redact(
                creationMessage
                    ?: "${errorReason ?: ""} (${errorCode ?: ""}): ${errorMessage ?: ""}. This normally represents a temporary error, and retrying after some backoff period might help.",
            )
}

open class IngestClientException(
    ingestionSourceId: String? = null,
    ingestionSource: String? = null,
    error: String? = null,
    failureCode: Int? = 400,
    failureSubCode: String? = null,
    isPermanent: Boolean? = null,
    message: String? = null,
    cause: Throwable? = null,
) : IngestException(message, cause, failureCode, failureSubCode, isPermanent) {
    val ingestionSourceId: String? =
        ingestionSourceId?.let { SasRedactor.redact(it) }
    val ingestionSource: String? =
        ingestionSource?.let { SasRedactor.redact(it) }
    val error: String? = error?.let { SasRedactor.redact(it) }

    override val message: String
        get() {
            creationMessage?.let {
                return SasRedactor.redact(it)
            }
            // Fallback message with all fields
            return SasRedactor.redact(
                buildString {
                    append("IngestClientException occurred")
                    if (!ingestionSourceId.isNullOrBlank()) {
                        append(" [ID: $ingestionSourceId]")
                    }
                    if (!ingestionSource.isNullOrBlank()) {
                        append(" for source: '$ingestionSource'")
                    }
                    if (!error.isNullOrBlank()) append(". Error: '$error'")
                    if (failureCode != null) {
                        append(" (Failure code: $failureCode")
                    }
                    if (!failureSubCode.isNullOrBlank()) {
                        append(", Sub-code: $failureSubCode")
                    }
                    if (failureCode != null) append(")")
                },
            )
        }
}

class IngestSizeLimitExceededException(
    val size: Long,
    val maxNumberOfBlobs: Int,
    ingestionSourceId: String? = null,
    ingestionSource: String? = null,
    error: String? = null,
    failureCode: Int? = 400,
    failureSubCode: String? = null,
    isPermanent: Boolean? = true,
    message: String? = null,
    cause: Throwable? = null,
) :
    IngestClientException(
        ingestionSourceId,
        ingestionSource,
        error,
        failureCode,
        failureSubCode,
        isPermanent,
        message,
        cause,
    ) {
    override val message: String
        get() =
            SasRedactor.redact(
                creationMessage
                    ?: "Size too large to ingest: Source: '${ingestionSource ?: ""}' size in bytes is '$size' which exceeds the maximal size of '$maxNumberOfBlobs'",
            )
}

class InvalidIngestionMappingException(
    ingestionSourceId: String? = null,
    ingestionSource: String? = null,
    error: String? = null,
    failureCode: Int? = 400,
    failureSubCode: String? = null,
    isPermanent: Boolean? = true,
    message: String? = null,
    cause: Throwable? = null,
) :
    IngestClientException(
        ingestionSourceId,
        ingestionSource,
        error,
        failureCode,
        failureSubCode,
        isPermanent,
        message,
        cause,
    ) {
    override val message: String
        get() =
            SasRedactor.redact(
                creationMessage
                    ?: "Ingestion mapping is invalid: ${super.message}",
            )
}

class MultipleIngestionMappingPropertiesException(
    ingestionSourceId: String? = null,
    ingestionSource: String? = null,
    error: String? = null,
    failureCode: Int? = 400,
    failureSubCode: String? = null,
    isPermanent: Boolean? = true,
    message: String? = null,
    cause: Throwable? = null,
) :
    IngestClientException(
        ingestionSourceId,
        ingestionSource,
        error,
        failureCode,
        failureSubCode,
        isPermanent,
        message,
        cause,
    ) {
    override val message: String
        get() =
            SasRedactor.redact(
                creationMessage
                    ?: "At most one property of type ingestion mapping or ingestion mapping reference must be present.",
            )
}

open class UploadFailedException(
    fileName: String? = null,
    blobName: String? = null,
    failureCode: Int? = null,
    failureSubCode: UploadErrorCode,
    isPermanent: Boolean? = null,
    message: String? = null,
    cause: Throwable? = null,
) :
    IngestException(
        message,
        cause,
        failureCode,
        failureSubCode.toString(),
        isPermanent,
    ) {
    val fileName: String? = fileName?.let { SasRedactor.redact(it) }
    val blobName: String? = blobName?.let { SasRedactor.redact(it) }

    override val message: String
        get() =
            SasRedactor.redact(
                creationMessage
                    ?: "An error occurred while attempting to upload file `$fileName` to blob `$blobName`.",
            )
}

class NoAvailableIngestContainersException(
    fileName: String? = null,
    blobName: String? = null,
    failureCode: Int? = 500,
    failureSubCode: UploadErrorCode,
    isPermanent: Boolean? = false,
    message: String? = null,
    cause: Throwable? = null,
) :
    UploadFailedException(
        fileName,
        blobName,
        failureCode,
        failureSubCode,
        isPermanent,
        message,
        cause,
    ) {
    override val message: String
        get() =
            SasRedactor.redact(
                creationMessage ?: "No available containers for upload.",
            )
}

class InvalidUploadStreamException(
    fileName: String? = null,
    blobName: String? = null,
    failureCode: Int? = null,
    failureSubCode: UploadErrorCode,
    isPermanent: Boolean? = true,
    message: String? = null,
    cause: Throwable? = null,
) :
    UploadFailedException(
        fileName,
        blobName,
        failureCode,
        failureSubCode,
        isPermanent,
        message,
        cause,
    ) {
    override val message: String
        get() =
            SasRedactor.redact(
                creationMessage
                    ?: "The stream provided for upload is invalid - $failureSubCode.",
            )
}

class UploadSizeLimitExceededException(
    val size: Long,
    val maxSize: Long,
    fileName: String? = null,
    blobName: String? = null,
    failureCode: Int? = null,
    failureSubCode: UploadErrorCode,
    isPermanent: Boolean? = true,
    message: String? = null,
    cause: Throwable? = null,
) :
    UploadFailedException(
        fileName,
        blobName,
        failureCode,
        failureSubCode,
        isPermanent,
        message,
        cause,
    ) {
    override val message: String
        get() =
            SasRedactor.redact(
                creationMessage
                    ?: "The file `$fileName` is too large to upload. Size: $size bytes, Max size: $maxSize bytes.",
            )
}
