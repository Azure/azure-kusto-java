// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.client

import com.microsoft.azure.kusto.ingest.v2.KustoBaseApiClient
import com.microsoft.azure.kusto.ingest.v2.MAX_BLOBS_PER_BATCH
import com.microsoft.azure.kusto.ingest.v2.QUEUED_SUBMIT_MAX_RETRY_AFTER_SECONDS
import com.microsoft.azure.kusto.ingest.v2.QUEUED_SUBMIT_RETRY_INTERVAL_SECONDS
import com.microsoft.azure.kusto.ingest.v2.QUEUED_SUBMIT_RETRY_JITTER_MS
import com.microsoft.azure.kusto.ingest.v2.QUEUED_SUBMIT_RETRY_TOTAL_RETRIES
import com.microsoft.azure.kusto.ingest.v2.TokenFailureMarker
import com.microsoft.azure.kusto.ingest.v2.common.ConfigurationCache
import com.microsoft.azure.kusto.ingest.v2.common.IngestRetryPolicy
import com.microsoft.azure.kusto.ingest.v2.common.SimpleRetryPolicy
import com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestClientException
import com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestException
import com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestOutcomeUnknownException
import com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestServiceException
import com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestSizeLimitExceededException
import com.microsoft.azure.kusto.ingest.v2.common.models.ExtendedIngestResponse
import com.microsoft.azure.kusto.ingest.v2.common.models.IngestKind
import com.microsoft.azure.kusto.ingest.v2.common.models.IngestRequestPropertiesBuilder
import com.microsoft.azure.kusto.ingest.v2.common.models.withFormatFromSource
import com.microsoft.azure.kusto.ingest.v2.common.utils.IngestionResultUtils
import com.microsoft.azure.kusto.ingest.v2.common.utils.SasRedactor
import com.microsoft.azure.kusto.ingest.v2.infrastructure.HttpResponse
import com.microsoft.azure.kusto.ingest.v2.models.Blob
import com.microsoft.azure.kusto.ingest.v2.models.BlobStatus
import com.microsoft.azure.kusto.ingest.v2.models.IngestRequest
import com.microsoft.azure.kusto.ingest.v2.models.IngestRequestProperties
import com.microsoft.azure.kusto.ingest.v2.models.IngestResponse
import com.microsoft.azure.kusto.ingest.v2.models.Status
import com.microsoft.azure.kusto.ingest.v2.models.StatusResponse
import com.microsoft.azure.kusto.ingest.v2.source.BlobSource
import com.microsoft.azure.kusto.ingest.v2.source.IngestionSource
import com.microsoft.azure.kusto.ingest.v2.source.LocalSource
import com.microsoft.azure.kusto.ingest.v2.uploader.IUploader
import io.ktor.client.network.sockets.ConnectTimeoutException
import io.ktor.client.statement.bodyAsText
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.future.future
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.jsonObject
import org.slf4j.LoggerFactory
import java.io.IOException
import java.net.ConnectException
import java.net.UnknownHostException
import java.net.http.HttpConnectTimeoutException
import java.nio.channels.UnresolvedAddressException
import java.time.Clock
import java.time.Duration
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.time.ZonedDateTime
import java.time.format.DateTimeFormatter
import java.time.format.DateTimeParseException
import java.util.Locale
import java.util.concurrent.CompletableFuture
import kotlin.random.Random

/**
 * Queued ingestion client for Azure Data Explorer (Kusto).
 *
 * This client handles ingestion through the queued ingestion path, which
 * provides reliable, asynchronous data ingestion with operation tracking
 * capabilities.
 *
 * **Important:** This class cannot be instantiated directly. Use
 * [com.microsoft.azure.kusto.ingest.v2.builders.QueuedIngestClientBuilder] to
 * create instances of this client. The internal constructor ensures that only
 * the builder can create properly configured instances.
 *
 * Example usage:
 * ```
 * val client = QueuedIngestionClientBuilder.create(dmEndpoint)
 *     .withAuthentication(tokenProvider)
 *     .withMaxConcurrency(10)
 *     .build()
 * ```
 *
 * @see
 *   com.microsoft.azure.kusto.ingest.v2.builders.QueuedIngestionClientBuilder
 */
class QueuedIngestClient
internal constructor(
    private val apiClient: KustoBaseApiClient,
    private val cachedConfiguration: ConfigurationCache,
    private val uploader: IUploader,
    private val shouldDisposeUploader: Boolean = false,
    internal val submitRetryPolicy: IngestRetryPolicy =
        DEFAULT_QUEUED_SUBMIT_RETRY_POLICY,
) : MultiIngestClient {
    private val logger = LoggerFactory.getLogger(QueuedIngestClient::class.java)

    /**
     * Ingests data from multiple blob sources with the given properties. This
     * is the suspend function for Kotlin callers.
     *
     * Multi-blob ingestion only supports [BlobSource]. The blobs are assumed to
     * already exist in blob storage, so no upload is performed - the request is
     * sent directly to the Data Management service.
     */
    override suspend fun ingestAsync(
        database: String,
        table: String,
        sources: List<BlobSource>,
        ingestRequestProperties: IngestRequestProperties?,
    ): ExtendedIngestResponse =
        ingestAsyncInternal(
            database,
            table,
            sources,
            ingestRequestProperties,
        )

    /**
     * Ingests data from a single source with the given properties. This is the
     * suspend function for Kotlin callers.
     */
    override suspend fun ingestAsync(
        database: String,
        table: String,
        source: IngestionSource,
        ingestRequestProperties: IngestRequestProperties?,
    ): ExtendedIngestResponse =
        ingestAsyncSingleInternal(
            database,
            table,
            source,
            ingestRequestProperties,
        )

    /**
     * Ingests data from multiple blob sources with the given properties. This
     * is the Java-friendly version that returns a CompletableFuture.
     *
     * Multi-blob ingestion only supports [BlobSource]. The blobs are assumed to
     * already exist in blob storage, so no upload is performed - the request is
     * sent directly to the Data Management service.
     */
    override fun ingestAsyncJava(
        database: String,
        table: String,
        sources: List<BlobSource>,
        ingestRequestProperties: IngestRequestProperties?,
    ): CompletableFuture<ExtendedIngestResponse> =
        CoroutineScope(Dispatchers.IO).future {
            ingestAsyncInternal(
                database,
                table,
                sources,
                ingestRequestProperties,
            )
        }

    /**
     * Ingests data from a single source with the given properties. This is the
     * Java-friendly version that returns a CompletableFuture.
     */
    override fun ingestAsyncJava(
        database: String,
        table: String,
        source: IngestionSource,
        ingestRequestProperties: IngestRequestProperties?,
    ): CompletableFuture<ExtendedIngestResponse> =
        CoroutineScope(Dispatchers.IO).future {
            ingestAsyncSingleInternal(
                database,
                table,
                source,
                ingestRequestProperties,
            )
        }

    /**
     * Gets the operation summary for the specified ingestion operation. This is
     * the Java-friendly version that returns a CompletableFuture.
     */
    override fun getOperationSummaryAsyncJava(
        operation: IngestionOperation,
    ): CompletableFuture<Status> =
        CoroutineScope(Dispatchers.IO).future {
            getOperationSummaryAsync(operation)
        }

    /**
     * Gets the detailed operation status for the specified ingestion operation.
     * This is the Java-friendly version that returns a CompletableFuture.
     */
    override fun getOperationDetailsAsyncJava(
        operation: IngestionOperation,
    ): CompletableFuture<StatusResponse> =
        CoroutineScope(Dispatchers.IO).future {
            getOperationDetailsAsync(operation)
        }

    /**
     * Returns the maximum number of sources that can be ingested in a single
     * call to [ingestAsync]. This is the Java-friendly version that returns a
     * CompletableFuture.
     */
    override fun getMaxSourcesPerMultiIngestJava(): CompletableFuture<Int> =
        CoroutineScope(Dispatchers.IO).future {
            getMaxSourcesPerMultiIngest()
        }

    /**
     * Polls the ingestion status until completion or timeout. This is the
     * Java-friendly version that returns a CompletableFuture.
     *
     * @param operation The ingestion operation to poll
     * @param timeout Maximum time to wait before throwing timeout exception (in
     *   milliseconds)
     * @return CompletableFuture that completes with the final StatusResponse
     *   when ingestion is completed
     */
    fun pollForCompletion(
        operation: IngestionOperation,
        pollingInterval: Duration,
        timeout: Duration,
    ): CompletableFuture<StatusResponse> =
        CoroutineScope(Dispatchers.IO).future {
            pollUntilCompletion(
                database = operation.database,
                table = operation.table,
                operationId = operation.operationId,
                pollingInterval = pollingInterval,
                timeout = timeout,
            )
        }

    /**
     * Internal implementation of ingestAsync for multiple blob sources.
     *
     * This method only accepts [BlobSource] - no upload is performed. The blobs
     * are assumed to already exist in blob storage.
     */
    private suspend fun ingestAsyncInternal(
        database: String,
        table: String,
        sources: List<BlobSource>,
        ingestRequestProperties: IngestRequestProperties?,
    ): ExtendedIngestResponse {
        // Validate sources list is not empty
        require(sources.isNotEmpty()) { "sources list cannot be empty" }
        val maxBlobsPerBatch = getMaxSourcesPerMultiIngest()
        // Check if sources count exceeds the limit
        if (sources.size > maxBlobsPerBatch) {
            throw IngestSizeLimitExceededException(
                size = sources.size.toLong(),
                maxNumberOfBlobs = maxBlobsPerBatch,
                message =
                "Ingestion sources count(${sources.size}) is larger than the limit allowed ($maxBlobsPerBatch)",
                isPermanent = true,
            )
        }

        // Check that all blobs have the same format
        val differentFormatBlob =
            sources.map { source -> source.format }.toSet()
        if (differentFormatBlob.size > 1) {
            logger.error(
                "All blobs in the request must have the same format.Received formats [{}]",
                differentFormatBlob.joinToString(", "),
            )
            throw IngestClientException(
                message =
                "All blobs in the request must have the same format. Received formats: $differentFormatBlob",
            )
        }

        // Check for duplicate blob URLs
        val duplicates =
            sources.groupBy { sanitizeBlobUrl(it.blobPath) }
                .filter { it.value.size > 1 }

        if (duplicates.isNotEmpty()) {
            val duplicateInfo =
                duplicates.entries.joinToString(", ") { (url, blobs) ->
                    val sourceIds =
                        blobs.joinToString(", ") {
                            it.sourceId.toString()
                        }
                    "{Url: $url, Source Ids: [$sourceIds]}"
                }
            throw IngestClientException(
                message =
                "Duplicate blob sources detected in the request: [$duplicateInfo]",
            )
        }

        // Create blob objects for the request
        val blobs =
            sources.map {
                Blob(
                    it.blobPath,
                    sourceId = it.sourceId.toString(),
                    rawSize = it.blobExactSize,
                )
            }

        // Extract format from the first source (all sources have same format as validated above)
        val effectiveProperties =
            ingestRequestProperties?.withFormatFromSource(sources.first())
                ?: IngestRequestPropertiesBuilder.create()
                    .build()
                    .withFormatFromSource(sources.first())

        val ingestRequest =
            IngestRequest(
                timestamp = OffsetDateTime.now(Clock.systemUTC()),
                blobs = blobs,
                properties = effectiveProperties,
            )
        val ingestResponse = submitWithRetries(database, table, ingestRequest)
        return ExtendedIngestResponse(ingestResponse, IngestKind.QUEUED)
    }

    /**
     * Sends the ingest request to the Data Management service, retrying only
     * when the service did not take the request: the connection could not be
     * made, the service throttled (429), or the service explicitly reported a
     * transient error (`@permanent: false`). Each retry resends the same
     * request (same blobs and source ids); nothing is uploaded again.
     *
     * Failures where the request may already have been accepted (e.g. a timeout
     * after sending) are not retried, since resubmitting could ingest the data
     * twice.
     */
    private suspend fun submitWithRetries(
        database: String,
        table: String,
        ingestRequest: IngestRequest,
    ): IngestResponse {
        var retryNumber = 0u
        while (true) {
            val failure =
                when (
                    val attempt =
                        submitOnce(database, table, ingestRequest)
                ) {
                    is SubmitAttempt.Accepted -> return attempt.response
                    is SubmitAttempt.Failed -> attempt
                }
            if (!failure.safeToResubmit) throw failure.error

            retryNumber++
            val decision = submitRetryPolicy.moveNext(retryNumber)
            if (!decision.shouldRetry) {
                logger.error(
                    "Queued ingestion submission to {}.{} failed after {} attempt(s): {}",
                    database,
                    table,
                    retryNumber,
                    SasRedactor.redact(failure.error.message),
                )
                throw failure.error
            }
            val retryAfter = failure.retryAfter
            if (
                retryAfter != null &&
                retryAfter >
                Duration.ofSeconds(
                    QUEUED_SUBMIT_MAX_RETRY_AFTER_SECONDS,
                )
            ) {
                logger.error(
                    "Queued ingestion submission to {}.{} was asked to retry after {}s, which exceeds the {}s limit: {}",
                    database,
                    table,
                    retryAfter.seconds,
                    QUEUED_SUBMIT_MAX_RETRY_AFTER_SECONDS,
                    SasRedactor.redact(failure.error.message),
                )
                throw failure.error
            }
            val waitMs =
                queuedSubmitWaitMs(
                    submitRetryPolicy,
                    decision.interval,
                    retryAfter,
                )
            logger.warn(
                "Queued ingestion submission to {}.{} failed on attempt {}: {}. Retrying in {} ms",
                database,
                table,
                retryNumber,
                SasRedactor.redact(failure.error.message),
                waitMs,
            )
            if (waitMs > 0) delay(waitMs)
        }
    }

    private suspend fun submitOnce(
        database: String,
        table: String,
        ingestRequest: IngestRequest,
    ): SubmitAttempt {
        val tokenFailure = TokenFailureMarker()
        val response: HttpResponse<IngestResponse> =
            try {
                withContext(tokenFailure) {
                    apiClient.api.postQueuedIngest(
                        database = database,
                        table = table,
                        ingestRequest = ingestRequest,
                    )
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                return classifyTransportFailure(
                    e,
                    database,
                    table,
                    tokenError = tokenFailure.error,
                )
            }
        return try {
            SubmitAttempt.Accepted(
                handleIngestResponse(
                    response = response,
                    database = database,
                    table = table,
                ),
            )
        } catch (e: IngestException) {
            SubmitAttempt.Failed(
                error = e,
                safeToResubmit =
                e.failureCode ==
                    HttpStatusCode.TooManyRequests.value ||
                    (
                        e is IngestServiceException &&
                            e.isPermanent == false
                        ),
                retryAfter = parseRetryAfter(response.headers),
            )
        }
    }

    private fun classifyTransportFailure(
        e: Exception,
        database: String,
        table: String,
        tokenError: Throwable?,
    ): SubmitAttempt.Failed {
        // Token acquisition also runs inside the call, so the failed
        // connection may be to the identity service rather than the DM.
        if (isConnectionNotEstablished(e)) {
            return SubmitAttempt.Failed(
                error =
                IngestException(
                    message =
                    "Queued ingestion to $database.$table was not submitted: a connection " +
                        "could not be established (${e.javaClass.simpleName}: ${e.message}).",
                    cause = e,
                    isPermanent = false,
                ),
                safeToResubmit = true,
            )
        }
        // A failed token fetch means the request was not sent, even if the
        // token error wraps a timeout. Compare the error itself, as a nested
        // call may have failed to get a token and recovered.
        val tokenFailed = causeChain(e).any { it === tokenError }
        if (!tokenFailed && causeChain(e).any { it is IOException }) {
            logger.error(
                "Queued ingestion submission to {}.{} failed after the request may have reached the service: {}",
                database,
                table,
                SasRedactor.redact(e.message),
            )
            return SubmitAttempt.Failed(
                error =
                IngestOutcomeUnknownException(
                    message =
                    "Queued ingestion submission to $database.$table failed after the request " +
                        "may have reached the service (${e.javaClass.simpleName}); the ingestion " +
                        "outcome is unknown and resubmitting may ingest the data twice. " +
                        "OperationId $UNKNOWN_OPERATION_ID",
                    cause = e,
                ),
                safeToResubmit = false,
            )
        }
        logger.error(
            "Queued ingestion submission to {}.{} failed: {}",
            database,
            table,
            SasRedactor.redact(e.message),
        )
        return SubmitAttempt.Failed(error = e, safeToResubmit = false)
    }

    private sealed class SubmitAttempt {
        class Accepted(val response: IngestResponse) : SubmitAttempt()

        class Failed(
            val error: Exception,
            val safeToResubmit: Boolean,
            val retryAfter: Duration? = null,
        ) : SubmitAttempt()
    }

    override suspend fun getMaxSourcesPerMultiIngest(): Int {
        // Get from configuration or return a default value
        return try {
            return cachedConfiguration
                .getConfiguration()
                .ingestionSettings
                ?.maxBlobsPerBatch
                ?.toInt() ?: MAX_BLOBS_PER_BATCH
        } catch (e: Exception) {
            logger.warn(
                "Failed to get max sources from configuration, using default",
                SasRedactor.redactThrowable(e),
            )
            MAX_BLOBS_PER_BATCH
        }
    }

    /** Internal implementation of ingestAsync for a single source. */
    private suspend fun ingestAsyncSingleInternal(
        database: String,
        table: String,
        source: IngestionSource,
        ingestRequestProperties: IngestRequestProperties?,
    ): ExtendedIngestResponse {
        when (source) {
            is BlobSource -> {
                // Pass the source to multi-source method which will extract format
                return ingestAsync(
                    database,
                    table,
                    listOf(source),
                    ingestRequestProperties,
                )
            }
            is LocalSource -> {
                // Upload the local source to blob storage, then ingest
                // Note: We pass the original LocalSource to preserve format information
                val blobSource = uploader.uploadAsync(source)
                // Use the original source's format
                return ingestAsync(
                    database,
                    table,
                    listOf(blobSource),
                    ingestRequestProperties,
                )
            }
            else -> {
                throw IngestClientException(
                    message =
                    "Unsupported ingestion source type: ${source::class.simpleName}",
                )
            }
        }
    }

    override suspend fun getOperationSummaryAsync(
        operation: IngestionOperation,
    ): Status {
        val statusResponse =
            getIngestionDetails(
                operation.database,
                operation.table,
                operation.operationId,
                false,
            )
        return statusResponse.status
            ?: Status(
                inProgress = 0,
                succeeded = 0,
                failed = 0,
                canceled = 0,
            )
    }

    override suspend fun getOperationDetailsAsync(
        operation: IngestionOperation,
    ): StatusResponse {
        return getIngestionDetails(
            database = operation.database,
            table = operation.table,
            operationId = operation.operationId,
            details = true,
        )
    }

    override fun close() {
        if (shouldDisposeUploader) {
            uploader.close()
        }
    }

    /**
     * Sanitizes a blob URL by removing the SAS token and query parameters to
     * allow proper duplicate detection.
     */
    private fun sanitizeBlobUrl(blobPath: String): String {
        return blobPath.split("?").first()
    }

    suspend fun <T : Any> handleIngestResponse(
        response: HttpResponse<T>,
        database: String,
        table: String,
    ): T {
        if (response.success) {
            try {
                return response.body()
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                // The request may have been accepted, so the outcome is
                // unknown. The decode error may quote the body; it is only
                // kept as a (redacted) cause.
                val message =
                    buildUnreadableSuccessResponseMessage(
                        database = database,
                        table = table,
                        status = response.status,
                        error = e,
                    )
                logger.error(message)
                throw IngestOutcomeUnknownException(
                    message = message,
                    cause = e,
                    failureCode = response.status,
                )
            }
        } else {
            // The raw text keeps the service's error details (incl. the
            // OneApiError "@permanent" flag) that the typed decode drops.
            val rawBody: String? =
                try {
                    response.response.bodyAsText().takeIf {
                        it.isNotBlank()
                    }
                } catch (e: CancellationException) {
                    throw e
                } catch (_: Exception) {
                    null
                }
            val serviceError = parseServiceError(rawBody)
            if (
                response.status == HttpStatusCode.NotFound.value &&
                serviceError == null
            ) {
                val message =
                    "Endpoint ${this.apiClient.dmUrl} not found. Please ensure that the " +
                        "target cluster is correct and reachable."
                logger.error(message)
                throw IngestException(
                    message = message,
                    cause = ConnectException(message),
                    failureCode = response.status,
                    failureSubCode = "",
                    isPermanent = true,
                )
            }
            // Decoding can fail with a message that quotes the raw body, so
            // keep the original only as a (redacted) cause.
            var bodyDecodeError: Exception? = null
            val nonSuccessResponseBody: Any? =
                try {
                    response.body()
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    bodyDecodeError = e
                    "<unreadable: ${e.javaClass.simpleName}>"
                }
            // An unreadable body means we can't tell whether an operation was
            // created, so it must not be reported as N/A (= none created).
            val ingestResponseOperationId =
                if (bodyDecodeError != null) {
                    UNKNOWN_OPERATION_ID
                } else if (nonSuccessResponseBody is IngestResponse) {
                    if (
                        !(nonSuccessResponseBody as IngestResponse)
                            .ingestionOperationId
                            .isNullOrBlank()
                    ) {
                        logger.info(
                            "Ingestion Operation ID: ${(nonSuccessResponseBody as IngestResponse).ingestionOperationId}",
                        )
                        nonSuccessResponseBody.ingestionOperationId
                    } else {
                        "N/A"
                    }
                } else {
                    "N/A"
                }
            // A server error without the service's flag may come from a
            // gateway after the DM already accepted the request.
            val outcomeUnknown =
                response.status >= 500 && serviceError?.permanent == null
            val hasOperationId =
                ingestResponseOperationId != "N/A" &&
                    ingestResponseOperationId != UNKNOWN_OPERATION_ID
            val errorMessage =
                buildSubmitFailureMessage(
                    database = database,
                    table = table,
                    status = response.status,
                    responseBody = rawBody ?: nonSuccessResponseBody,
                    operationId =
                    if (outcomeUnknown && !hasOperationId) {
                        UNKNOWN_OPERATION_ID
                    } else {
                        ingestResponseOperationId
                    },
                    note =
                    if (outcomeUnknown) {
                        "The service may have accepted the request; " +
                            "resubmitting may ingest the data twice."
                    } else {
                        null
                    },
                )
            // Failures that will be retried are logged by the retry loop,
            // which reports the final outcome as an error.
            val willRetry =
                response.status == HttpStatusCode.TooManyRequests.value ||
                    serviceError?.permanent == false
            if (!willRetry) {
                logger.error(
                    "Queued ingestion failed with response: {}",
                    errorMessage,
                )
            }
            val cause = bodyDecodeError ?: RuntimeException(errorMessage)
            if (serviceError?.permanent == false) {
                throw IngestServiceException(
                    errorCode = serviceError.code,
                    errorReason = serviceError.type,
                    errorMessage = serviceError.description,
                    failureCode = response.status,
                    isPermanent = false,
                    message = errorMessage,
                    cause = cause,
                )
            }
            if (outcomeUnknown) {
                throw IngestOutcomeUnknownException(
                    message = errorMessage,
                    cause = cause,
                    failureCode = response.status,
                )
            }
            // Without the service's flag, only throttling is transient.
            throw IngestException(
                message = errorMessage,
                cause = cause,
                failureCode = response.status,
                isPermanent =
                serviceError?.permanent
                    ?: (
                        response.status !=
                            HttpStatusCode.TooManyRequests
                                .value
                        ),
            )
        }
    }

    private class ServiceError(
        val code: String?,
        val type: String?,
        val description: String?,
        val permanent: Boolean?,
    )

    /** Parses a Kusto OneApiError body (`{"error": {...}}`), if present. */
    private fun parseServiceError(body: String?): ServiceError? {
        if (body == null) return null
        return try {
            val error =
                Json.parseToJsonElement(body).jsonObject["error"]
                    as? JsonObject ?: return null
            fun text(key: String) =
                (error[key] as? JsonPrimitive)?.contentOrNull
            ServiceError(
                code = text("code"),
                type = text("@type"),
                description = text("@message") ?: text("message"),
                permanent =
                (error["@permanent"] as? JsonPrimitive)
                    ?.booleanOrNull,
            )
        } catch (_: Exception) {
            null
        }
    }

    /**
     * Gets detailed information about an ingestion operation.
     *
     * @param database The target database name
     * @param table The target table name
     * @param operationId The operation ID returned from the ingestion request
     * @param details Whether to retrieve detailed blob-level information
     * @return StatusResponse with operation details
     */
    private suspend fun getIngestionDetails(
        database: String,
        table: String,
        operationId: String,
        details: Boolean,
    ): StatusResponse {
        logger.debug("Checking ingestion summary for operation: $operationId")
        try {
            val response: HttpResponse<StatusResponse> =
                this.apiClient.api.getIngestStatus(
                    database = database,
                    table = table,
                    operationId = operationId,
                    details = details,
                )

            if (
                response.success &&
                response.status == HttpStatusCode.OK.value
            ) {
                val ingestStatusResponse = response.body()
                logger.debug(
                    "Successfully retrieved summary for operation: {}, status: {}, details count: {}",
                    operationId,
                    ingestStatusResponse.status,
                    ingestStatusResponse.details?.size ?: 0,
                )
                return ingestStatusResponse
            } else {
                logger.error(
                    "Failed to retrieve ingestion status for operation: {}. Status: {}",
                    operationId,
                    response.status,
                )
                val ingestStatusFailure: StatusResponse = response.body()
                // check if it is a permanent failure from status
                val transientFailures =
                    ingestStatusFailure.details?.filter {
                        it.failureStatus ==
                            BlobStatus.FailureStatus.Transient
                    }
                val hasTransientErrors = transientFailures.isNullOrEmpty()

                if (
                    response.status == HttpStatusCode.NotFound.value ||
                    hasTransientErrors
                ) {
                    val message =
                        printMessagesFromFailures(
                            transientFailures,
                            isTransientFailure = true,
                        )
                    logger.error(message)
                    throw IngestException(
                        message = message,
                        cause = RuntimeException(message),
                        failureCode = response.status,
                        failureSubCode = "",
                        isPermanent = false,
                    )
                }
                // TODO: We need to eventually look at OneApiExceptions
                val errorMessage =
                    printMessagesFromFailures(
                        ingestStatusFailure.details,
                        isTransientFailure = false,
                    )
                logger.error(errorMessage)
                throw IngestException(errorMessage, isPermanent = true)
            }
        } catch (e: Exception) {
            logger.error(
                "Exception occurred while getting ingestion summary for operation: $operationId",
                SasRedactor.redactThrowable(e),
            )
            if (e is IngestException) throw e
            throw IngestException(
                "Failed to get ingestion summary: ${SasRedactor.redact(e.message)}",
                e,
            )
        }
    }

    private suspend fun getIngestionStatus(
        database: String,
        table: String,
        operationId: String,
        forceDetails: Boolean,
    ): StatusResponse {
        // If details are explicitly requested, use the details API
        if (forceDetails) {
            val statusResponse =
                getIngestionDetails(database, table, operationId, true)
            logger.debug(
                "Forcing detailed status retrieval for operation: {} returning status: {}, details count: {}",
                operationId,
                statusResponse.status,
                statusResponse.details?.size ?: 0,
            )
            return statusResponse
        }
        // Start with summary for efficiency
        val statusResponse =
            getIngestionDetails(database, table, operationId, false)
        // If operation has failures or is completed, get detailed information
        return if (
            statusResponse.status?.failed?.let { it > 0 } == true ||
            IngestionResultUtils.isCompleted(statusResponse.details)
        ) {
            logger.debug(
                "Operation $operationId has failures or is completed, retrieving details",
            )
            getIngestionDetails(database, table, operationId, true)
        } else {
            statusResponse
        }
    }

    /**
     * Polls the ingestion status until completion or timeout.
     *
     * @param database The target database name
     * @param table The target table name
     * @param operationId The operation ID to poll
     * @param pollingInterval How often to check the status
     * @param timeout Maximum time to wait before throwing timeout exception
     * @return The final StatusResponse when ingestion is completed
     * @throws IngestException if the operation times out or fails
     */
    suspend fun pollUntilCompletion(
        database: String,
        table: String,
        operationId: String,
        pollingInterval: Duration = Duration.parse("PT30S"),
        timeout: Duration = Duration.parse("PT5M"),
    ): StatusResponse {
        val result =
            withTimeoutOrNull(timeout.toMillis()) {
                var currentStatus: StatusResponse
                do {
                    currentStatus =
                        getIngestionStatus(
                            database,
                            table,
                            operationId,
                            forceDetails = true,
                        )
                    logger.debug(
                        "Starting to poll ingestion status for operation: {}, timeout: {}",
                        operationId,
                        timeout,
                    )
                    if (
                        IngestionResultUtils.isCompleted(
                            currentStatus.details,
                        )
                    ) {
                        logger.info(
                            "Ingestion operation $operationId completed",
                        )
                        return@withTimeoutOrNull currentStatus
                    }

                    logger.debug(
                        "Ingestion operation $operationId still in progress, waiting ${pollingInterval.toMillis()}s before next check",
                    )
                    delay(pollingInterval.toMillis())
                } while (
                    !IngestionResultUtils.isCompleted(
                        currentStatus.details,
                    )
                )

                currentStatus
            }

        if (result != null) {
            logger.debug(
                "Finished polling ingestion status for operation: {}, status: {}, details count: {}",
                operationId,
                result.status,
                result.details?.size ?: 0,
            )
            result.status?.failed?.let {
                if (it >= 1) {
                    val errorMessage =
                        printMessagesFromFailures(
                            result.details,
                            isTransientFailure = false,
                        )
                    logger.error(
                        "Ingestion operation $operationId failed. $errorMessage",
                    )
                    throw IngestException(
                        "Ingestion operation $operationId failed. $errorMessage",
                        isPermanent = true,
                    )
                }
            }
        }

        return result
            ?: throw IngestException(
                "Ingestion operation $operationId timed out after $timeout. " +
                    "Consider increasing the timeout duration or check the operation status manually.",
            )
    }

    private fun printMessagesFromFailures(
        failures: List<BlobStatus>?,
        isTransientFailure: Boolean,
    ): String? {
        return failures?.joinToString {
                (
                    sourceId,
                    status,
                    startedAt,
                    lastUpdateTime,
                    errorCode,
                    failureStatus,
                    details,
                ),
            ->
            buildString {
                append("Error ingesting blob with $sourceId. ")
                if (!details.isNullOrBlank()) {
                    append("ErrorDetails: ${SasRedactor.redact(details)}. ")
                }
                if (!errorCode.isNullOrBlank()) {
                    append("ErrorCode: ${SasRedactor.redact(errorCode)}. ")
                }
                if (status != null) append("Status: ${status.value}. ")
                if (lastUpdateTime != null) {
                    append("Ingestion lastUpdated at $lastUpdateTime. ")
                }
                if (startedAt != null) append("Started at $startedAt. ")
                if (failureStatus != null) {
                    append("FailureStatus: ${failureStatus.value}. ")
                }
                append("IsTransientFailure: $isTransientFailure")
            }
        }
    }
}

/**
 * Builds the message of a failed queued ingestion submission. The message must
 * keep `Status: <code>` and end with `OperationId <id>`, since callers parse
 * them; the response body is redacted as it may echo blob URLs with SAS tokens.
 */
/**
 * Operation id reported when the service response could not be read, so it is
 * unknown whether an operation was created ("N/A" means none was created).
 */
internal const val UNKNOWN_OPERATION_ID = "unknown"

/** Longest response body quoted in a submit failure message. */
internal const val SUBMIT_FAILURE_BODY_MAX_CHARS = 4096

/** Default retry policy for submitting a queued ingestion to the DM. */
val DEFAULT_QUEUED_SUBMIT_RETRY_POLICY: IngestRetryPolicy =
    SimpleRetryPolicy(
        intervalDuration =
        Duration.ofSeconds(
            QUEUED_SUBMIT_RETRY_INTERVAL_SECONDS,
        ),
        totalRetries = QUEUED_SUBMIT_RETRY_TOTAL_RETRIES,
    )

/** The error and its causes, bounded in case of a cause cycle. */
private fun causeChain(error: Throwable): Sequence<Throwable> =
    generateSequence(error) { it.cause.takeIf { cause -> cause !== it } }
        .take(10)

/**
 * True when the failure happened while opening the connection, so the request
 * was never sent and resending it cannot create a duplicate.
 */
internal fun isConnectionNotEstablished(error: Throwable): Boolean =
    causeChain(error).any {
        it is ConnectException ||
            it is UnknownHostException ||
            it is UnresolvedAddressException ||
            it is HttpConnectTimeoutException ||
            it is ConnectTimeoutException
    }

/**
 * Reads a `Retry-After` header given in seconds or as an HTTP date. Returns
 * null when absent or unreadable.
 */
internal fun parseRetryAfter(
    headers: Map<String, List<String>>,
    clock: Clock = Clock.systemUTC(),
): Duration? {
    val value =
        headers.entries
            .firstOrNull { it.key.equals(HttpHeaders.RetryAfter, true) }
            ?.value
            ?.firstOrNull()
            ?.trim()
            ?.takeIf { it.isNotEmpty() } ?: return null
    if (value.all { it.isDigit() }) {
        // Too large for a Long still means "wait very long".
        return Duration.ofSeconds(value.toLongOrNull() ?: Long.MAX_VALUE)
    }
    val at =
        RETRY_AFTER_DATE_FORMATS.firstNotNullOfOrNull { format ->
            try {
                ZonedDateTime.parse(value, format)
            } catch (_: DateTimeParseException) {
                null
            }
        } ?: return null
    return Duration.between(clock.instant(), at.toInstant()).let {
        if (it.isNegative) Duration.ZERO else it
    }
}

// HTTP-date forms recipients must accept (RFC 9110 section 5.6.7): IMF-fixdate,
// RFC 850 and asctime.
private val RETRY_AFTER_DATE_FORMATS =
    listOf(
        DateTimeFormatter.RFC_1123_DATE_TIME,
        DateTimeFormatter.ofPattern(
            "EEEE, dd-MMM-yy HH:mm:ss zzz",
            Locale.US,
        ),
        DateTimeFormatter.ofPattern(
            "EEE MMM ppd HH:mm:ss yyyy",
            Locale.US,
        )
            .withZone(ZoneOffset.UTC),
    )

internal fun buildUnreadableSuccessResponseMessage(
    database: String,
    table: String,
    status: Int,
    error: Throwable,
): String =
    "Queued ingestion to $database.$table returned an unreadable response " +
        "(${error.javaClass.simpleName}); the ingestion outcome is unknown. " +
        "Status: $status. OperationId $UNKNOWN_OPERATION_ID"

internal fun buildSubmitFailureMessage(
    database: String,
    table: String,
    status: Int,
    responseBody: Any?,
    operationId: String?,
    note: String? = null,
): String =
    "Failed to submit Queued ingestion to $database.$table. " +
        "Status: $status, Body: ${bodyPreview(responseBody)}. " +
        (note?.let { "$it " } ?: "") +
        "OperationId ${operationId?.takeIf { it.isNotBlank() } ?: "N/A"}"

/** Redacts first, so cutting the text cannot leave part of a SAS behind. */
private fun bodyPreview(body: Any?): String {
    val text = SasRedactor.redact(body)
    if (text.length <= SUBMIT_FAILURE_BODY_MAX_CHARS) return text
    return text.take(SUBMIT_FAILURE_BODY_MAX_CHARS) +
        "... (${text.length - SUBMIT_FAILURE_BODY_MAX_CHARS} more characters)"
}

internal fun queuedSubmitWaitMs(
    policy: IngestRetryPolicy,
    interval: Duration,
    retryAfter: Duration?,
): Long {
    val waitMs = maxOf(interval, retryAfter ?: Duration.ZERO).toMillis()
    // Jitter is part of the default policy only, so a caller's intervals are
    // used as given.
    return if (waitMs > 0 && policy === DEFAULT_QUEUED_SUBMIT_RETRY_POLICY) {
        waitMs + Random.nextLong(QUEUED_SUBMIT_RETRY_JITTER_MS)
    } else {
        waitMs
    }
}
