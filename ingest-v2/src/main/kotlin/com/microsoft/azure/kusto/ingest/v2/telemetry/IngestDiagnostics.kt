// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.telemetry

import com.azure.core.exception.ClientAuthenticationException
import com.azure.core.exception.HttpResponseException
import io.ktor.client.network.sockets.ConnectTimeoutException
import io.ktor.client.network.sockets.SocketTimeoutException
import io.ktor.client.plugins.HttpRequestTimeoutException
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.TimeoutCancellationException
import java.io.FileNotFoundException
import java.io.IOException
import java.net.SocketException
import java.net.UnknownHostException
import java.net.http.HttpTimeoutException
import java.util.concurrent.TimeoutException

/** Bounded labels for failure provenance, not separate timed operations. */
internal enum class IngestFailureStage(val value: String) {
    VALIDATION("validation"),
    CONFIGURATION("configuration"),
    PREPARE_UPLOAD("prepare_upload"),
    QUEUED_SUBMIT("queued_submit"),
    STREAMING_ATTEMPT("streaming_attempt"),
    UNKNOWN("unknown"),
}

internal data class IngestFailure(
    val exception: Exception,
    val stage: IngestFailureStage,
    val httpStatus: Int? = null,
)

internal fun IngestFailure.appliesTo(thrown: Throwable): Boolean {
    val terminalCauses = thrown.causeChain()
    // Coroutine stack-trace recovery can copy an exception while retaining its cause.
    return exception.causeChain().any { observed ->
        terminalCauses.any { it === observed }
    }
}

internal fun Throwable.causeChain(): List<Throwable> {
    val causes = mutableListOf<Throwable>()
    var next: Throwable? = this
    while (next != null && causes.none { it === next }) {
        causes.add(next)
        next = next.cause
    }
    return causes
}

/** Deadline timeouts remain failures rather than generic cancellations. */
internal fun Throwable.isRecognizedCancellation(): Boolean =
    causeChain().any {
        it is CancellationException && it !is TimeoutCancellationException
    }

/**
 * Uses actual response metadata, not SDK failure codes that may be synthesized
 * by existing wrappers. Exception construction remains unchanged.
 */
internal fun IngestFailure.observedHttpStatus(): Int? =
    httpStatus
        ?: exception
            .causeChain()
            .filterIsInstance<HttpResponseException>()
            .firstNotNullOfOrNull { it.response?.statusCode }

/**
 * Telemetry-only categories; never drive retries or infer permanence. Generic
 * SDK subcodes are not trusted as evidence of a size-limit failure.
 */
internal fun IngestFailure.errorCategory(): String {
    val causes = exception.causeChain()
    if (causes.any { it is ClientAuthenticationException }) {
        return "authentication"
    }
    observedHttpStatus()?.let {
        return when (it) {
            400,
            413,
            422,
            -> "invalid_input"
            401 -> "authentication"
            403 -> "authorization"
            404 -> "not_found"
            408,
            504,
            -> "timeout"
            429 -> "throttling"
            in 500..599 -> "service"
            else -> "unknown"
        }
    }
    return when {
        causes.any {
            it is TimeoutException ||
                it is java.net.SocketTimeoutException ||
                it is HttpTimeoutException ||
                it is HttpRequestTimeoutException ||
                it is ConnectTimeoutException ||
                it is SocketTimeoutException ||
                it is TimeoutCancellationException
        } -> "timeout"
        causes.any { it is SocketException || it is UnknownHostException } ->
            "network"
        causes.any { it is FileNotFoundException } -> "source_io"
        stage == IngestFailureStage.VALIDATION -> "invalid_input"
        (
            stage == IngestFailureStage.QUEUED_SUBMIT ||
                stage == IngestFailureStage.STREAMING_ATTEMPT
            ) &&
            causes.any { it is IOException } -> "network"
        else -> "unknown"
    }
}
