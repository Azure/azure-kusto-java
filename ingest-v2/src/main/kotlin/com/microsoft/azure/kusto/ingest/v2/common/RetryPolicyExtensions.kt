// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.common

import com.microsoft.azure.kusto.ingest.v2.common.utils.SasRedactor
import com.microsoft.azure.kusto.ingest.v2.common.utils.causeChain
import com.microsoft.azure.kusto.ingest.v2.common.utils.isCancellation
import com.microsoft.azure.kusto.ingest.v2.common.utils.isOutcomeUnknown
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.delay

enum class RetryDecision {
    Continue,
    ContinueWithoutDelay,
    Throw,
    Break,
}

suspend fun <T> IngestRetryPolicy.runWithRetry(
    action: suspend (UInt) -> T,
    // retry attempt number, exception, isPermanent
    onRetry: ((UInt, Exception, Boolean) -> Unit)? = null,
    // retry attempt number, exception, isPermanent
    onError: ((UInt, Exception, Boolean) -> Unit)? = null,
    shouldRetry: ((UInt, Exception, Boolean) -> RetryDecision)? = null,
    throwOnExhaustedRetries: Boolean = true,
    tracer: ((String) -> Unit)? = null,
    cancellationChecker: (() -> Boolean)? = null,
): T? {
    var attempt = 1u
    while (true) {
        try {
            return action(attempt)
        } catch (ex: Exception) {
            // Causes are checked too, as wrappers such as future.get() hide
            // the original error.
            val chain = causeChain(ex)
            // Cancelled or timed out (e.g. withTimeout in the action): the
            // request may already have been accepted, so never resend.
            if (chain.any { it.isCancellation() }) throw ex
            // Resending after an unknown outcome could ingest the data twice,
            // also when that error was attached as a suppressed exception.
            val isPermanent =
                causeChain(ex, withSuppressed = true).any {
                    it.isOutcomeUnknown()
                }

            // After an unknown outcome a failing callback must not replace the
            // error: a caller (or an outer retry) could then resend the data.
            fun <R> guarded(default: R, callback: () -> R): R =
                try {
                    callback()
                } catch (callbackError: Exception) {
                    if (!isPermanent || callbackError.isCancellation()) {
                        throw callbackError
                    }
                    // Kotlin's addSuppressed skips ex itself (a callback that
                    // rethrows it), unlike Throwable.addSuppressed.
                    ex.addSuppressed(
                        SasRedactor.redactThrowable(callbackError),
                    )
                    default
                }
            fun trace(message: String) =
                guarded(Unit) { tracer?.invoke(message) }
            guarded(Unit) { onError?.invoke(attempt, ex, isPermanent) }
            val requested =
                guarded(RetryDecision.Throw) {
                    shouldRetry?.invoke(attempt, ex, isPermanent)
                }
                    ?: if (isPermanent) {
                        RetryDecision.Throw
                    } else {
                        RetryDecision.Continue
                    }
            // A callback may stop, but never resend after an unknown outcome.
            val decision =
                if (isPermanent && requested != RetryDecision.Break) {
                    RetryDecision.Throw
                } else {
                    requested
                }

            when (decision) {
                RetryDecision.Throw -> {
                    trace(
                        "Decision to throw on attempt $attempt. Is Permanent: $isPermanent. Exception: ${SasRedactor.redact(ex.message)}",
                    )
                    throw ex
                }

                RetryDecision.Break -> {
                    trace(
                        "Breaking out of retry loop early, on attempt $attempt. Exception: ${SasRedactor.redact(ex.message)}",
                    )
                    return null
                }

                else -> {
                    val (shouldRetry, delayDuration) = this.moveNext(attempt)
                    if (!shouldRetry) {
                        trace(
                            "Retry policy exhausted on attempt $attempt. No more retries will be attempted. throwOnExhaustedRetries: $throwOnExhaustedRetries. Exception: ${SasRedactor.redact(ex.message)}",
                        )
                        if (throwOnExhaustedRetries) throw ex
                        return null
                    }
                    trace(
                        "Transient error occurred: ${SasRedactor.redact(ex.message)}. Retrying attempt $attempt.",
                    )
                    if (decision != RetryDecision.ContinueWithoutDelay) {
                        if (delayDuration.toMillis() > 0) {
                            if (cancellationChecker?.invoke() == true) {
                                throw CancellationException(
                                    "Cancelled during retry delay",
                                )
                            }
                            delay(delayDuration.toMillis())
                        }
                    }
                    onRetry?.invoke(attempt, ex, isPermanent)
                }
            }
        }
        attempt++
    }
}
