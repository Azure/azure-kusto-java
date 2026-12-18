// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.common

import com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestException
import com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestOutcomeUnknownException
import com.microsoft.azure.kusto.ingest.v2.common.utils.causeChain
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.assertThrows
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.ObjectInputStream
import java.io.ObjectOutputStream
import java.time.Duration
import java.util.concurrent.ExecutionException
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertSame
import kotlin.test.assertTrue

/** Unit tests for retry policy implementations. */
class RetryPolicyTest {

    @Test
    fun `runWithRetry does not resend after an unknown outcome`() {
        val unknown = IngestOutcomeUnknownException("lost response")
        // future.get() wraps the error in an ExecutionException.
        val deep =
            (1..12).fold<Int, Exception>(unknown) { cause, _ ->
                RuntimeException(cause)
            }
        // Wrapping in IngestException swaps a cause that carries a SAS for a
        // redacted copy of another type.
        val withSas =
            IngestOutcomeUnknownException("lost response").apply {
                addSuppressed(
                    RuntimeException(
                        "close failed https://a.blob.core.windows.net/c/b?sig=secret",
                    ),
                )
            }
        val redactedWrap = IngestException("submit failed", withSas)
        assertFalse(redactedWrap.cause is IngestOutcomeUnknownException)
        // Java serialization drops the original cause kept in memory.
        val restored = roundTrip(redactedWrap)
        assertTrue(
            causeChain(restored).none {
                it is IngestOutcomeUnknownException
            },
        )
        // Redacting an already redacted copy again keeps its flags.
        val copy = redactedWrap.cause!!
        copy.addSuppressed(
            RuntimeException(
                "https://a.blob.core.windows.net/c/d?sig=again",
            ),
        )
        val reRedacted = roundTrip(IngestException("retry failed", copy))
        // The unknown outcome may also be attached as a suppressed exception.
        val suppressed =
            RuntimeException("primary").apply {
                addSuppressed(
                    IngestOutcomeUnknownException("lost response"),
                )
            }
        val suppressedRestored =
            roundTrip(
                IngestException(
                    "submit failed",
                    RuntimeException("primary").apply {
                        addSuppressed(withSas)
                    },
                ),
            )
        // Or added later to the redacted public cause, not the original one.
        val publicSuppressed =
            IngestException(
                "submit failed",
                RuntimeException(
                    "https://a.blob.core.windows.net/c/e?sig=secret",
                ),
            )
        assertTrue(publicSuppressed.cause !== publicSuppressed.rawCause)
        publicSuppressed.cause!!.addSuppressed(
            IngestOutcomeUnknownException("lost response"),
        )
        // A callback asking to retry must not cause a resend either.
        val callbacks =
            listOf<((UInt, Exception, Boolean) -> RetryDecision)?>(
                null,
                { _, _, _ -> RetryDecision.Continue },
                { _, _, _ -> RetryDecision.ContinueWithoutDelay },
            )
        for (
        error in
        listOf(
            unknown,
            ExecutionException(unknown),
            deep,
            redactedWrap,
            restored,
            reRedacted,
            suppressed,
            suppressedRestored,
            publicSuppressed,
        )
        ) {
            for (callback in callbacks) {
                var calls = 0
                assertThrows<Exception> {
                    runBlocking {
                        SimpleRetryPolicy(Duration.ZERO, 3)
                            .runWithRetry<Unit>(
                                { _ ->
                                    calls++
                                    throw error
                                },
                                shouldRetry = callback,
                            )
                    }
                }
                assertEquals(1, calls, "$error, callback $callback")
            }
        }
    }

    @Test
    fun `a callback that rethrows the unknown outcome keeps it`() {
        val rethrow: (UInt, Exception, Boolean) -> Nothing = { _, e, _ ->
            throw e
        }
        val lost = IngestOutcomeUnknownException("lost response")
        for (callback in listOf("onError", "shouldRetry")) {
            val error =
                assertThrows<Exception> {
                    runBlocking {
                        SimpleRetryPolicy(Duration.ZERO, 3)
                            .runWithRetry<Unit>(
                                { _ -> throw lost },
                                onError =
                                rethrow.takeIf {
                                    callback == "onError"
                                },
                                shouldRetry =
                                rethrow.takeIf {
                                    callback ==
                                        "shouldRetry"
                                },
                            )
                    }
                }
            assertSame(lost, error, callback)
        }
    }

    @Test
    fun `a failing callback does not hide an unknown outcome from an outer retry`() {
        val fail: (UInt, Exception, Boolean) -> Nothing = { _, _, _ ->
            throw IllegalStateException("callback")
        }
        for (callback in listOf("onError", "shouldRetry", "tracer")) {
            var calls = 0
            val error =
                assertThrows<Exception> {
                    runBlocking {
                        SimpleRetryPolicy(Duration.ZERO, 3)
                            .runWithRetry({ _ ->
                                SimpleRetryPolicy(Duration.ZERO, 3)
                                    .runWithRetry<Unit>(
                                        { _ ->
                                            calls++
                                            throw IngestOutcomeUnknownException(
                                                "lost response",
                                            )
                                        },
                                        onError =
                                        fail.takeIf {
                                            callback ==
                                                "onError"
                                        },
                                        shouldRetry =
                                        fail.takeIf {
                                            callback ==
                                                "shouldRetry"
                                        },
                                        tracer = { _: String ->
                                            if (
                                                callback ==
                                                "tracer"
                                            ) {
                                                throw IllegalStateException(
                                                    "tracer",
                                                )
                                            }
                                        },
                                    )
                            })
                    }
                }
            assertTrue(
                error is IngestOutcomeUnknownException,
                "$callback: $error",
            )
            assertEquals(1, calls, callback)
        }
    }

    @Test
    fun `runWithRetry does not resend after a timeout inside the action`() {
        var calls = 0
        assertThrows<TimeoutCancellationException> {
            runBlocking {
                SimpleRetryPolicy(Duration.ZERO, 3)
                    .runWithRetry<Unit>(
                        { _ ->
                            calls++
                            withTimeout(1) { delay(1_000) }
                        },
                        shouldRetry = { _, _, _ ->
                            RetryDecision.Continue
                        },
                    )
            }
        }
        assertEquals(1, calls)
    }

    @Test
    fun `runWithRetry does not resend after a wrapped cancellation`() {
        val cancelled = CancellationException("timed out")
        val withSas =
            CancellationException("timed out").apply {
                addSuppressed(
                    RuntimeException(
                        "close failed https://a.blob.core.windows.net/c/b?sig=secret",
                    ),
                )
            }
        val restored = roundTrip(IngestException("submit failed", withSas))
        assertTrue(causeChain(restored).none { it is CancellationException })
        for (
        error in
        listOf(
            ExecutionException(cancelled),
            IngestException("submit failed", cancelled),
            IngestException("submit failed", withSas),
            restored,
        )
        ) {
            var calls = 0
            assertThrows<Exception> {
                runBlocking {
                    SimpleRetryPolicy(Duration.ZERO, 3)
                        .runWithRetry<Unit>(
                            { _ ->
                                calls++
                                throw error
                            },
                            shouldRetry = { _, _, _ ->
                                RetryDecision.Continue
                            },
                        )
                }
            }
            assertEquals(1, calls, "$error")
        }
    }

    @Test
    fun `causeChain stops when a cause repeats`() {
        val first = RuntimeException("first")
        val second = RuntimeException("second", first)
        first.initCause(second)

        assertEquals(listOf(first, second), causeChain(first).toList())

        first.addSuppressed(second)
        second.addSuppressed(first)
        assertEquals(
            listOf(first, second),
            causeChain(first, withSuppressed = true).toList(),
        )
    }

    @Test
    fun `NoRetryPolicy should never retry`() {
        val policy = NoRetryPolicy

        val retry1 = policy.moveNext(1u)
        assertFalse(retry1.shouldRetry)

        val retry2 = policy.moveNext(5u)
        assertFalse(retry2.shouldRetry)
    }

    @Test
    fun `SimpleRetryPolicy should retry with default intervals`() {
        val policy = SimpleRetryPolicy()

        val retry1 = policy.moveNext(1u)
        assertTrue(retry1.shouldRetry)
        assertEquals(Duration.ofSeconds(10), retry1.interval)

        val retry2 = policy.moveNext(2u)
        assertTrue(retry2.shouldRetry)
        assertEquals(Duration.ofSeconds(10), retry2.interval)
    }

    @Test
    fun `SimpleRetryPolicy should respect total retries`() {
        val policy = SimpleRetryPolicy(totalRetries = 3)

        assertTrue(policy.moveNext(1u).shouldRetry)
        assertTrue(policy.moveNext(2u).shouldRetry)
        assertTrue(policy.moveNext(3u).shouldRetry)
        assertFalse(policy.moveNext(4u).shouldRetry)
    }

    @Test
    fun `SimpleRetryPolicy should use custom interval duration`() {
        val customInterval = Duration.ofSeconds(5)
        val policy = SimpleRetryPolicy(intervalDuration = customInterval)

        val retry = policy.moveNext(1u)
        assertTrue(retry.shouldRetry)
        assertEquals(customInterval, retry.interval)
    }

    @Test
    fun `CustomRetryPolicy should use provided intervals`() {
        val intervals =
            arrayOf(
                Duration.ofSeconds(1),
                Duration.ofSeconds(2),
                Duration.ofSeconds(5),
            )
        val policy = CustomRetryPolicy(intervals)

        // Retry numbers count from 1, as every caller passes them.
        assertEquals(Duration.ofSeconds(1), policy.moveNext(1u).interval)
        assertEquals(Duration.ofSeconds(2), policy.moveNext(2u).interval)
        assertEquals(Duration.ofSeconds(5), policy.moveNext(3u).interval)
        assertFalse(policy.moveNext(4u).shouldRetry)
        assertFalse(policy.moveNext(UInt.MAX_VALUE).shouldRetry)
        assertThrows<IllegalArgumentException> { policy.moveNext(0u) }
        assertFalse(CustomRetryPolicy(arrayOf()).moveNext(1u).shouldRetry)
    }

    @Test
    fun `CustomRetryPolicy retries once per interval`() {
        for (size in 0..3) {
            var calls = 0
            assertThrows<IllegalStateException> {
                runBlocking {
                    CustomRetryPolicy(Array(size) { Duration.ZERO })
                        .runWithRetry<Unit>({ _ ->
                            calls++
                            throw IllegalStateException("fail")
                        })
                }
            }
            assertEquals(size + 1, calls, "intervals: $size")
        }
    }

    @Test
    fun `Retry data class should hold correct values`() {
        val retry1 = Retry(true, Duration.ofSeconds(5))
        assertTrue(retry1.shouldRetry)
        assertEquals(Duration.ofSeconds(5), retry1.interval)

        val retry2 = Retry(false, Duration.ZERO)
        assertFalse(retry2.shouldRetry)
        assertEquals(Duration.ZERO, retry2.interval)
    }

    private fun roundTrip(error: IngestException): IngestException {
        val bytes =
            ByteArrayOutputStream().use { buffer ->
                ObjectOutputStream(buffer).use { it.writeObject(error) }
                buffer.toByteArray()
            }
        return ObjectInputStream(ByteArrayInputStream(bytes)).use {
            it.readObject() as IngestException
        }
    }
}
