// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.common.utils

import com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestException
import com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestOutcomeUnknownException
import java.util.Collections
import java.util.IdentityHashMap
import java.util.concurrent.CancellationException

/**
 * [error] and all of its causes, outermost first, each once, so a cause loop
 * cannot run forever. With [withSuppressed], suppressed exceptions (and their
 * causes) are included too. For an [IngestException] both the original cause
 * and the public one are followed, as the public one may be a redacted copy of
 * another type, with its own suppressed exceptions. Returns unredacted
 * exceptions: use only to classify, and keep it hidden from Java callers
 * ([JvmSynthetic]).
 */
@JvmSynthetic
internal fun causeChain(
    error: Throwable,
    withSuppressed: Boolean = false,
): Sequence<Throwable> = sequence {
    val seen = Collections.newSetFromMap(IdentityHashMap<Throwable, Boolean>())
    val pending = ArrayDeque<Throwable>().apply { add(error) }
    while (pending.isNotEmpty()) {
        val current = pending.removeFirst()
        if (!seen.add(current)) continue
        yield(current)
        (current as? IngestException)?.rawCause?.let { pending.add(it) }
        current.cause?.let { pending.add(it) }
        if (withSuppressed) pending.addAll(current.suppressed)
    }
}

// A SAS-redacted copy keeps these facts about the original, also after Java
// serialization.
@JvmSynthetic
internal fun Throwable.isCancellation(): Boolean =
    this is CancellationException ||
        (this as? SasRedactor.RedactedThrowable)?.wasCancellation ==
        true

@JvmSynthetic
internal fun Throwable.isOutcomeUnknown(): Boolean =
    this is IngestOutcomeUnknownException ||
        (this as? SasRedactor.RedactedThrowable)?.wasOutcomeUnknown ==
        true
