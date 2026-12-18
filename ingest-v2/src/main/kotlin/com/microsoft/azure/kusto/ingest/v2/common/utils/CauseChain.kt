// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.common.utils

import com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestException
import java.util.Collections
import java.util.IdentityHashMap

/**
 * [error] and all of its causes, outermost first. Stops when a cause repeats,
 * so a cause loop cannot run forever. For an [IngestException] the original
 * cause is followed, as the public one may be a redacted copy of another type.
 * Returns unredacted exceptions: use only to classify, and keep it hidden from
 * Java callers ([JvmSynthetic]).
 */
@JvmSynthetic
internal fun causeChain(error: Throwable): Sequence<Throwable> = sequence {
    val seen = Collections.newSetFromMap(IdentityHashMap<Throwable, Boolean>())
    var current: Throwable? = error
    while (current != null && seen.add(current)) {
        yield(current)
        current = (current as? IngestException)?.rawCause ?: current.cause
    }
}
