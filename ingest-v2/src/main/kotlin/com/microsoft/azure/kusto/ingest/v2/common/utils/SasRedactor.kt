// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.common.utils

import java.util.Collections
import java.util.IdentityHashMap

/**
 * Removes SAS tokens (and other URL query strings) from free text before it is
 * written to logs or exception messages.
 */
internal object SasRedactor {
    const val REDACTED = "<redacted>"

    // Characters that terminate a URL query / SAS value inside free text
    private const val STOP_CHARS = """\s"'<>,)\]}`"""

    // Query start: '?' or its JSON-escaped form \u003f. Slashes may be
    // JSON-escaped as \/.
    private val urlQueryRegex =
        Regex(
            """(?i)\b([a-z][a-z0-9+.\-]*:(?:\\?/){2}[^\s?#$STOP_CHARS]*?)(?:\?|\\u003f)[^$STOP_CHARS]+""",
        )

    // sig=, sig%3D and JSON-escaped sig\u003d. The value may contain JSON
    // escapes (\/, \u002b, ...) but ends at '&' or its escaped form \u0026.
    private val signatureRegex =
        Regex(
            """(?i)(sig(?:=|%3D|\\u003d))(?:\\/|\\u00(?!26)[0-9a-f]{2}|[^&$STOP_CHARS\\])+""",
        )

    fun redact(text: String?): String {
        if (text.isNullOrEmpty()) return text ?: "null"
        return text.replace(urlQueryRegex, "$1?$REDACTED")
            .replace(signatureRegex, "$1$REDACTED")
    }

    fun redact(value: Any?): String = redact(value?.toString())

    /**
     * Returns [throwable] itself when neither it nor anything reachable through
     * its causes / suppressed exceptions carries a SAS. Otherwise returns a
     * graph in which every exception that carries a SAS, or leads to one, is
     * replaced by a redacted copy (original class name kept in toString, stack
     * trace kept). Exceptions whose whole subgraph is clean are kept as the
     * same instances. The whole graph is inspected; cycles are preserved.
     */
    fun redactThrowable(throwable: Throwable): Throwable {
        val causes = IdentityHashMap<Throwable, Throwable?>()
        val suppressed = IdentityHashMap<Throwable, Array<Throwable>>()
        val order = ArrayList<Throwable>()
        val pending = ArrayDeque<Throwable>().apply { add(throwable) }
        while (pending.isNotEmpty()) {
            val current = pending.removeLast()
            if (causes.containsKey(current)) continue
            val cause = current.cause
            val currentSuppressed = current.suppressed
            causes[current] = cause
            suppressed[current] = currentSuppressed
            order.add(current)
            cause?.let { pending.add(it) }
            currentSuppressed.forEach { pending.add(it) }
        }

        val tainted: MutableSet<Throwable> =
            Collections.newSetFromMap(IdentityHashMap())
        order.filterTo(tainted) { containsSas(it) }
        var changed = tainted.isNotEmpty()
        while (changed) {
            changed = false
            for (node in order.asReversed()) {
                if (node in tainted) continue
                val leadsToSas =
                    causes[node]?.let { it in tainted } == true ||
                        suppressed.getValue(node).any { it in tainted }
                if (leadsToSas) {
                    tainted.add(node)
                    changed = true
                }
            }
        }
        if (throwable !in tainted) return throwable

        val copies = IdentityHashMap<Throwable, Throwable>()
        tainted.forEach { original ->
            copies[original] =
                RedactedThrowable(
                    original.javaClass.name,
                    original.message?.let { redact(it) },
                )
                    .apply { stackTrace = original.stackTrace }
        }
        copies.forEach { (original, copy) ->
            causes[original]
                ?.let { copies[it] ?: it }
                ?.takeIf { it !== copy }
                ?.let { copy.initCause(it) }
            suppressed
                .getValue(original)
                .map { copies[it] ?: it }
                .filter { it !== copy }
                .forEach { copy.addSuppressed(it) }
        }
        return copies.getValue(throwable)
    }

    private val causesInProgress =
        ThreadLocal.withInitial {
            Collections.newSetFromMap(IdentityHashMap<Throwable, Boolean>())
        }

    /**
     * Redacts [rawCause] for an exception that overrides `cause`. Returns null
     * when called re-entrantly for the same [owner] (a cause cycle leading back
     * to it); the caller then exposes the raw cause to the ongoing pass only.
     */
    fun redactCause(owner: Throwable, rawCause: Throwable): Throwable? {
        val inProgress = causesInProgress.get()
        if (!inProgress.add(owner)) return null
        try {
            return redactThrowable(rawCause)
        } finally {
            inProgress.remove(owner)
        }
    }

    private fun containsSas(throwable: Throwable): Boolean {
        val description = throwable.toString()
        val message = throwable.message
        return redact(description) != description ||
            (message != null && redact(message) != message)
    }

    private class RedactedThrowable(
        private val originalClassName: String,
        message: String?,
    ) : RuntimeException(message) {
        override fun toString(): String =
            message?.let { "$originalClassName: $it" } ?: originalClassName
    }
}
