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

    private val urlQueryRegex =
        Regex(
            """(?i)\b([a-z][a-z0-9+.\-]*://[^\s?#$STOP_CHARS]*)\?[^$STOP_CHARS]*""",
        )

    // sig=..., sig%3D... and JSON escaped \u0026sig=...
    private val signatureRegex =
        Regex("""(?i)(sig(?:=|%3D))[^&$STOP_CHARS\\]+""")

    fun redact(text: String?): String {
        if (text.isNullOrEmpty()) return text ?: "null"
        return text.replace(urlQueryRegex, "$1?$REDACTED")
            .replace(signatureRegex, "$1$REDACTED")
    }

    fun redact(value: Any?): String = redact(value?.toString())

    /**
     * Returns a copy of [throwable] (including its causes and suppressed
     * exceptions) whose messages are redacted, keeping the original stack
     * traces. Use it only when passing an exception to a logger.
     */
    fun redactThrowable(throwable: Throwable): Throwable =
        redactThrowable(
            throwable,
            Collections.newSetFromMap(IdentityHashMap()),
        )

    private fun redactThrowable(
        throwable: Throwable,
        seen: MutableSet<Throwable>,
    ): Throwable {
        seen.add(throwable)
        val copy = RedactedThrowable(redact(throwable.toString()))
        copy.stackTrace = throwable.stackTrace
        throwable.cause
            ?.takeIf { seen.add(it) }
            ?.let { copy.initCause(redactThrowable(it, seen)) }
        throwable.suppressed
            .filter { seen.add(it) }
            .forEach { copy.addSuppressed(redactThrowable(it, seen)) }
        return copy
    }

    private class RedactedThrowable(private val description: String) :
        RuntimeException(description) {
        override fun toString(): String = description
    }
}
