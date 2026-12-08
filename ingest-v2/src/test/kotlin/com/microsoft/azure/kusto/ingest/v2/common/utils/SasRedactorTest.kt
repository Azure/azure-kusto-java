// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.common.utils

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotSame
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.io.IOException
import java.io.PrintWriter
import java.io.StringWriter

class SasRedactorTest {

    private val sas =
        "sv=2024-01-01&se=2026-12-31T00%3A00%3A00Z&sp=rw&sig=AbC%2Bsecret%3D"

    @Test
    fun `redacts query string of URLs with SAS`() {
        val text =
            "Blob(url=https://acc.blob.core.windows.net/c/b.csv?$sas, sourceId=1) and " +
                "\"http://other/x?$sas\""

        val result = SasRedactor.redact(text)

        assertEquals(
            "Blob(url=https://acc.blob.core.windows.net/c/b.csv?<redacted>, sourceId=1) and " +
                "\"http://other/x?<redacted>\"",
            result,
        )
    }

    @Test
    fun `redacts bare, url-encoded and json-escaped signatures`() {
        val result =
            SasRedactor.redact(
                "sp=r&sig=secret1 | sv%3D1%26SIG%3Dsecret2 | sv=1\\u0026sig=secret3\"",
            )

        assertFalse(result.contains("secret"), result)
        assertEquals(
            "sp=r&sig=<redacted> | sv%3D1%26SIG%3D<redacted> | sv=1\\u0026sig=<redacted>\"",
            result,
        )
    }

    @Test
    fun `leaves text without URLs or signatures unchanged`() {
        val text =
            "Failed with Status: 400, OperationId abc-123. Path C:\\data?x"
        assertEquals(text, SasRedactor.redact(text))
        assertEquals(
            "https://acc.blob.core.windows.net/c/b.csv",
            SasRedactor.redact("https://acc.blob.core.windows.net/c/b.csv"),
        )
    }

    @Test
    fun `handles null`() {
        assertEquals("null", SasRedactor.redact(null as String?))
        assertEquals("null", SasRedactor.redact(null as Any?))
    }

    @Test
    fun `redacts throwable messages including causes`() {
        val cause = IOException("PUT https://acc/c/b?$sas failed")
        val original = RuntimeException("wrapper sig=topsecret", cause)

        val redacted = SasRedactor.redactThrowable(original)

        assertFalse(redacted.toString().contains("topsecret"))
        assertFalse(redacted.cause.toString().contains("sig=AbC"))
        assertTrue(
            redacted.cause.toString().startsWith("java.io.IOException: "),
        )
        assertEquals(original.stackTrace.toList(), redacted.stackTrace.toList())
    }

    @Test
    fun `redacts json-escaped equals, escaped slashes and uppercase SIG`() {
        val result =
            SasRedactor.redact(
                "a sig\\u003dsecret1 b sig\\u003Dsecret2 c SIG=secret3 " +
                    "d sig=sec\\/ret4\\u002b\\u0026sv=1",
            )

        assertFalse(result.contains("secret"), result)
        assertFalse(result.contains("ret4"), result)
        assertEquals(
            "a sig\\u003d<redacted> b sig\\u003D<redacted> c SIG=<redacted> " +
                "d sig=<redacted>\\u0026sv=1",
            result,
        )
    }

    @Test
    fun `redacts query of urls with json-escaped slashes and query start`() {
        val result =
            SasRedactor.redact(
                "{\"path\":\"https:\\/\\/acct.blob.core.windows.net\\/c?sv=1\\u0026sig\\u003dabc\"," +
                    "\"other\":\"https:\\/\\/acct.blob.core.windows.net\\/d\\u003fsv=1\\u0026sp=r\"}",
            )

        assertFalse(result.contains("abc"), result)
        assertFalse(result.contains("sp=r"), result)
        assertEquals(
            "{\"path\":\"https:\\/\\/acct.blob.core.windows.net\\/c?<redacted>\"," +
                "\"other\":\"https:\\/\\/acct.blob.core.windows.net\\/d?<redacted>\"}",
            result,
        )
    }

    @Test
    fun `redaction is idempotent`() {
        val once = SasRedactor.redact("https://acc/c/b?$sas and sig=x")
        assertEquals(once, SasRedactor.redact(once))
    }

    @Test
    fun `clean throwable graph is returned as the same instance`() {
        val cause = IOException("plain")
        val original = RuntimeException("wrapper", cause)
        original.addSuppressed(IllegalStateException("also plain"))

        assertSame(original, SasRedactor.redactThrowable(original))
    }

    @Test
    fun `only the dirty part of a chain is replaced, recursively`() {
        val deep = IOException("PUT https://acc/c/b?$sas failed")
        val cleanLeaf = IllegalStateException("clean leaf")
        val middle = IllegalArgumentException("middle", deep)
        val top = RuntimeException("top", middle)
        val sibling = RuntimeException("sibling", cleanLeaf)
        top.addSuppressed(sibling)
        middle.addSuppressed(IOException("suppressed sig=hidden"))

        val redacted = SasRedactor.redactThrowable(top)

        assertNotSame(top, redacted)
        assertTrue(
            redacted
                .toString()
                .startsWith("java.lang.RuntimeException: top"),
        )
        val redactedMiddle = redacted.cause!!
        assertTrue(
            redactedMiddle
                .toString()
                .startsWith(
                    "java.lang.IllegalArgumentException: middle",
                ),
        )
        assertTrue(
            redactedMiddle.cause
                .toString()
                .startsWith("java.io.IOException: "),
        )
        assertEquals(
            deep.stackTrace.toList(),
            redactedMiddle.cause!!.stackTrace.toList(),
        )
        assertSame(sibling, redacted.suppressed.single())
        assertSame(cleanLeaf, sibling.cause)
        assertNoSas(redacted)
    }

    @Test
    fun `handles cycles without losing redaction`() {
        val a = RuntimeException("a")
        val b = IOException("b https://acc/c?$sas")
        a.initCause(b)
        b.initCause(a)

        val redacted = SasRedactor.redactThrowable(a)

        assertNoSas(redacted)
        assertSame(redacted, redacted.cause!!.cause)
    }

    @Test
    fun `long signature values do not overflow the stack`() {
        val longValue = "a".repeat(100_000)
        assertEquals("sig=<redacted>", SasRedactor.redact("sig=$longValue"))
        assertEquals(
            "https://acc/${"p".repeat(100_000)}?<redacted>",
            SasRedactor.redact(
                "https://acc/${"p".repeat(100_000)}?sig=$longValue",
            ),
        )
    }

    @Test
    fun `long text without urls is redacted in linear time`() {
        val text = "a-".repeat(200_000)
        val start = System.nanoTime()
        assertEquals(text, SasRedactor.redact(text))
        val elapsedMs = (System.nanoTime() - start) / 1_000_000
        assertTrue(elapsedMs < 2_000, "took $elapsedMs ms")
    }

    @Test
    fun `exceptions with a non-sas query keep their type`() {
        val timeout =
            java.net.SocketTimeoutException(
                "Request timeout [url=https://cluster/v1/rest/ingest/db/t?streamFormat=Csv]",
            )
        val wrapper = RuntimeException("streaming failed", timeout)

        assertSame(wrapper, SasRedactor.redactThrowable(wrapper))
    }

    @Test
    fun `signatures with an escaped key are still redacted`() {
        val encoded = RuntimeException("PUT https://acc/c?sv=1&%73ig=secret1")
        val escaped = RuntimeException("PUT x \\u0073ig=secret2")
        val upper = RuntimeException("PUT https://acc/c?\\u0053%49G=secret3")

        listOf(encoded, escaped, upper).forEach {
            val redacted = SasRedactor.redactThrowable(it)
            assertNotSame(it, redacted)
            assertFalse(
                redacted.toString().contains("secret"),
                redacted.toString(),
            )
        }
    }

    private fun assertNoSas(t: Throwable) {
        val out = StringWriter()
        t.printStackTrace(PrintWriter(out))
        assertFalse(
            Regex("(?i)sig=(?!<redacted>)").containsMatchIn(out.toString()),
            out.toString(),
        )
        assertFalse(out.toString().contains("AbC"), out.toString())
        assertFalse(out.toString().contains("hidden"), out.toString())
    }
}
