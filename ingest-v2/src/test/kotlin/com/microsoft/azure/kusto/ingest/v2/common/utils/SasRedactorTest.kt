// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.common.utils

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.io.IOException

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
}
