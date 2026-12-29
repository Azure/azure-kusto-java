// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.client

import com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestException
import com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestOutcomeUnknownException
import com.microsoft.azure.kusto.ingest.v2.infrastructure.BodyProvider
import com.microsoft.azure.kusto.ingest.v2.infrastructure.HttpResponse
import com.microsoft.azure.kusto.ingest.v2.models.IngestResponse
import io.ktor.http.Headers
import io.ktor.http.HttpStatusCode
import io.mockk.coEvery
import io.mockk.every
import io.mockk.mockk
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.io.PrintWriter
import java.io.StringWriter

class SubmitFailureMessageTest {

    @Test
    fun `long bodies are cut after removing SAS`() {
        // The signature straddles the cut, so cutting first would leave
        // part of it behind.
        val url = "https://acc.blob.core.windows.net/c/b.csv?sv=1&sig=topsecret"
        // Puts "sig=tops" before the cut and "ecret" after it.
        val prefix = SUBMIT_FAILURE_BODY_MAX_CHARS - url.indexOf("ecret")
        val body = "x".repeat(prefix) + url + " " + "y".repeat(10_000)
        val message =
            buildSubmitFailureMessage(
                database = "db",
                table = "tbl",
                status = 502,
                responseBody = body,
                operationId = "op-7",
                note = "The service may have accepted the request.",
            )

        assertFalse(message.contains("topsecret"), message)
        assertFalse(message.contains("sig=tops"), message)
        assertTrue(message.length < SUBMIT_FAILURE_BODY_MAX_CHARS + 300)
        assertTrue(message.contains("more characters)"), message)
        assertEquals("502", statusRegex.find(message)?.groupValues?.get(1))
        assertTrue(message.contains("The service may have accepted"))
        assertEquals(
            "op-7",
            operationIdRegex.find(message)?.groupValues?.get(1),
        )
    }

    private val statusRegex = Regex("""Status: (\d{3})""")
    private val operationIdRegex = Regex("""OperationId (\S+)\s*$""")

    @Test
    fun `submit failure message redacts SAS and keeps parsable status and operation id`() {
        val body =
            "{\"error\":\"cannot read https://acc.blob.core.windows.net/c/b.csv" +
                "?sv=2024-01-01&sp=r&sig=topsecret%3D\"}"

        val message =
            buildSubmitFailureMessage(
                database = "db",
                table = "tbl",
                status = 503,
                responseBody = body,
                operationId = "op-123",
            )

        assertFalse(message.contains("sig=", ignoreCase = true), message)
        assertFalse(message.contains("topsecret"), message)
        assertEquals("503", statusRegex.find(message)?.groupValues?.get(1))
        assertEquals(
            "op-123",
            operationIdRegex.find(message)?.groupValues?.get(1),
        )
    }

    @Test
    fun `submit failure message uses N-A when operation id is missing`() {
        val message = buildSubmitFailureMessage("db", "tbl", 400, null, null)

        assertNotNull(statusRegex.find(message))
        assertEquals("N/A", operationIdRegex.find(message)?.groupValues?.get(1))
    }

    private val sasUrl =
        "https://acc.blob.core.windows.net/c/b.csv?sv=1&sp=r&sig=topsecret"

    private fun handle(
        status: HttpStatusCode,
        body: suspend () -> IngestResponse,
    ): IngestException {
        val ktorResponse = mockk<io.ktor.client.statement.HttpResponse>()
        every { ktorResponse.status } returns status
        every { ktorResponse.headers } returns Headers.Empty
        val provider = mockk<BodyProvider<IngestResponse>>()
        coEvery { provider.body(any()) } coAnswers { body() }
        val client =
            QueuedIngestClient(
                mockk(relaxed = true),
                mockk(relaxed = true),
                mockk(relaxed = true),
            )
        return assertThrows<IngestException> {
            runBlocking {
                client.handleIngestResponse(
                    HttpResponse(ktorResponse, provider),
                    "db",
                    "tbl",
                )
            }
        }
    }

    private fun assertNoSas(ex: Throwable) {
        val out = StringWriter()
        ex.printStackTrace(PrintWriter(out))
        assertFalse(out.toString().contains("topsecret"), out.toString())
    }

    @Test
    fun `undecodable failure body reports unknown operation id without SAS`() {
        val ex =
            handle(HttpStatusCode.ServiceUnavailable) {
                throw IllegalStateException(
                    "Unexpected JSON: {\"path\":\"$sasUrl\"}",
                )
            }

        assertNoSas(ex)
        assertEquals("503", statusRegex.find(ex.message)?.groupValues?.get(1))
        assertEquals(
            "unknown",
            operationIdRegex.find(ex.message)?.groupValues?.get(1),
        )
        assertTrue(
            ex.cause
                .toString()
                .startsWith("java.lang.IllegalStateException: "),
        )
    }

    @Test
    fun `decoded failure body without operation id reports N-A`() {
        val ex = handle(HttpStatusCode.TooManyRequests) { IngestResponse(null) }

        assertEquals("429", statusRegex.find(ex.message)?.groupValues?.get(1))
        assertEquals(
            "N/A",
            operationIdRegex.find(ex.message)?.groupValues?.get(1),
        )
    }

    @Test
    fun `undecodable success body is wrapped with outcome unknown and no SAS`() {
        val ex =
            handle(HttpStatusCode.OK) {
                throw IllegalStateException(
                    "Unexpected JSON: {\"path\":\"$sasUrl\"}",
                )
            }

        assertNoSas(ex)
        assertTrue(ex is IngestOutcomeUnknownException, "$ex")
        assertEquals(200, ex.failureCode)
        assertEquals("200", statusRegex.find(ex.message)?.groupValues?.get(1))
        assertEquals(
            "unknown",
            operationIdRegex.find(ex.message)?.groupValues?.get(1),
        )
        assertTrue(
            ex.cause
                .toString()
                .startsWith("java.lang.IllegalStateException: "),
        )
    }
}
