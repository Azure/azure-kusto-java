// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.client

import com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestException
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

    @Test
    fun `undecodable failure body does not leak SAS through message or cause`(): Unit = runBlocking {
        val sasUrl =
            "https://acc.blob.core.windows.net/c/b.csv?sv=1&sp=r&sig=topsecret"
        val ktorResponse = mockk<io.ktor.client.statement.HttpResponse>()
        every { ktorResponse.status } returns HttpStatusCode.BadRequest
        every { ktorResponse.headers } returns Headers.Empty
        val provider = mockk<BodyProvider<IngestResponse>>()
        coEvery { provider.body(any()) } throws
            IllegalStateException("Unexpected JSON: {\"path\":\"$sasUrl\"}")
        val client =
            QueuedIngestClient(
                mockk(relaxed = true),
                mockk(relaxed = true),
                mockk(relaxed = true),
            )

        val ex =
            assertThrows<IngestException> {
                runBlocking {
                    client.handleIngestResponse(
                        HttpResponse(ktorResponse, provider),
                        "db",
                        "tbl",
                    )
                }
            }

        val out = StringWriter()
        ex.printStackTrace(PrintWriter(out))
        assertFalse(out.toString().contains("topsecret"), out.toString())
        assertEquals("400", statusRegex.find(ex.message)?.groupValues?.get(1))
        assertEquals(
            "N/A",
            operationIdRegex.find(ex.message)?.groupValues?.get(1),
        )
        assertTrue(
            ex.cause
                .toString()
                .startsWith("java.lang.IllegalStateException: "),
        )
    }
}
