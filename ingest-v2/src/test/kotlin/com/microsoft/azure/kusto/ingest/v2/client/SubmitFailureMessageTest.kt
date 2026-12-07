// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.client

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Test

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
}
