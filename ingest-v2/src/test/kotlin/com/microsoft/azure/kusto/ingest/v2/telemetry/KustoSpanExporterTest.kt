// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.telemetry

import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.common.Attributes
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class KustoSpanExporterTest {

    @Test
    fun `escapeJson handles special characters`() {
        assertEquals("hello", KustoSpanExporter.escapeJson("hello"))
        assertEquals(
            "say \\\"hi\\\"",
            KustoSpanExporter.escapeJson("say \"hi\""),
        )
        assertEquals(
            "line1\\nline2",
            KustoSpanExporter.escapeJson("line1\nline2"),
        )
        assertEquals(
            "back\\\\slash",
            KustoSpanExporter.escapeJson("back\\slash"),
        )
        assertEquals("tab\\there", KustoSpanExporter.escapeJson("tab\there"))
    }

    @Test
    fun `attributesToJson produces valid JSON object`() {
        val attrs =
            Attributes.of(
                AttributeKey.stringKey("key1"),
                "value1",
                AttributeKey.longKey("key2"),
                42L,
                AttributeKey.booleanKey("key3"),
                true,
            )
        val json = KustoSpanExporter.attributesToJson(attrs)
        assertTrue(json.startsWith("{"))
        assertTrue(json.endsWith("}"))
        assertTrue(json.contains("\"key1\":\"value1\""))
        assertTrue(json.contains("\"key2\":42"))
        assertTrue(json.contains("\"key3\":true"))
    }

    @Test
    fun `attributesToJson handles empty attributes`() {
        val json = KustoSpanExporter.attributesToJson(Attributes.empty())
        assertEquals("{}", json)
    }

    @Test
    fun `attributesToJson handles string with special chars in value`() {
        val attrs =
            Attributes.of(
                AttributeKey.stringKey("msg"),
                "line1\nline2\"quoted\"",
            )
        val json = KustoSpanExporter.attributesToJson(attrs)
        assertTrue(json.contains("\"msg\":\"line1\\nline2\\\"quoted\\\"\""))
    }
}
