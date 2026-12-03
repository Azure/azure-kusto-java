// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.telemetry

import io.opentelemetry.api.common.AttributeKey

/** Attribute keys for Kusto ingestion telemetry signals. */
object IngestTelemetryAttributes {
    /** Target Kusto cluster URL. */
    val CLUSTER_URL: AttributeKey<String> =
        AttributeKey.stringKey("kusto.cluster.url")

    /** Target database name. */
    val DATABASE: AttributeKey<String> =
        AttributeKey.stringKey("kusto.database")

    /** Target table name. */
    val TABLE: AttributeKey<String> = AttributeKey.stringKey("kusto.table")

    /** Ingestion kind: "streaming" or "queued". */
    val INGEST_KIND: AttributeKey<String> =
        AttributeKey.stringKey("kusto.ingest.kind")

    /** Source type: "file", "stream", or "blob". */
    val SOURCE_TYPE: AttributeKey<String> =
        AttributeKey.stringKey("kusto.source.type")

    /** Data format: "csv", "json", "parquet", etc. */
    val SOURCE_FORMAT: AttributeKey<String> =
        AttributeKey.stringKey("kusto.source.format")

    /** Compression type: "gzip", "zip", or "none". */
    val COMPRESSION_TYPE: AttributeKey<String> =
        AttributeKey.stringKey("kusto.source.compression")

    /** Exception class name on error. */
    val ERROR_TYPE: AttributeKey<String> =
        AttributeKey.stringKey("kusto.error.type")

    /** Whether the error is permanent (non-retriable). */
    val ERROR_PERMANENT: AttributeKey<Boolean> =
        AttributeKey.booleanKey("kusto.error.permanent")

    /** Ingestion operation ID for correlation. */
    val OPERATION_ID: AttributeKey<String> =
        AttributeKey.stringKey("kusto.ingest.operation_id")

    /** Extra streaming attempts made before success or fallback (span only). */
    val RETRIES: AttributeKey<Long> =
        AttributeKey.longKey("kusto.ingest.retries")

    /** Whether managed streaming fell back to queued ingestion (span only). */
    val FALLBACK_TO_QUEUED: AttributeKey<Boolean> =
        AttributeKey.booleanKey("kusto.ingest.fallback_to_queued")

    /** Uncompressed source size in bytes, when known (span only). */
    val SOURCE_BYTES: AttributeKey<Long> =
        AttributeKey.longKey("kusto.source.bytes")

    /** Outcome: "success" or "failure". */
    val OUTCOME: AttributeKey<String> =
        AttributeKey.stringKey("kusto.ingest.outcome")

    /** Suggestion ID emitted by the advisor (S1–S8). */
    val SUGGESTION_ID: AttributeKey<String> =
        AttributeKey.stringKey("kusto.advisor.suggestion_id")

    /** Human-readable suggestion message. */
    val SUGGESTION_MESSAGE: AttributeKey<String> =
        AttributeKey.stringKey("kusto.advisor.suggestion_message")

    // Constant attribute values
    const val KIND_STREAMING = "streaming"
    const val KIND_QUEUED = "queued"
    const val SOURCE_FILE = "file"
    const val SOURCE_STREAM = "stream"
    const val SOURCE_BLOB = "blob"
    const val OUTCOME_SUCCESS = "success"
    const val OUTCOME_FAILURE = "failure"
}
