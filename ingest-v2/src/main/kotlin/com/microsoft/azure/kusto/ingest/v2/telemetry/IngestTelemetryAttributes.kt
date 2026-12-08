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

    /**
     * Effective submission path, which can differ from the configured client.
     */
    val INGEST_KIND: AttributeKey<String> =
        AttributeKey.stringKey("kusto.ingest.kind")

    /** Outer client identity, retained when managed streaming falls back. */
    val CLIENT_KIND: AttributeKey<String> =
        AttributeKey.stringKey("kusto.ingest.client_kind")

    /**
     * Last observed route decision; selection does not imply a successful
     * request.
     */
    val ROUTE_REASON: AttributeKey<String> =
        AttributeKey.stringKey("kusto.ingest.route.reason")

    /** Single-source or list overload; not Kusto's service-side batching. */
    val SUBMISSION_SHAPE: AttributeKey<String> =
        AttributeKey.stringKey("kusto.ingest.submission_shape")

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

    /**
     * Stage of the terminal SDK-call failure, not an earlier recovered attempt.
     */
    val FAILURE_STAGE: AttributeKey<String> =
        AttributeKey.stringKey("kusto.error.stage")

    /**
     * Bounded diagnostic category; does not imply retryability or permanence.
     */
    val ERROR_CATEGORY: AttributeKey<String> =
        AttributeKey.stringKey("kusto.error.category")

    /** Actual unsuccessful response status, when observed. */
    val HTTP_STATUS: AttributeKey<Long> =
        AttributeKey.longKey("http.response.status_code")

    /** Legacy span flag; not used to classify submission-health metrics. */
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

    /** SDK call outcome: "success", "failure", or "cancelled". */
    val OUTCOME: AttributeKey<String> =
        AttributeKey.stringKey("kusto.ingest.outcome")

    /** Bounded timed stage; distinct from terminal failure provenance. */
    val STAGE: AttributeKey<String> =
        AttributeKey.stringKey("kusto.ingest.stage")

    /**
     * Initial work, a managed-streaming retry, or post-failure queued fallback.
     */
    val ATTEMPT_PHASE: AttributeKey<String> =
        AttributeKey.stringKey("kusto.ingest.attempt.phase")

    /**
     * Concrete stage path, or "shared" for managed preparation/inter-attempt
     * work. Independent of the final logical-call path.
     */
    val STAGE_KIND: AttributeKey<String> =
        AttributeKey.stringKey("kusto.ingest.stage.kind")

    /**
     * Stage execution outcome; independent of the final logical-call outcome.
     */
    val STAGE_OUTCOME: AttributeKey<String> =
        AttributeKey.stringKey("kusto.ingest.stage.outcome")

    /** Suggestion ID emitted by the advisor (S1–S8). */
    val SUGGESTION_ID: AttributeKey<String> =
        AttributeKey.stringKey("kusto.advisor.suggestion_id")

    /** Human-readable suggestion message. */
    val SUGGESTION_MESSAGE: AttributeKey<String> =
        AttributeKey.stringKey("kusto.advisor.suggestion_message")

    // Constant attribute values
    const val KIND_STREAMING = "streaming"
    const val KIND_QUEUED = "queued"
    const val CLIENT_MANAGED_STREAMING = "managed_streaming"
    const val SHAPE_SINGLE = "single"
    const val SHAPE_MULTI = "multi"
    const val SOURCE_FILE = "file"
    const val SOURCE_STREAM = "stream"
    const val SOURCE_BLOB = "blob"
    const val OUTCOME_SUCCESS = "success"
    const val OUTCOME_FAILURE = "failure"
    const val OUTCOME_CANCELLED = "cancelled"
}
