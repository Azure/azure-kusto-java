// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.builders

import com.azure.core.credential.TokenCredential
import com.microsoft.azure.kusto.ingest.v2.KustoBaseApiClient
import com.microsoft.azure.kusto.ingest.v2.UPLOAD_CONTAINER_MAX_CONCURRENCY
import com.microsoft.azure.kusto.ingest.v2.UPLOAD_CONTAINER_MAX_DATA_SIZE_BYTES
import com.microsoft.azure.kusto.ingest.v2.common.ConfigurationCache
import com.microsoft.azure.kusto.ingest.v2.common.models.ClientDetails
import com.microsoft.azure.kusto.ingest.v2.common.models.S2SToken
import com.microsoft.azure.kusto.ingest.v2.telemetry.IngestTelemetry
import com.microsoft.azure.kusto.ingest.v2.telemetry.IngestionAdvisor
import com.microsoft.azure.kusto.ingest.v2.telemetry.IngestionAdvisorConfig
import com.microsoft.azure.kusto.ingest.v2.telemetry.OwnedTelemetryFactory
import com.microsoft.azure.kusto.ingest.v2.telemetry.TelemetryConfig
import com.microsoft.azure.kusto.ingest.v2.telemetry.TelemetryTables
import com.microsoft.azure.kusto.ingest.v2.uploader.IUploader
import com.microsoft.azure.kusto.ingest.v2.uploader.ManagedUploader
import io.opentelemetry.api.OpenTelemetry

abstract class BaseIngestClientBuilder<T : BaseIngestClientBuilder<T>> {
    protected var tokenCredential: TokenCredential? = null
    protected var skipSecurityChecks: Boolean = false
    protected var clientDetails: ClientDetails? = null

    // Fabric Private Link support
    protected var s2sTokenProvider: (suspend () -> S2SToken)? = null
    protected var s2sFabricPrivateLinkAccessContext: String? = null

    protected var maxConcurrency: Int = UPLOAD_CONTAINER_MAX_CONCURRENCY
    protected var maxDataSize: Long = UPLOAD_CONTAINER_MAX_DATA_SIZE_BYTES
    protected var ignoreFileSize: Boolean = false
    protected var uploader: IUploader? = null
    protected var closeUploader: Boolean = false
    protected var configuration: ConfigurationCache? = null

    // Telemetry: defaults to Disabled (no-op, zero overhead). Resolved into an
    // [IngestTelemetry] instance during build(). Callers can either bring their
    // own [OpenTelemetry] or have the SDK construct one that exports directly
    // into ADX.
    protected var telemetryConfig: TelemetryConfig = TelemetryConfig.Disabled
    protected var advisorConfig: IngestionAdvisorConfig? = null

    // Optional pre-resolved telemetry (used by ManagedStreamingIngestClientBuilder
    // to share a single IngestTelemetry instance with its inner queued/streaming
    // clients, avoiding double export).
    protected var prebuiltTelemetry: IngestTelemetry? = null
    protected var prebuiltAdvisor: IngestionAdvisor? = null
    protected var ownsTelemetry: Boolean = false

    /**
     * Cluster URI captured by subclass builders so the convenience
     * `withTelemetryToKusto(database)` overload can re-use it. Each concrete
     * builder should set this in its `create(...)` factory or constructor.
     */
    protected var clusterUriForTelemetry: String? = null

    protected abstract fun self(): T

    fun withAuthentication(credential: TokenCredential): T {
        this.tokenCredential = credential
        return self()
    }

    fun skipSecurityChecks(): T {
        this.skipSecurityChecks = true
        return self()
    }

    /**
     * Enables a run request to target a cluster with Fabric Private Link
     * enabled.
     *
     * @param s2sTokenProvider A suspend function that provides the S2S
     *   (Service-to-Service) token, indicating that the caller is authorized as
     *   a valid Fabric Private Link client. Returns a Pair of (token, scheme)
     *   e.g., ("token_value", "Bearer") Note: The header format will be
     *   "{scheme} {token}" (scheme first)
     * @param s2sFabricPrivateLinkAccessContext Specifies the scope of the
     *   Fabric Private Link perimeter, such as the entire tenant or a specific
     *   workspace.
     * @return This builder instance for method chaining
     */
    fun withFabricPrivateLink(
        s2sTokenProvider: suspend () -> S2SToken,
        s2sFabricPrivateLinkAccessContext: String,
    ): T {
        require(s2sFabricPrivateLinkAccessContext.isNotBlank()) {
            "s2sFabricPrivateLinkAccessContext must not be blank"
        }
        this.s2sTokenProvider = s2sTokenProvider
        this.s2sFabricPrivateLinkAccessContext =
            s2sFabricPrivateLinkAccessContext
        return self()
    }

    /**
     * Sets the client details for tracing purposes, using defaults for any
     * unprovided fields.
     *
     * @param applicationName The client application name
     * @param version The client application version
     * @param userName The username for tracing (optional). If null, system
     *   default will be used.
     * @return This builder instance for method chaining
     */
    fun withClientDetails(
        applicationName: String,
        version: String,
        userName: String? = null,
    ): T {
        this.clientDetails =
            ClientDetails(
                applicationForTracing = applicationName,
                userNameForTracing = userName,
                clientVersionForTracing = version,
            )
        return self()
    }

    /**
     * Sets the client details with the format for connectors. Example output:
     * "Kusto.MyConnector:{1.0.0}|App.{MyApp}:{0.5.3}|CustomField:{CustomValue}"
     *
     * This method is useful for connectors and frameworks that want to identify
     * themselves in Kusto tracing with additional metadata.
     *
     * @param name Name of the connector (will be prefixed with "Kusto.")
     * @param version Version of the connector
     * @param sendUser Whether to send the username in tracing (default: false)
     * @param overrideUser Override username (used when sendUser is true)
     * @param appName Name of the application (optional, defaults to process
     *   name)
     * @param appVersion Version of the application (optional)
     * @param additionalFields Additional key-value pairs to include in the
     *   connector details
     * @return This builder instance for method chaining
     */
    fun withConnectorClientDetails(
        name: String,
        version: String,
        sendUser: Boolean = false,
        overrideUser: String? = null,
        appName: String? = null,
        appVersion: String? = null,
        additionalFields: Map<String, String>? = null,
    ): T {
        this.clientDetails =
            ClientDetails.fromConnectorDetails(
                name = name,
                version = version,
                sendUser = sendUser,
                overrideUser = overrideUser,
                appName = appName,
                appVersion = appVersion,
                additionalFields = additionalFields,
            )
        return self()
    }

    protected fun createApiClient(
        dmUrl: String,
        tokenCredential: TokenCredential,
        clientDetails: ClientDetails,
        skipSecurityChecks: Boolean,
    ): KustoBaseApiClient {
        return KustoBaseApiClient(
            dmUrl = dmUrl,
            tokenCredential = tokenCredential,
            skipSecurityChecks = skipSecurityChecks,
            clientDetails = clientDetails,
            s2sTokenProvider = s2sTokenProvider,
            s2sFabricPrivateLinkAccessContext =
            s2sFabricPrivateLinkAccessContext,
        )
    }

    protected fun createDefaultUploader(
        configuration: ConfigurationCache,
        ignoreFileSize: Boolean,
        maxConcurrency: Int,
        maxDataSize: Long,
    ): IUploader {
        return ManagedUploader.builder()
            .withConfigurationCache(configuration)
            .withIgnoreSizeLimit(ignoreFileSize)
            .withMaxConcurrency(maxConcurrency)
            .withMaxDataSize(maxDataSize)
            .apply { tokenCredential?.let { withTokenCredential(it) } }
            .build()
    }

    // ── Telemetry configuration ─────────────────────────────────────

    /**
     * Use a caller-supplied [OpenTelemetry] for metrics + tracing. The SDK will
     * never close this instance — the caller owns its lifecycle. Combine with
     * the OTel Java agent or `GlobalOpenTelemetry.get()` to plug into existing
     * observability stacks (Prometheus, App Insights, Datadog, etc.).
     */
    fun withOpenTelemetry(openTelemetry: OpenTelemetry): T {
        this.telemetryConfig = TelemetryConfig.External(openTelemetry)
        return self()
    }

    /**
     * Have the SDK build an internal `OpenTelemetrySdk` that exports metrics
     * and traces directly into Azure Data Explorer using this SDK's own DM
     * path. No external collector required. The SDK shuts the internal provider
     * down when [com.microsoft.azure.kusto.ingest.v2.client.IngestClient.close]
     * is called.
     *
     * Recommendation: use a separate cluster (or at least a separate database)
     * for observability data so an issue with the primary ingestion target does
     * not cascade into telemetry export.
     */
    @JvmOverloads
    fun withTelemetryToKusto(
        clusterUri: String,
        database: String,
        credential: TokenCredential,
        tables: TelemetryTables = TelemetryTables.defaults(),
        metricExportIntervalMs: Long =
            TelemetryConfig.DEFAULT_METRIC_EXPORT_INTERVAL_MS,
    ): T {
        this.telemetryConfig =
            TelemetryConfig.OwnedKusto(
                clusterUri = clusterUri,
                database = database,
                credential = credential,
                tables = tables,
                metricExportIntervalMs = metricExportIntervalMs,
            )
        return self()
    }

    /**
     * Convenience overload: re-uses the cluster URL and credential already
     * configured on this builder, so users don't have to repeat themselves. The
     * telemetry tables (`OTELTraces`, `OTELMetrics`) are written to the
     * supplied [database] on the same cluster the client targets.
     *
     * **Caveat:** this writes telemetry into the same cluster the SDK is
     * ingesting into. For production we recommend the full overload with a
     * dedicated observability cluster so a primary-cluster outage doesn't
     * interrupt telemetry storage used to diagnose it.
     */
    fun withTelemetryToKusto(database: String): T {
        val cred =
            requireNotNull(tokenCredential) {
                "withTelemetryToKusto(database) requires withAuthentication() to be" +
                    " called first. Or pass an explicit credential via the full overload."
            }
        val clusterUri =
            requireNotNull(this.clusterUriForTelemetry) {
                "Builder did not capture a cluster URI; pass it explicitly via" +
                    " withTelemetryToKusto(clusterUri, database, credential)."
            }
        this.telemetryConfig =
            TelemetryConfig.OwnedKusto(
                clusterUri = clusterUri,
                database = database,
                credential = cred,
                tables = TelemetryTables.defaults(),
                metricExportIntervalMs =
                TelemetryConfig
                    .DEFAULT_METRIC_EXPORT_INTERVAL_MS,
            )
        return self()
    }

    /**
     * Enable the [IngestionAdvisor] which inspects a rolling window of
     * operations and emits S1–S8 cost-optimization suggestions via SLF4J + span
     * events + the `kusto.ingest.suggestion.count` counter. Has no effect
     * unless telemetry is also configured (no metric/log target otherwise).
     */
    @JvmOverloads
    fun withAdvisor(
        config: IngestionAdvisorConfig = IngestionAdvisorConfig(),
    ): T {
        this.advisorConfig = config
        return self()
    }

    /**
     * Convenience overload matching the `(enabled, config)` shape used by some
     * callers. When [enabled] is false this is a no-op; advisor is left
     * unconfigured.
     */
    fun withAdvisor(enabled: Boolean, config: IngestionAdvisorConfig): T {
        if (enabled) {
            this.advisorConfig = config
        }
        return self()
    }

    /**
     * Explicitly disable any telemetry that may have been configured earlier on
     * this builder. The default is also disabled — this is for callers that
     * pre-populate builders elsewhere and want to be explicit.
     */
    fun withTelemetryDisabled(): T {
        this.telemetryConfig = TelemetryConfig.Disabled
        this.advisorConfig = null
        return self()
    }

    /**
     * Internal: pre-resolved telemetry passed from a parent builder (used by
     * [ManagedStreamingIngestClientBuilder] to share one [IngestTelemetry] with
     * the inner queued + streaming clients). The receiving builder does NOT own
     * the lifecycle.
     */
    internal fun withSharedTelemetry(
        telemetry: IngestTelemetry?,
        advisor: IngestionAdvisor? = null,
    ): T {
        this.prebuiltTelemetry = telemetry
        this.prebuiltAdvisor = advisor
        this.ownsTelemetry = false
        // Suppress further resolution from telemetryConfig — the parent owns it.
        this.telemetryConfig = TelemetryConfig.Disabled
        return self()
    }

    /**
     * Resolves the configured telemetry into an [IngestTelemetry] instance and
     * an optional [IngestionAdvisor]. Returns the [IngestTelemetry] and a flag
     * indicating whether this builder owns the underlying SDK lifecycle (i.e.
     * must close it on
     * [com.microsoft.azure.kusto.ingest.v2.client.IngestClient.close]).
     */
    protected data class ResolvedTelemetry(
        val telemetry: IngestTelemetry?,
        val advisor: IngestionAdvisor?,
        val owns: Boolean,
    )

    protected fun resolveTelemetry(): ResolvedTelemetry {
        // Caller passed a pre-built shared instance (managed wrapping case).
        prebuiltTelemetry?.let {
            // Re-use the parent advisor if shared, else build one if explicitly
            // configured via withAdvisor() on this child (rare).
            val advisor =
                prebuiltAdvisor
                    ?: advisorConfig?.let { cfg ->
                        IngestionAdvisor(config = cfg, telemetry = it)
                    }
            return ResolvedTelemetry(it, advisor, owns = false)
        }

        return when (val cfg = telemetryConfig) {
            is TelemetryConfig.Disabled -> ResolvedTelemetry(null, null, false)
            is TelemetryConfig.External -> {
                val tel = IngestTelemetry.create(cfg.openTelemetry)
                val advisor =
                    advisorConfig?.let { c ->
                        IngestionAdvisor(config = c, telemetry = tel)
                    }
                ResolvedTelemetry(tel, advisor, owns = false)
            }
            is TelemetryConfig.OwnedKusto -> {
                val tel = OwnedTelemetryFactory.build(cfg)
                val advisor =
                    advisorConfig?.let { c ->
                        IngestionAdvisor(config = c, telemetry = tel)
                    }
                ResolvedTelemetry(tel, advisor, owns = true)
            }
        }
    }
}
