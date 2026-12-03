// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.builders

import com.microsoft.azure.kusto.ingest.v2.IngestClientBase
import com.microsoft.azure.kusto.ingest.v2.client.ManagedStreamingIngestClient
import com.microsoft.azure.kusto.ingest.v2.client.policy.DefaultManagedStreamingPolicy.Companion.DEFAULT_MANAGED_STREAMING_POLICY
import com.microsoft.azure.kusto.ingest.v2.client.policy.ManagedStreamingPolicy
import com.microsoft.azure.kusto.ingest.v2.common.DefaultConfigurationCache
import com.microsoft.azure.kusto.ingest.v2.common.models.ClientDetails
import com.microsoft.azure.kusto.ingest.v2.uploader.IUploader

class ManagedStreamingIngestClientBuilder
private constructor(private val dmUrl: String) :
    BaseIngestClientBuilder<ManagedStreamingIngestClientBuilder>() {

    init {
        clusterUriForTelemetry = dmUrl
    }

    override fun self(): ManagedStreamingIngestClientBuilder = this

    private var managedStreamingPolicy: ManagedStreamingPolicy? = null

    companion object {
        @JvmStatic
        fun create(dmUrl: String): ManagedStreamingIngestClientBuilder {
            require(dmUrl.isNotBlank()) { "Data Ingestion URI cannot be blank" }
            return ManagedStreamingIngestClientBuilder(
                IngestClientBase.getIngestionEndpoint(dmUrl) ?: dmUrl,
            )
        }
    }

    fun withUploader(
        uploader: IUploader,
        closeUploader: Boolean,
    ): ManagedStreamingIngestClientBuilder {
        this.uploader = uploader
        this.closeUploader = closeUploader
        return this
    }

    fun withManagedStreamingIngestPolicy(
        managedStreamingPolicy: ManagedStreamingPolicy,
    ): ManagedStreamingIngestClientBuilder {
        this.managedStreamingPolicy = managedStreamingPolicy
        return this
    }

    fun build(): ManagedStreamingIngestClient {
        requireNotNull(tokenCredential) {
            "Authentication is required. Call withAuthentication() before build()"
        }
        val effectiveClientDetails =
            clientDetails ?: ClientDetails.createDefault()
        val effectiveConfiguration =
            configuration
                ?: DefaultConfigurationCache(
                    dmUrl = this.dmUrl,
                    tokenCredential = this.tokenCredential,
                    skipSecurityChecks = this.skipSecurityChecks,
                    clientDetails = effectiveClientDetails,
                    s2sTokenProvider = this.s2sTokenProvider,
                    s2sFabricPrivateLinkAccessContext =
                    this.s2sFabricPrivateLinkAccessContext,
                )

        val effectiveUploader =
            uploader
                ?: createDefaultUploader(
                    configuration = effectiveConfiguration,
                    ignoreFileSize = this.ignoreFileSize,
                    maxConcurrency = this.maxConcurrency,
                    maxDataSize = this.maxDataSize,
                )

        val effectiveManagedStreamingPolicy =
            managedStreamingPolicy ?: DEFAULT_MANAGED_STREAMING_POLICY

        // Resolve telemetry once at the outer level — both inner clients share
        // the same IngestTelemetry instance so we don't double-export, and
        // only the outer client owns the lifecycle.
        val resolved = resolveTelemetry()

        val queuedIngestClient =
            QueuedIngestClientBuilder.create(this.dmUrl)
                .withConfiguration(effectiveConfiguration)
                .withClientDetails(
                    effectiveClientDetails
                        .effectiveApplicationForTracing,
                    effectiveClientDetails
                        .effectiveClientVersionForTracing,
                    effectiveClientDetails
                        .effectiveUserNameForTracing,
                )
                .withAuthentication(this.tokenCredential!!)
                .withUploader(effectiveUploader, closeUploader)
                .withSharedTelemetry(
                    resolved.telemetry,
                    resolved.advisor,
                )
                .apply {
                    s2sTokenProvider?.let { provider ->
                        s2sFabricPrivateLinkAccessContext?.let { context,
                            ->
                            withFabricPrivateLink(provider, context)
                        }
                    }
                    if (skipSecurityChecks) {
                        skipSecurityChecks()
                    }
                }
                .build()

        val streamingIngestClient =
            StreamingIngestClientBuilder.create(this.dmUrl)
                .withClientDetails(
                    effectiveClientDetails
                        .effectiveApplicationForTracing,
                    effectiveClientDetails
                        .effectiveClientVersionForTracing,
                    effectiveClientDetails
                        .effectiveUserNameForTracing,
                )
                .withAuthentication(this.tokenCredential!!)
                .withSharedTelemetry(
                    resolved.telemetry,
                    resolved.advisor,
                )
                .apply {
                    s2sTokenProvider?.let { provider ->
                        s2sFabricPrivateLinkAccessContext?.let { context,
                            ->
                            withFabricPrivateLink(provider, context)
                        }
                    }
                    if (skipSecurityChecks) {
                        skipSecurityChecks()
                    }
                }
                .build()

        return ManagedStreamingIngestClient(
            streamingIngestClient,
            queuedIngestClient,
            effectiveManagedStreamingPolicy,
            telemetry = resolved.telemetry,
            advisor = resolved.advisor,
            ownsTelemetry = resolved.owns,
        )
    }
}
