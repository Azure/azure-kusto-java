// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.common.auth

import com.azure.core.credential.AccessToken
import com.azure.core.credential.TokenCredential
import com.azure.core.credential.TokenRequestContext
import reactor.core.publisher.Mono
import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.util.Base64
import java.util.function.Supplier

/**
 * A [TokenCredential] backed by a caller-supplied provider of raw bearer token
 * strings.
 *
 * This exists for hosts that can only hand out already-minted, fixed-audience
 * access tokens rather than a scope-aware credential — most notably **Fabric /
 * Synapse Spark notebooks**, where
 * `mssparkutils.credentials.getToken("storage")` (or `"kusto"`) returns a
 * string for a single audience and the running code is untrusted, so no
 * reusable secret/certificate may be exposed.
 *
 * Unlike a normal [TokenCredential], the requested [TokenRequestContext] scopes
 * are intentionally ignored: the provider already knows which audience it mints
 * for. The provider is invoked on every token request so the host's own caching
 * and refresh (e.g. `mssparkutils`) remains the source of truth.
 *
 * Typical two-credential use from a notebook/connector under Fabric Private
 * Link:
 * - configuration + ingest control calls use a **Kusto-audience** provider, and
 * - the OneLake/storage upload uses a **storage-audience** provider.
 *
 * ```java
 * StringTokenCredential kustoCred =
 *     new StringTokenCredential(() -> getToken("kusto"));
 * StringTokenCredential storageCred =
 *     new StringTokenCredential(() -> getToken("storage"));
 * ```
 *
 * @property tokenProvider supplier returning a current bearer token string; it
 *   is called once per token request and must be safe to invoke repeatedly.
 */
class StringTokenCredential(private val tokenProvider: Supplier<String>) :
    TokenCredential {

    override fun getToken(request: TokenRequestContext): Mono<AccessToken> =
        Mono.fromSupplier {
            val token = tokenProvider.get()
            require(!token.isNullOrBlank()) {
                "Token provider returned a null or blank token"
            }
            AccessToken(token, expiryOf(token))
        }

    /**
     * Best-effort extraction of the JWT `exp` claim so the Azure pipeline can
     * cache the token until it actually expires. Falls back to a short validity
     * window when the token is not a parseable JWT, which simply causes the
     * provider to be consulted again sooner.
     */
    private fun expiryOf(token: String): OffsetDateTime {
        return try {
            val parts = token.split(".")
            if (parts.size < 2) return fallbackExpiry()
            val payload =
                String(
                    Base64.getUrlDecoder().decode(padBase64(parts[1])),
                    Charsets.UTF_8,
                )
            val match = EXP_REGEX.find(payload) ?: return fallbackExpiry()
            val epochSeconds = match.groupValues[1].toLong()
            OffsetDateTime.ofInstant(
                Instant.ofEpochSecond(epochSeconds),
                ZoneOffset.UTC,
            )
        } catch (_: Exception) {
            fallbackExpiry()
        }
    }

    private fun fallbackExpiry(): OffsetDateTime =
        OffsetDateTime.now(ZoneOffset.UTC)
            .plusMinutes(FALLBACK_VALIDITY_MINUTES)

    private fun padBase64(value: String): String {
        val remainder = value.length % 4
        return if (remainder == 0) value else value + "=".repeat(4 - remainder)
    }

    companion object {
        private const val FALLBACK_VALIDITY_MINUTES = 5L
        private val EXP_REGEX = Regex("\"exp\"\\s*:\\s*(\\d+)")
    }
}
