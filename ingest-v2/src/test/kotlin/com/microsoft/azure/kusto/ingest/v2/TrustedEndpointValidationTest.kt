// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2

import com.azure.core.credential.AccessToken
import com.azure.core.credential.TokenCredential
import com.azure.core.credential.TokenRequestContext
import com.microsoft.azure.kusto.ingest.v2.apis.DefaultApi
import com.microsoft.azure.kusto.ingest.v2.auth.endpoints.KustoTrustedEndpoints
import com.microsoft.azure.kusto.ingest.v2.auth.endpoints.MatchRule
import com.microsoft.azure.kusto.ingest.v2.builders.QueuedIngestClientBuilder
import com.microsoft.azure.kusto.ingest.v2.builders.StreamingIngestClientBuilder
import com.microsoft.azure.kusto.ingest.v2.common.models.ClientDetails
import com.microsoft.azure.kusto.ingest.v2.exceptions.KustoClientInvalidConnectionStringException
import io.ktor.client.engine.HttpClientEngineBase
import io.ktor.client.engine.HttpClientEngineConfig
import io.ktor.client.engine.callContext
import io.ktor.client.plugins.HttpTimeoutCapability
import io.ktor.client.request.HttpRequestData
import io.ktor.client.request.HttpResponseData
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpProtocolVersion
import io.ktor.http.HttpStatusCode
import io.ktor.http.headersOf
import io.ktor.util.date.GMTDate
import io.ktor.utils.io.ByteReadChannel
import io.ktor.utils.io.InternalAPI
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertDoesNotThrow
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import reactor.core.publisher.Mono
import java.time.OffsetDateTime
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.assertTrue

/**
 * Tests for endpoint validation functionality in ingest-v2.
 *
 * These tests verify that:
 * 1. Adhoc/untrusted Kusto endpoints are blocked by default
 * 2. The skipSecurityChecks() method allows untrusted endpoints
 * 3. Trusted Kusto endpoints are allowed by default
 *
 * The validation is now implemented natively in ingest-v2 using:
 * - WellKnownKustoEndpoints.json (copied from data module during build)
 * - KustoTrustedEndpoints object for validation logic
 * - KustoClientInvalidConnectionStringException for untrusted endpoints
 *
 * Note: This test class uses SAME_THREAD execution mode to prevent race
 * conditions when modifying the global enableWellKnownKustoEndpointsValidation
 * flag.
 */
@Execution(ExecutionMode.SAME_THREAD)
class TrustedEndpointValidationTest {

    // Mock token credential for testing
    private val mockTokenCredential =
        TokenCredential { _: TokenRequestContext ->
            Mono.just(
                AccessToken(
                    "mock-token",
                    OffsetDateTime.now().plusHours(1),
                ),
            )
        }

    // Example of an adhoc/untrusted endpoint
    private val untrustedEndpoint =
        "https://my-random-adhoc-cluster.example.com"

    // Example of a trusted Kusto endpoint (public cloud)
    private val trustedEndpoint = "https://mycluster.kusto.windows.net"

    // Store original validation state to restore after tests
    private var originalValidationState: Boolean = true

    @BeforeEach
    fun setUp() {
        // Save original state and ensure validation is enabled
        originalValidationState =
            KustoTrustedEndpoints.enableWellKnownKustoEndpointsValidation
        KustoTrustedEndpoints.enableWellKnownKustoEndpointsValidation = true
    }

    @AfterEach
    fun tearDown() {
        // Restore original validation state
        KustoTrustedEndpoints.enableWellKnownKustoEndpointsValidation =
            originalValidationState
    }

    // ============================================================================
    // UNTRUSTED ENDPOINT TESTS - Should throw exception
    // ============================================================================

    @Test
    @DisplayName(
        "StreamingIngestClient: Untrusted endpoint throws exception without skipSecurityChecks",
    )
    fun `streaming client - untrusted endpoint throws without skip security checks`() {
        val exception =
            assertThrows<KustoClientInvalidConnectionStringException> {
                StreamingIngestClientBuilder.create(untrustedEndpoint)
                    .withAuthentication(mockTokenCredential)
                    // Note: NOT calling skipSecurityChecks()
                    .build()
            }

        assertTrue(
            exception.message?.contains("not trusted") == true ||
                exception.message?.contains("kustotrustedendpoints") ==
                true,
            "Exception should indicate endpoint is not trusted. Actual: ${exception.message}",
        )
    }

    @Test
    @DisplayName(
        "QueuedIngestClient: Untrusted endpoint throws exception without skipSecurityChecks",
    )
    fun `queued client - untrusted endpoint throws without skip security checks`() {
        val exception =
            assertThrows<KustoClientInvalidConnectionStringException> {
                QueuedIngestClientBuilder.create(untrustedEndpoint)
                    .withAuthentication(mockTokenCredential)
                    // Note: NOT calling skipSecurityChecks()
                    .build()
            }

        assertTrue(
            exception.message?.contains("not trusted") == true ||
                exception.message?.contains("kustotrustedendpoints") ==
                true,
            "Exception should indicate endpoint is not trusted. Actual: ${exception.message}",
        )
    }

    // ============================================================================
    // SKIP SECURITY CHECKS TESTS - Should work with the flag
    // ============================================================================

    @Test
    @DisplayName(
        "StreamingIngestClient: Untrusted endpoint works with skipSecurityChecks",
    )
    fun `streaming client - untrusted endpoint works with skip security checks`() {
        assertDoesNotThrow {
            StreamingIngestClientBuilder.create(untrustedEndpoint)
                .withAuthentication(mockTokenCredential)
                .skipSecurityChecks()
                .build()
        }
    }

    @Test
    fun `skip security checks accepts an untrusted underscore hostname`() {
        val endpoint = "https://unknown_x.example.com/a.kusto.windows.net"
        assertTrue(java.net.URI(endpoint).host == null)
        assertDoesNotThrow {
            StreamingIngestClientBuilder.create(endpoint)
                .withAuthentication(mockTokenCredential)
                .skipSecurityChecks()
                .build()
        }
    }

    @Test
    fun `skip security checks still rejects an endpoint without a host`() {
        assertThrows<KustoClientInvalidConnectionStringException> {
            StreamingIngestClientBuilder.create("https:///a.kusto.windows.net")
                .withAuthentication(mockTokenCredential)
                .skipSecurityChecks()
                .build()
        }
    }

    @Test
    fun `configuration client validates constructor endpoint despite overridden properties`() {
        assertThrows<KustoClientInvalidConnectionStringException> {
            ConfigurationClient(
                "https:///a.kusto.windows.net",
                mockTokenCredential,
                true,
                ClientDetails.createDefault(),
            )
        }
    }

    @Test
    fun `user info is rejected even before a trusted host or with skip security checks`() {
        listOf(
            "https://attacker_x.invalid@a_b.kusto.windows.net/",
            "https://user@mycluster.kusto.windows.net",
        )
            .forEach { endpoint ->
                assertThrows<KustoClientInvalidConnectionStringException>(
                    endpoint,
                ) {
                    KustoTrustedEndpoints.validateTrustedEndpoint(endpoint)
                }
                assertThrows<KustoClientInvalidConnectionStringException>(
                    endpoint,
                ) {
                    KustoTrustedEndpoints.validateEndpoint(
                        endpoint,
                        skipSecurityChecks = true,
                    )
                }
            }
    }

    @Test
    fun `bare hostnames are validated by the public trust check`() {
        listOf(
            "mycluster.kusto.windows.net",
            "mycluster.kusto.windows.net:443",
            "localhost:8080",
        )
            .forEach { endpoint ->
                assertDoesNotThrow(endpoint) {
                    KustoTrustedEndpoints.validateTrustedEndpoint(endpoint)
                }
            }
        listOf(
            "unknown.example.com",
            "unknown_x.example.com/a.kusto.windows.net",
            "user@mycluster.kusto.windows.net",
        )
            .forEach { endpoint ->
                assertThrows<KustoClientInvalidConnectionStringException>(
                    endpoint,
                ) {
                    KustoTrustedEndpoints.validateTrustedEndpoint(endpoint)
                }
            }
    }

    @Test
    fun `malformed numeric host is rejected when trust validation is disabled`() {
        KustoTrustedEndpoints.enableWellKnownKustoEndpointsValidation = false
        assertThrows<KustoClientInvalidConnectionStringException> {
            KustoTrustedEndpoints.validateTrustedEndpoint(
                "https://376.568.1564.1564",
            )
        }
    }

    @Test
    @DisplayName(
        "QueuedIngestClient: Untrusted endpoint works with skipSecurityChecks",
    )
    fun `queued client - untrusted endpoint works with skip security checks`() {
        assertDoesNotThrow {
            QueuedIngestClientBuilder.create(untrustedEndpoint)
                .withAuthentication(mockTokenCredential)
                .skipSecurityChecks()
                .build()
        }
    }

    // ============================================================================
    // TRUSTED ENDPOINT TESTS - Should work without skipSecurityChecks
    // ============================================================================

    @Test
    @DisplayName(
        "StreamingIngestClient: Trusted Kusto endpoint works without skipSecurityChecks",
    )
    fun `streaming client - trusted endpoint works without skip security checks`() {
        assertDoesNotThrow {
            StreamingIngestClientBuilder.create(trustedEndpoint)
                .withAuthentication(mockTokenCredential)
                .build()
        }
    }

    @Test
    @DisplayName(
        "QueuedIngestClient: Trusted Kusto endpoint works without skipSecurityChecks",
    )
    fun `queued client - trusted endpoint works without skip security checks`() {
        assertDoesNotThrow {
            QueuedIngestClientBuilder.create(trustedEndpoint)
                .withAuthentication(mockTokenCredential)
                .build()
        }
    }

    // ============================================================================
    // GLOBAL FLAG TESTS
    // ============================================================================

    @Test
    fun `hostless URI is rejected when trust validation is disabled`() {
        KustoTrustedEndpoints.enableWellKnownKustoEndpointsValidation = false
        assertThrows<KustoClientInvalidConnectionStringException> {
            KustoTrustedEndpoints.validateTrustedEndpoint("/relative-endpoint")
        }
        assertDoesNotThrow {
            KustoTrustedEndpoints.validateTrustedEndpoint(
                "http://kusto_emulator:8080",
            )
        }
    }

    @Test
    fun `underscore host can be explicitly trusted`() {
        KustoTrustedEndpoints.addTrustedHosts(
            listOf(MatchRule("kusto_emulator", exact = true)),
            replace = true,
        )
        try {
            assertDoesNotThrow {
                KustoTrustedEndpoints.validateTrustedEndpoint(
                    "http://kusto_emulator:8080",
                )
            }
        } finally {
            KustoTrustedEndpoints.addTrustedHosts(null, replace = true)
        }
    }

    @Test
    @DisplayName("Global validation flag can disable endpoint checks")
    fun `global validation flag disables endpoint checks`() {
        // Disable validation globally
        KustoTrustedEndpoints.enableWellKnownKustoEndpointsValidation = false

        try {
            // Now untrusted endpoints should work even without skipSecurityChecks
            assertDoesNotThrow {
                StreamingIngestClientBuilder.create(untrustedEndpoint)
                    .withAuthentication(mockTokenCredential)
                    .build()
            }
        } finally {
            // Re-enable for other tests
            KustoTrustedEndpoints.enableWellKnownKustoEndpointsValidation = true
        }
    }

    // ============================================================================
    // CLOUD-SPECIFIC ENDPOINT TESTS
    // ============================================================================

    @Test
    @DisplayName("Various cloud-specific endpoints are trusted")
    fun `cloud specific endpoints are trusted`() {
        val trustedEndpoints =
            listOf(
                // Public cloud
                "https://mycluster.kusto.windows.net",
                "https://mycluster.kustodev.windows.net",
                "https://mycluster.kustomfa.windows.net",
                // Fabric
                "https://mycluster.kusto.fabric.microsoft.com",
                // Synapse
                "https://mycluster.kusto.azuresynapse.net",
            )

        trustedEndpoints.forEach { endpoint ->
            assertDoesNotThrow("Endpoint $endpoint should be trusted") {
                StreamingIngestClientBuilder.create(endpoint)
                    .withAuthentication(mockTokenCredential)
                    .build()
            }
        }
    }

    @Test
    @DisplayName("Localhost endpoints are always trusted")
    fun `localhost endpoints are trusted`() {
        val localhostEndpoints =
            listOf(
                "https://localhost:8080",
                "https://127.0.0.1:8080",
                "https://localhost",
            )

        localhostEndpoints.forEach { endpoint ->
            assertDoesNotThrow(
                "Localhost endpoint $endpoint should be trusted",
            ) {
                StreamingIngestClientBuilder.create(endpoint)
                    .withAuthentication(mockTokenCredential)
                    .build()
            }
        }
    }

    // ============================================================================
    // DIRECT API TESTS - Test KustoTrustedEndpoints directly
    // ============================================================================

    @Test
    @DisplayName("KustoTrustedEndpoints.isTrusted returns correct values")
    fun `isTrusted returns correct values`() {
        assertTrue(
            KustoTrustedEndpoints.isTrusted("mycluster.kusto.windows.net"),
            "Public cloud endpoint should be trusted",
        )
        assertTrue(
            KustoTrustedEndpoints.isTrusted(
                "mycluster.kusto.fabric.microsoft.com",
            ),
            "Fabric endpoint should be trusted",
        )
        assertTrue(
            KustoTrustedEndpoints.isTrusted("localhost"),
            "Localhost should be trusted",
        )
        assertTrue(
            !KustoTrustedEndpoints.isTrusted("random.example.com"),
            "Random endpoint should not be trusted",
        )
    }

    @Test
    @DisplayName(
        "KustoTrustedEndpoints.validateTrustedEndpoint throws for untrusted",
    )
    fun `validateTrustedEndpoint throws for untrusted endpoints`() {
        assertThrows<KustoClientInvalidConnectionStringException> {
            KustoTrustedEndpoints.validateTrustedEndpoint(
                "https://evil.example.com",
            )
        }
    }

    @Test
    @DisplayName(
        "validateTrustedEndpoint rejects unparsable hosts with a trusted suffix in the path",
    )
    fun `validateTrustedEndpoint rejects unparsable hosts with trusted suffix in path`() {
        listOf(
            "https://unknown_x.example.com/a.kusto.windows.net",
            "http://unknown_x.example.com:8080/a.kusto.windows.net",
            "https://user@unknown_x.example.com/a.kusto.windows.net",
            "https://localhost_x.example.com/a.kusto.windows.net",
        )
            .forEach { endpoint ->
                assertTrue(
                    java.net.URI(endpoint).host == null,
                    "precondition: host must be unparsable for $endpoint",
                )
                assertThrows<KustoClientInvalidConnectionStringException>(
                    "Endpoint $endpoint should not be trusted",
                ) {
                    KustoTrustedEndpoints.validateTrustedEndpoint(endpoint)
                }
                assertThrows<KustoClientInvalidConnectionStringException>(
                    "Builder should reject $endpoint",
                ) {
                    StreamingIngestClientBuilder.create(endpoint)
                        .withAuthentication(mockTokenCredential)
                        .build()
                }
            }
    }

    @Test
    @DisplayName(
        "KustoTrustedEndpoints.validateTrustedEndpoint passes for trusted",
    )
    fun `validateTrustedEndpoint passes for trusted endpoints`() {
        assertDoesNotThrow {
            KustoTrustedEndpoints.validateTrustedEndpoint(
                "https://mycluster.kusto.windows.net",
            )
        }
    }

    // ============================================================================
    // IN-MEMORY END-TO-END TESTS - fake server records every request
    // ============================================================================

    /**
     * Fake server: answers unauthenticated requests with a bearer challenge and
     * authenticated ones with 200, recording everything it receives.
     */
    private class RecordingEngine : HttpClientEngineBase("recording") {
        val requests = CopyOnWriteArrayList<HttpRequestData>()
        override val config = HttpClientEngineConfig()
        override val supportedCapabilities = setOf(HttpTimeoutCapability)

        @OptIn(InternalAPI::class)
        override suspend fun execute(data: HttpRequestData): HttpResponseData {
            requests += data
            val authorized = data.headers[HttpHeaders.Authorization] != null
            return HttpResponseData(
                if (authorized) {
                    HttpStatusCode.OK
                } else {
                    HttpStatusCode.Unauthorized
                },
                GMTDate(),
                if (authorized) {
                    headersOf(HttpHeaders.ContentType, "application/json")
                } else {
                    headersOf(HttpHeaders.WWWAuthenticate, "Bearer")
                },
                HttpProtocolVersion.HTTP_1_1,
                ByteReadChannel("{}"),
                callContext(),
            )
        }
    }

    private fun countingCredential(tokenRequests: AtomicInteger) =
        TokenCredential { _: TokenRequestContext ->
            tokenRequests.incrementAndGet()
            Mono.just(
                AccessToken(
                    SYNTHETIC_TOKEN,
                    OffsetDateTime.now().plusHours(1),
                ),
            )
        }

    private fun apiClient(
        dmUrl: String,
        engine: RecordingEngine,
        credential: TokenCredential,
    ) =
        object :
            KustoBaseApiClient(
                dmUrl = dmUrl,
                tokenCredential = credential,
                clientDetails = ClientDetails.createDefault(),
            ) {
            override val api =
                DefaultApi(
                    baseUrl = dmUrl,
                    httpClientEngine = engine,
                    httpClientConfig = setupConfig,
                )
        }

    @Test
    @DisplayName("Control: a trusted endpoint receives an authorized request")
    fun `trusted endpoint receives an authorized request`() {
        val engine = RecordingEngine()
        val trustedHost = "ingest-mycluster.kusto.windows.net"
        val client =
            apiClient(
                "https://$trustedHost",
                engine,
                countingCredential(AtomicInteger()),
            )

        runBlocking { client.api.getIngestConfiguration() }

        assertTrue(
            engine.requests.any {
                it.url.host == trustedHost &&
                    it.headers[HttpHeaders.Authorization] ==
                    "Bearer $SYNTHETIC_TOKEN"
            },
            "expected an authorized request to $trustedHost, got ${engine.requests.size} request(s)",
        )
    }

    @Test
    @DisplayName(
        "Unparsable host with a trusted suffix in the path is rejected before any request or token",
    )
    fun `unparsable host sends no requests and acquires no token`() {
        val untrustedHost = "unknown_x.example.com"
        val endpoint = "https://$untrustedHost/a.kusto.windows.net"
        assertTrue(
            java.net.URI(endpoint).host == null,
            "precondition: host must be unparsable",
        )
        val engine = RecordingEngine()
        val tokenRequests = AtomicInteger()

        assertThrows<KustoClientInvalidConnectionStringException> {
            apiClient(endpoint, engine, countingCredential(tokenRequests))
        }

        assertTrue(
            engine.requests.none {
                it.url.toString().contains(untrustedHost) &&
                    it.headers[HttpHeaders.Authorization] != null
            },
            "authorized request sent to $untrustedHost",
        )
        assertTrue(
            engine.requests.isEmpty(),
            "malformed endpoint must not cause any request, got ${engine.requests.size}",
        )
        assertEquals(0, tokenRequests.get(), "no token should be acquired")
    }

    private companion object {
        const val SYNTHETIC_TOKEN = "synthetic-token-not-a-secret"
    }
}
