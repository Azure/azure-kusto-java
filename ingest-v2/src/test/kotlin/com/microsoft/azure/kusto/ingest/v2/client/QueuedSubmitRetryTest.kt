// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.client

import com.azure.core.credential.TokenCredential
import com.azure.core.exception.ClientAuthenticationException
import com.microsoft.azure.kusto.ingest.v2.KustoBaseApiClient
import com.microsoft.azure.kusto.ingest.v2.apis.DefaultApi
import com.microsoft.azure.kusto.ingest.v2.common.ConfigurationCache
import com.microsoft.azure.kusto.ingest.v2.common.IngestRetryPolicy
import com.microsoft.azure.kusto.ingest.v2.common.SimpleRetryPolicy
import com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestException
import com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestOutcomeUnknownException
import com.microsoft.azure.kusto.ingest.v2.common.models.ClientDetails
import com.microsoft.azure.kusto.ingest.v2.common.models.S2SToken
import com.microsoft.azure.kusto.ingest.v2.common.serialization.OffsetDateTimeSerializer
import com.microsoft.azure.kusto.ingest.v2.models.Format
import com.microsoft.azure.kusto.ingest.v2.source.BlobSource
import io.ktor.client.engine.HttpClientEngineBase
import io.ktor.client.engine.HttpClientEngineConfig
import io.ktor.client.engine.callContext
import io.ktor.client.network.sockets.ConnectTimeoutException
import io.ktor.client.plugins.HttpRequestTimeoutException
import io.ktor.client.plugins.HttpTimeoutCapability
import io.ktor.client.plugins.contentnegotiation.ContentNegotiation
import io.ktor.client.request.HttpRequestData
import io.ktor.client.request.HttpResponseData
import io.ktor.http.HeadersBuilder
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpProtocolVersion
import io.ktor.http.HttpStatusCode
import io.ktor.http.content.OutgoingContent
import io.ktor.http.content.TextContent
import io.ktor.serialization.kotlinx.json.json
import io.ktor.util.date.GMTDate
import io.ktor.utils.io.ByteReadChannel
import io.ktor.utils.io.InternalAPI
import io.mockk.coEvery
import io.mockk.mockk
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.modules.SerializersModule
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import reactor.core.publisher.Mono
import java.io.IOException
import java.io.UncheckedIOException
import java.net.ConnectException
import java.net.SocketTimeoutException
import java.net.UnknownHostException
import java.net.http.HttpConnectTimeoutException
import java.net.http.HttpTimeoutException
import java.nio.channels.UnresolvedAddressException
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZoneOffset

class QueuedSubmitRetryTest {

    private sealed class Reply {
        class Http(
            val status: HttpStatusCode,
            val body: String = "",
            val retryAfter: String? = null,
            val wwwAuthenticate: String? = null,
        ) : Reply()

        class Fail(val error: Exception) : Reply()
    }

    private val accepted =
        Reply.Http(HttpStatusCode.OK, """{"ingestionOperationId":"op-1"}""")

    private fun kustoError(
        status: HttpStatusCode,
        permanent: Boolean,
        retryAfter: String? = null,
    ) =
        Reply.Http(
            status,
            """{"error":{"code":"Err","message":"m","@type":"T",""" +
                """"@message":"details","@permanent":$permanent}}""",
            retryAfter,
        )

    /** Plays back one reply per request and records each request body. */
    private class ScriptedEngine(private val replies: List<Reply>) :
        HttpClientEngineBase("scripted") {
        val requestBodies = mutableListOf<String>()
        val requestTimesNanos = mutableListOf<Long>()
        override val config = HttpClientEngineConfig()
        override val supportedCapabilities = setOf(HttpTimeoutCapability)

        @OptIn(InternalAPI::class)
        override suspend fun execute(data: HttpRequestData): HttpResponseData {
            requestTimesNanos += System.nanoTime()
            requestBodies +=
                when (val body = data.body) {
                    is TextContent -> body.text
                    is OutgoingContent.ByteArrayContent ->
                        String(body.bytes())
                    else -> ""
                }
            when (val reply = replies[requestBodies.size - 1]) {
                is Reply.Fail -> throw reply.error
                is Reply.Http -> {
                    val headers =
                        HeadersBuilder()
                            .apply {
                                append(
                                    HttpHeaders.ContentType,
                                    "application/json",
                                )
                                reply.retryAfter?.let {
                                    append(HttpHeaders.RetryAfter, it)
                                }
                                reply.wwwAuthenticate?.let {
                                    append(
                                        HttpHeaders.WWWAuthenticate,
                                        it,
                                    )
                                }
                            }
                            .build()
                    return HttpResponseData(
                        reply.status,
                        GMTDate(),
                        headers,
                        HttpProtocolVersion.HTTP_1_1,
                        ByteReadChannel(reply.body),
                        callContext(),
                    )
                }
            }
        }
    }

    private fun ScriptedEngine.timeFromFirstToLastRequest(): Duration =
        Duration.ofNanos(
            requestTimesNanos.last() - requestTimesNanos.first(),
        )

    private fun submit(
        vararg replies: Reply,
        credential: TokenCredential? = null,
        policy: IngestRetryPolicy = SimpleRetryPolicy(Duration.ZERO, 2),
        s2sToken: (suspend () -> S2SToken)? = null,
    ): Pair<ScriptedEngine, Result<String?>> {
        val engine = ScriptedEngine(replies.toList())
        val fakeApi =
            DefaultApi(
                baseUrl = "https://ingest-test.kusto.windows.net",
                httpClientEngine = engine,
                httpClientConfig = {
                    it.install(ContentNegotiation) {
                        json(
                            Json {
                                ignoreUnknownKeys = true
                                serializersModule =
                                    SerializersModule {
                                        contextual(
                                            OffsetDateTime::class,
                                            OffsetDateTimeSerializer,
                                        )
                                    }
                            },
                        )
                    }
                },
            )
        val apiClient =
            object :
                KustoBaseApiClient(
                    dmUrl = "https://ingest-test.kusto.windows.net",
                    tokenCredential = credential ?: mockk(),
                    skipSecurityChecks = true,
                    clientDetails = ClientDetails.createDefault(),
                    s2sTokenProvider = s2sToken,
                ) {
                // With a credential, use the real client setup (auth plugins).
                override val api =
                    if (credential == null) {
                        fakeApi
                    } else {
                        DefaultApi(
                            baseUrl = dmUrl,
                            httpClientEngine = engine,
                            httpClientConfig = setupConfig,
                        )
                    }
            }
        val configuration = mockk<ConfigurationCache>()
        coEvery { configuration.getConfiguration() } throws
            IllegalStateException("use defaults")
        val client =
            QueuedIngestClient(
                apiClient = apiClient,
                cachedConfiguration = configuration,
                uploader = mockk(relaxed = true),
                submitRetryPolicy = policy,
            )
        val result = runCatching {
            runBlocking {
                client.ingestAsync(
                    "db",
                    "tbl",
                    listOf(
                        BlobSource(
                            "https://acc.blob.core.windows.net/c/b.csv",
                            format = Format.csv,
                        ),
                    ),
                    null,
                )
                    .ingestResponse
                    .ingestionOperationId
            }
        }
        return engine to result
    }

    @Test
    fun `transient service error is retried with the same request`() {
        val (engine, result) =
            submit(
                kustoError(
                    HttpStatusCode.ServiceUnavailable,
                    permanent = false,
                ),
                accepted,
            )

        assertEquals("op-1", result.getOrThrow())
        assertEquals(2, engine.requestBodies.size)
        assertEquals(engine.requestBodies[0], engine.requestBodies[1])
    }

    @Test
    fun `throttling and refused connections are retried`() {
        val (engine, result) =
            submit(
                Reply.Http(
                    HttpStatusCode.TooManyRequests,
                    retryAfter = "0",
                ),
                Reply.Fail(ConnectException("Connection refused")),
                accepted,
            )

        assertEquals("op-1", result.getOrThrow())
        assertEquals(3, engine.requestBodies.size)
    }

    @Test
    fun `retries stop when the policy is exhausted`() {
        val transient =
            kustoError(HttpStatusCode.ServiceUnavailable, permanent = false)
        val (engine, result) = submit(transient, transient, transient, accepted)

        val error = result.exceptionOrNull() as IngestException
        assertEquals(3, engine.requestBodies.size)
        assertEquals(false, error.isPermanent)
    }

    @Test
    fun `permanent service error is not retried`() {
        val (engine, result) =
            submit(
                kustoError(HttpStatusCode.BadRequest, permanent = true),
                accepted,
            )

        val error = result.exceptionOrNull() as IngestException
        assertEquals(1, engine.requestBodies.size)
        assertEquals(true, error.isPermanent)
        assertTrue(error.message.contains("details"), error.message)
    }

    @Test
    fun `failures that may have reached the service are not retried`() {
        val unknownOutcomes =
            listOf(
                // Timed out after sending: the DM may have queued it.
                Reply.Fail(SocketTimeoutException("Read timed out")),
                // The same failure wrapped in a non-IO exception.
                Reply.Fail(
                    UncheckedIOException(
                        SocketTimeoutException("Read timed out"),
                    ),
                ),
                // Wrapped many times over.
                Reply.Fail(
                    (1..12).fold<Int, Exception>(
                        SocketTimeoutException("Read timed out"),
                    ) { cause, _ ->
                        RuntimeException(cause)
                    },
                ),
                // Gateway error without the service's transient flag.
                Reply.Http(HttpStatusCode.BadGateway, "bad gateway"),
            )
        for (case in unknownOutcomes) {
            val (engine, result) = submit(case, accepted)

            assertEquals(1, engine.requestBodies.size)
            val error = result.exceptionOrNull()
            assertTrue(error is IngestOutcomeUnknownException, "$error")
            assertEquals(true, (error as IngestException).isPermanent)
        }

        // Asked to wait longer than the SDK is willing to: not accepted, so
        // the caller may retry later.
        val (engine, result) =
            submit(
                Reply.Http(
                    HttpStatusCode.TooManyRequests,
                    retryAfter = "3600",
                ),
                accepted,
            )
        assertEquals(1, engine.requestBodies.size)
        val error = result.exceptionOrNull() as IngestException
        assertFalse(error is IngestOutcomeUnknownException)
        assertEquals(false, error.isPermanent)
    }

    @Test
    fun `token fetch failures are thrown unchanged and not retried`() {
        // A token error wrapping a timeout is not an unknown outcome, and
        // one wrapping a refused connection is not retried here.
        for (
        tokenCause in
        listOf(
            SocketTimeoutException("Read timed out"),
            ConnectException("Connection refused"),
        )
        ) {
            val tokenError =
                ClientAuthenticationException(
                    "token request failed",
                    null,
                    tokenCause,
                )

            // Bearer token: the DM answers 401, then the token refresh fails.
            val (bearerEngine, bearer) =
                submit(
                    Reply.Http(
                        HttpStatusCode.Unauthorized,
                        wwwAuthenticate = "Bearer",
                    ),
                    accepted,
                    credential =
                    TokenCredential { Mono.error(tokenError) },
                )
            assertEquals(1, bearerEngine.requestBodies.size, "$tokenCause")
            val bearerError = bearer.exceptionOrNull()
            assertTrue(
                bearerError is ClientAuthenticationException,
                "$bearerError",
            )

            // S2S token: fails before any request is sent.
            var s2sCalls = 0
            val (s2sEngine, s2s) =
                submit(
                    accepted,
                    credential = TokenCredential { Mono.empty() },
                    s2sToken = {
                        s2sCalls++
                        throw tokenError
                    },
                )
            assertEquals(0, s2sEngine.requestBodies.size)
            assertEquals(1, s2sCalls, "$tokenCause")
            val s2sError = s2s.exceptionOrNull()
            assertTrue(s2sError is ClientAuthenticationException, "$s2sError")
        }

        val failingCredential = TokenCredential {
            Mono.error(
                ClientAuthenticationException(
                    "token request timed out",
                    null,
                    SocketTimeoutException("Read timed out"),
                ),
            )
        }
        // A nested call that failed to get a token and recovered does not
        // hide a lost response on the submit itself.
        val nestedEngine =
            ScriptedEngine(
                listOf(
                    Reply.Http(
                        HttpStatusCode.Unauthorized,
                        wwwAuthenticate = "Bearer",
                    ),
                ),
            )
        val nested =
            object :
                KustoBaseApiClient(
                    dmUrl = "https://ingest-test.kusto.windows.net",
                    tokenCredential = failingCredential,
                    skipSecurityChecks = true,
                    clientDetails = ClientDetails.createDefault(),
                ) {
                override val api =
                    DefaultApi(
                        baseUrl = dmUrl,
                        httpClientEngine = nestedEngine,
                        httpClientConfig = setupConfig,
                    )
            }
        val (_, recovered) =
            submit(
                Reply.Fail(SocketTimeoutException("Read timed out")),
                credential = TokenCredential { Mono.empty() },
                s2sToken = {
                    runCatching { nested.api.getIngestConfiguration() }
                    S2SToken("Bearer", "cached")
                },
            )
        assertEquals(1, nestedEngine.requestBodies.size)
        val recoveredError = recovered.exceptionOrNull()
        assertTrue(
            recoveredError is IngestOutcomeUnknownException,
            "$recoveredError",
        )
    }

    @Test
    fun `connection failure message does not blame the DM`() {
        val refused =
            Reply.Fail(
                ConnectException(
                    "Connection refused: https://a.blob.core.windows.net/c/b?sig=secret",
                ),
            )
        val (engine, result) = submit(refused, refused, refused)

        assertEquals(3, engine.requestBodies.size)
        val error = result.exceptionOrNull() as IngestException
        assertEquals(false, error.isPermanent)
        assertTrue(error.message.contains("Connection refused"), error.message)
        assertFalse(error.message.contains("ingest-test"), error.message)
        // The message embeds the transport error; its SAS is removed.
        assertFalse(error.message.contains("secret"), error.message)
    }

    @Test
    fun `timeout after sending reports an unknown outcome`() {
        val (_, result) =
            submit(Reply.Fail(SocketTimeoutException("Read timed out")))

        val message = result.exceptionOrNull()!!.message!!
        assertTrue(message.contains("outcome is unknown"), message)
        assertTrue(message.endsWith("OperationId $UNKNOWN_OPERATION_ID"))
    }

    @Test
    fun `unmarked gateway error reports an unknown outcome even with a JSON body`() {
        val (engine, result) =
            submit(Reply.Http(HttpStatusCode.BadGateway, "{}"), accepted)

        assertEquals(1, engine.requestBodies.size)
        val message = result.exceptionOrNull()!!.message!!
        assertTrue(message.contains("ingest the data twice"), message)
        assertTrue(message.endsWith("OperationId $UNKNOWN_OPERATION_ID"))

        // A returned operation id is kept so the caller can check it.
        val (_, withId) =
            submit(
                Reply.Http(
                    HttpStatusCode.ServiceUnavailable,
                    """{"ingestionOperationId":"op-9"}""",
                ),
            )
        val idMessage = withId.exceptionOrNull()!!.message!!
        assertTrue(idMessage.contains("ingest the data twice"), idMessage)
        assertTrue(idMessage.endsWith("OperationId op-9"), idMessage)

        // A blank operation id is the same as none.
        val (_, blankId) =
            submit(
                Reply.Http(
                    HttpStatusCode.ServiceUnavailable,
                    """{"ingestionOperationId":"  "}""",
                ),
            )
        val blankMessage = blankId.exceptionOrNull()!!.message!!
        assertTrue(
            blankMessage.endsWith("OperationId $UNKNOWN_OPERATION_ID"),
            blankMessage,
        )
    }

    @Test
    fun `404 follows the service flag and keeps the endpoint hint otherwise`() {
        val (retried, retriedResult) =
            submit(
                kustoError(HttpStatusCode.NotFound, permanent = false),
                accepted,
            )
        assertEquals("op-1", retriedResult.getOrThrow())
        assertEquals(2, retried.requestBodies.size)

        val (_, permanentResult) =
            submit(
                kustoError(HttpStatusCode.NotFound, permanent = true),
                accepted,
            )
        val permanent = permanentResult.exceptionOrNull() as IngestException
        assertEquals(true, permanent.isPermanent)
        assertTrue(permanent.message.contains("details"), permanent.message)

        val (bareEngine, bareResult) =
            submit(Reply.Http(HttpStatusCode.NotFound), accepted)
        val bare = bareResult.exceptionOrNull() as IngestException
        assertTrue(bare.message.contains("not found"), bare.message)
        assertEquals(404, bare.failureCode)
        assertEquals(true, bare.isPermanent)
        assertEquals(1, bareEngine.requestBodies.size)
    }

    @Test
    fun `only failures before the request was sent count as not connected`() {
        val notConnected =
            listOf(
                ConnectException("refused"),
                UnknownHostException("no such host"),
                UnresolvedAddressException(),
                HttpConnectTimeoutException("connect timed out"),
                ConnectTimeoutException("connect timed out"),
            )
        for (e in notConnected) {
            assertTrue(isConnectionNotEstablished(e), e.toString())
            assertTrue(
                isConnectionNotEstablished(
                    RuntimeException(IOException("wrapped", e)),
                ),
                "wrapped $e",
            )
        }

        // The request may already have reached the service.
        val mayHaveBeenSent =
            listOf(
                SocketTimeoutException("Read timed out"),
                HttpTimeoutException("request timed out"),
                HttpRequestTimeoutException("https://dm", 60_000),
                IOException("connection reset"),
            )
        for (e in mayHaveBeenSent) {
            assertFalse(isConnectionNotEstablished(e), e.toString())
            assertFalse(
                isConnectionNotEstablished(
                    RuntimeException(IOException("wrapped", e)),
                ),
                "wrapped $e",
            )
        }
    }

    @Test
    fun `retry waits for Retry-After when longer than the policy interval`() {
        val (engine, result) =
            submit(
                Reply.Http(
                    HttpStatusCode.TooManyRequests,
                    retryAfter = "1",
                ),
                accepted,
            )
        val elapsed = engine.timeFromFirstToLastRequest()

        assertEquals("op-1", result.getOrThrow())
        assertEquals(2, engine.requestBodies.size)
        assertTrue(elapsed >= Duration.ofSeconds(1), "waited $elapsed")
    }

    @Test
    fun `jitter is added only for the default retry policy`() {
        val custom = SimpleRetryPolicy(Duration.ofMillis(1), 4)
        val tenSeconds = Duration.ofSeconds(10)
        val defaultWaits =
            List(50) {
                queuedSubmitWaitMs(
                    DEFAULT_QUEUED_SUBMIT_RETRY_POLICY,
                    tenSeconds,
                    null,
                )
            }

        repeat(50) {
            assertEquals(
                1,
                queuedSubmitWaitMs(custom, custom.intervalDuration, null),
            )
        }
        assertEquals(
            2000,
            queuedSubmitWaitMs(
                custom,
                custom.intervalDuration,
                Duration.ofSeconds(2),
            ),
        )
        assertTrue(
            defaultWaits.all { it in 10_000 until 11_000 },
            "$defaultWaits",
        )
        assertTrue(defaultWaits.any { it > 10_000 }, "$defaultWaits")
    }

    @Test
    fun `Retry-After accepts seconds and HTTP dates`() {
        val clock =
            Clock.fixed(
                Instant.parse("2026-01-01T00:00:00Z"),
                ZoneOffset.UTC,
            )

        assertEquals(
            Duration.ofSeconds(7),
            parseRetryAfter(mapOf("retry-after" to listOf("7")), clock),
        )
        for (
        date in
        listOf(
            "Thu, 01 Jan 2026 00:00:30 GMT",
            "Thursday, 01-Jan-26 00:00:30 GMT",
            "Thu Jan  1 00:00:30 2026",
        )
        ) {
            assertEquals(
                Duration.ofSeconds(30),
                parseRetryAfter(
                    mapOf("Retry-After" to listOf(date)),
                    clock,
                ),
                date,
            )
        }
        assertEquals(
            Duration.ofSeconds(Long.MAX_VALUE),
            parseRetryAfter(
                mapOf("Retry-After" to listOf("99999999999999999999")),
                clock,
            ),
        )
        assertEquals(
            null,
            parseRetryAfter(mapOf("Retry-After" to listOf("soon")), clock),
        )
    }
}
