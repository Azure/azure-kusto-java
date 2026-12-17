// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.client

import com.microsoft.azure.kusto.ingest.v2.KustoBaseApiClient
import com.microsoft.azure.kusto.ingest.v2.apis.DefaultApi
import com.microsoft.azure.kusto.ingest.v2.common.ConfigurationCache
import com.microsoft.azure.kusto.ingest.v2.common.SimpleRetryPolicy
import com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestException
import com.microsoft.azure.kusto.ingest.v2.common.models.ClientDetails
import com.microsoft.azure.kusto.ingest.v2.common.serialization.OffsetDateTimeSerializer
import com.microsoft.azure.kusto.ingest.v2.models.Format
import com.microsoft.azure.kusto.ingest.v2.source.BlobSource
import io.ktor.client.engine.HttpClientEngineBase
import io.ktor.client.engine.HttpClientEngineConfig
import io.ktor.client.engine.callContext
import io.ktor.client.network.sockets.ConnectTimeoutException
import io.ktor.client.plugins.HttpRequestTimeoutException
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
import java.io.IOException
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
        override val config = HttpClientEngineConfig()

        @OptIn(InternalAPI::class)
        override suspend fun execute(data: HttpRequestData): HttpResponseData {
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

    private fun submit(
        vararg replies: Reply,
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
                    tokenCredential = mockk(),
                    skipSecurityChecks = true,
                    clientDetails = ClientDetails.createDefault(),
                ) {
                override val api = fakeApi
            }
        val configuration = mockk<ConfigurationCache>()
        coEvery { configuration.getConfiguration() } throws
            IllegalStateException("use defaults")
        val client =
            QueuedIngestClient(
                apiClient = apiClient,
                cachedConfiguration = configuration,
                uploader = mockk(relaxed = true),
                submitRetryPolicy = SimpleRetryPolicy(Duration.ZERO, 2),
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
        val cases =
            listOf(
                // Timed out after sending: the DM may have queued it.
                Reply.Fail(SocketTimeoutException("Read timed out")),
                // Gateway error without the service's transient flag.
                Reply.Http(HttpStatusCode.BadGateway, "bad gateway"),
                // Asked to wait longer than the SDK is willing to.
                Reply.Http(
                    HttpStatusCode.TooManyRequests,
                    retryAfter = "3600",
                ),
            )
        for (case in cases) {
            val (engine, result) = submit(case, accepted)

            assertEquals(1, engine.requestBodies.size)
            val error = result.exceptionOrNull() as IngestException
            assertFalse(error.isPermanent ?: true, error.message)
        }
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
