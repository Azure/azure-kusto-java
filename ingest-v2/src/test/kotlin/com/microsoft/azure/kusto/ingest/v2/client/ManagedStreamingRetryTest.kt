// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.client

import com.microsoft.azure.kusto.ingest.v2.KustoBaseApiClient
import com.microsoft.azure.kusto.ingest.v2.apis.DefaultApi
import com.microsoft.azure.kusto.ingest.v2.client.policy.DefaultManagedStreamingPolicy
import com.microsoft.azure.kusto.ingest.v2.client.policy.ManagedStreamingErrorCategory
import com.microsoft.azure.kusto.ingest.v2.client.policy.ManagedStreamingPolicy
import com.microsoft.azure.kusto.ingest.v2.client.policy.ManagedStreamingRequestFailureDetails
import com.microsoft.azure.kusto.ingest.v2.client.policy.ManagedStreamingRequestSuccessDetails
import com.microsoft.azure.kusto.ingest.v2.common.ConfigurationCache
import com.microsoft.azure.kusto.ingest.v2.common.CustomRetryPolicy
import com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestException
import com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestOutcomeUnknownException
import com.microsoft.azure.kusto.ingest.v2.common.models.ClientDetails
import com.microsoft.azure.kusto.ingest.v2.common.models.IngestKind
import com.microsoft.azure.kusto.ingest.v2.models.Format
import com.microsoft.azure.kusto.ingest.v2.models.IngestRequestProperties
import com.microsoft.azure.kusto.ingest.v2.source.FileSource
import com.microsoft.azure.kusto.ingest.v2.source.IngestionSource
import com.microsoft.azure.kusto.ingest.v2.source.LocalSource
import com.microsoft.azure.kusto.ingest.v2.source.StreamSource
import com.microsoft.azure.kusto.ingest.v2.uploader.IUploader
import io.ktor.client.engine.HttpClientEngineBase
import io.ktor.client.engine.HttpClientEngineConfig
import io.ktor.client.engine.callContext
import io.ktor.client.request.HttpRequestData
import io.ktor.client.request.HttpResponseData
import io.ktor.http.Headers
import io.ktor.http.HttpProtocolVersion
import io.ktor.http.HttpStatusCode
import io.ktor.http.content.OutgoingContent
import io.ktor.util.date.GMTDate
import io.ktor.utils.io.ByteReadChannel
import io.ktor.utils.io.InternalAPI
import io.mockk.coEvery
import io.mockk.coVerify
import io.mockk.mockk
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.api.io.TempDir
import java.io.ByteArrayInputStream
import java.net.SocketException
import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration

class ManagedStreamingRetryTest {

    /**
     * Answers every streaming request with [status] (404 is transient), or
     * throws [error] after reading the request.
     */
    private class FakeEngine(
        private val status: HttpStatusCode,
        private val error: Exception? = null,
    ) : HttpClientEngineBase("fake") {
        val bodySizes = mutableListOf<Int>()
        override val config = HttpClientEngineConfig()

        @OptIn(InternalAPI::class)
        override suspend fun execute(data: HttpRequestData): HttpResponseData {
            bodySizes +=
                (data.body as? OutgoingContent.ByteArrayContent)
                    ?.bytes()
                    ?.size ?: -1
            error?.let { throw it }
            return HttpResponseData(
                status,
                GMTDate(),
                Headers.Empty,
                HttpProtocolVersion.HTTP_1_1,
                ByteReadChannel(""),
                callContext(),
            )
        }
    }

    private fun client(
        engine: FakeEngine,
        uploader: IUploader,
        policy: ManagedStreamingPolicy,
    ): ManagedStreamingIngestClient {
        val apiClient =
            object :
                KustoBaseApiClient(
                    dmUrl = "https://ingest-test.kusto.windows.net",
                    tokenCredential = mockk(),
                    skipSecurityChecks = true,
                    clientDetails = ClientDetails.createDefault(),
                ) {
                override val api =
                    DefaultApi(
                        baseUrl = "https://test.kusto.windows.net",
                        httpClientEngine = engine,
                    )
            }
        val configuration = mockk<ConfigurationCache>()
        coEvery { configuration.getConfiguration() } throws
            IllegalStateException("use defaults")
        return ManagedStreamingIngestClient(
            StreamingIngestClient(apiClient),
            QueuedIngestClient(
                apiClient = apiClient,
                cachedConfiguration = configuration,
                uploader = uploader,
            ),
            policy,
        )
    }

    private fun oneRetryPolicy() =
        DefaultManagedStreamingPolicy(
            retryPolicy = CustomRetryPolicy(arrayOf(Duration.ZERO)),
        )

    private fun csvFile(dir: Path) =
        FileSource(
            Files.write(
                dir.resolve("data.csv"),
                ByteArray(1000) { 'a'.code.toByte() },
            ),
            Format.csv,
        )

    @Test
    fun `streaming retry and queued fallback send all of a file`(
        @TempDir dir: Path,
    ) {
        val engine = FakeEngine(HttpStatusCode.NotFound)
        var queuedSize = -1
        val uploader = mockk<IUploader>()
        coEvery { uploader.uploadAsync(any()) } answers
            {
                queuedSize = firstArg<LocalSource>().data().readBytes().size
                throw IllegalStateException("queued")
            }
        val client = client(engine, uploader, oneRetryPolicy())

        // Streaming fails twice (one retry), then falls back to queued.
        assertThrows<Exception> {
            runBlocking { client.ingestAsync("db", "tbl", csvFile(dir), null) }
        }
        assertEquals(2, engine.bodySizes.size, "${engine.bodySizes}")
        assertTrue(engine.bodySizes[0] > 0, "${engine.bodySizes}")
        assertEquals(engine.bodySizes[0], engine.bodySizes[1])
        assertEquals(1000, queuedSize)
    }

    @Test
    fun `a failing success callback does not send the data again`(
        @TempDir dir: Path,
    ) {
        val engine = FakeEngine(HttpStatusCode.OK)
        val policy =
            object : ManagedStreamingPolicy by oneRetryPolicy() {
                override fun streamingSuccessCallback(
                    source: IngestionSource,
                    database: String,
                    table: String,
                    props: IngestRequestProperties?,
                    successDetails: ManagedStreamingRequestSuccessDetails,
                ): Unit = throw IllegalStateException("callback")
            }
        val response = runBlocking {
            client(engine, mockk(), policy)
                .ingestAsync("db", "tbl", csvFile(dir), null)
        }
        assertEquals(IngestKind.STREAMING, response.ingestionType)
        assertEquals(1, engine.bodySizes.size, "${engine.bodySizes}")
    }

    @Test
    fun `a connection lost after sending is neither resent nor queued`(
        @TempDir dir: Path,
    ) {
        val engine =
            FakeEngine(
                HttpStatusCode.OK,
                SocketException("Connection reset"),
            )
        val uploader = mockk<IUploader>()
        // "schema" in the table name would otherwise match a fallback rule.
        val error =
            assertThrows<IngestException> {
                runBlocking {
                    client(engine, uploader, oneRetryPolicy())
                        .ingestAsync(
                            "db",
                            "schema_events",
                            csvFile(dir),
                            null,
                        )
                }
            }
        assertTrue(error is IngestOutcomeUnknownException, "$error")
        assertEquals(1, engine.bodySizes.size, "${engine.bodySizes}")
        coVerify(exactly = 0) { uploader.uploadAsync(any()) }
    }

    @Test
    fun `an unflagged 5xx is neither resent nor queued`(@TempDir dir: Path) {
        val engine = FakeEngine(HttpStatusCode.BadGateway)
        val uploader = mockk<IUploader>()
        val reported = mutableListOf<ManagedStreamingErrorCategory>()
        // The policy is told, and its failure does not hide the error.
        val policy =
            object : ManagedStreamingPolicy by oneRetryPolicy() {
                override fun streamingErrorCallback(
                    source: IngestionSource,
                    database: String,
                    table: String,
                    props: IngestRequestProperties?,
                    failureDetails: ManagedStreamingRequestFailureDetails,
                ) {
                    reported += failureDetails.errorCategory
                    throw IllegalStateException("callback")
                }
            }
        assertThrows<IngestOutcomeUnknownException> {
            runBlocking {
                client(engine, uploader, policy)
                    .ingestAsync("db", "tbl", csvFile(dir), null)
            }
        }
        assertEquals(1, engine.bodySizes.size, "${engine.bodySizes}")
        assertEquals(
            listOf(ManagedStreamingErrorCategory.UNKNOWN_ERRORS),
            reported,
        )
        coVerify(exactly = 0) { uploader.uploadAsync(any()) }
    }

    @Test
    fun `after ingestion the source drops its copy and gets its stream back`() {
        val stream = ByteArrayInputStream(ByteArray(1000) { 'a'.code.toByte() })
        val source = StreamSource(stream, Format.csv, leaveOpen = true)
        runBlocking {
            client(FakeEngine(HttpStatusCode.OK), mockk(), oneRetryPolicy())
                .ingestAsync("db", "tbl", source, null)
        }
        assertNull(source.memoryBytes())
        assertSame(stream, source.data())
    }

    @Test
    fun `releasing memory keeps a source that was not read into memory`(
        @TempDir dir: Path,
    ) {
        csvFile(dir).use { source ->
            source.releaseMemory()
            assertEquals(1000, source.data().readBytes().size)
        }
    }
}
