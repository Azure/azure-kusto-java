// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.
package com.microsoft.azure.kusto.ingest.v2.uploader

import com.microsoft.azure.kusto.ingest.v2.STREAM_PIPE_BUFFER_SIZE_BYTES
import com.microsoft.azure.kusto.ingest.v2.common.CachedConfigurationData
import com.microsoft.azure.kusto.ingest.v2.common.ConfigurationCache
import com.microsoft.azure.kusto.ingest.v2.common.CustomRetryPolicy
import com.microsoft.azure.kusto.ingest.v2.common.IngestRetryPolicy
import com.microsoft.azure.kusto.ingest.v2.common.SimpleRetryPolicy
import com.microsoft.azure.kusto.ingest.v2.common.exceptions.IngestException
import com.microsoft.azure.kusto.ingest.v2.common.serialization.OffsetDateTimeSerializer
import com.microsoft.azure.kusto.ingest.v2.models.ConfigurationResponse
import com.microsoft.azure.kusto.ingest.v2.models.ContainerInfo
import com.microsoft.azure.kusto.ingest.v2.models.ContainerSettings
import com.microsoft.azure.kusto.ingest.v2.models.Format
import com.microsoft.azure.kusto.ingest.v2.models.IngestionSettings
import com.microsoft.azure.kusto.ingest.v2.source.CompressionType
import com.microsoft.azure.kusto.ingest.v2.source.StreamSource
import com.sun.net.httpserver.HttpServer
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.Json
import kotlinx.serialization.modules.SerializersModule
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import java.io.ByteArrayInputStream
import java.io.IOException
import java.io.InputStream
import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Paths
import java.time.Duration
import java.time.OffsetDateTime
import java.util.concurrent.CountDownLatch
import kotlin.random.Random

class ManagedUploaderTest {

    companion object {
        private val STORAGE_CONTAINER =
            ContainerInfo(
                path =
                "https://somecontainer.z11.blob.storage.azure.net/trdwvweg9nfnngghb1eey-20260108-ingestdata-e5c334ee145d4b4-0?sv=keys",
            )
        private val LAKE_CONTAINER =
            ContainerInfo(
                path =
                "https://alakefolder.onelake.fabric.microsoft.com/17a97d10-a17f-4d72-8f38-858aac992978/bb9c26d4-4f99-44b5-9614-3ebb037f3510/Ingestions/20260108-lakedata",
            )
    }

    // ===== Both containers available (from config-response.json with preferredUploadMethod=Lake)
    // =====

    @ParameterizedTest(name = "PreferredUploadMethod={0}")
    @CsvSource("DEFAULT", "STORAGE", "LAKE")
    fun selectContainers(preferredUploadMethod: String): Unit = runBlocking {
        val uploadMethod = UploadMethod.valueOf(preferredUploadMethod)
        val configurationCache = TestConfigurationCache()
        val managedUploader =
            ManagedUploaderBuilder.create()
                .withConfigurationCache(configurationCache)
                .build()
        val selectedContainers = managedUploader.selectContainers(uploadMethod)
        assertNotNull(selectedContainers)
        assertTrue(selectedContainers.isNotEmpty())
        selectedContainers.forEach {
            assertNotNull(it.containerInfo.path)
            // When the server configuration prefers Lake and the user does not specify (DEFAULT),
            // ManagedUploader should honor the server preference and use Lake. If the user
            // explicitly
            // specifies a method (e.g., STORAGE), that explicit choice is respected.
            if (uploadMethod != UploadMethod.STORAGE) {
                assertTrue(
                    it.containerInfo.path?.contains("alakefolder") ?: false,
                )
                assertFalse(
                    it.containerInfo.path?.contains("somecontainer")
                        ?: false,
                )
            } else {
                // User mentioned storage here, use that
                assertFalse(
                    it.containerInfo.path?.contains("alakefolder") ?: false,
                )
                assertTrue(
                    it.containerInfo.path?.contains("somecontainer")
                        ?: false,
                )
            }
        }
    }

    // ===== Only storage containers available =====

    @ParameterizedTest(name = "OnlyStorage_PreferredUploadMethod={0}")
    @CsvSource("DEFAULT", "STORAGE", "LAKE")
    fun selectContainers_onlyStorageAvailable_returnsStorage(
        preferredUploadMethod: String,
    ): Unit = runBlocking {
        val uploadMethod = UploadMethod.valueOf(preferredUploadMethod)
        val cache =
            buildCache(
                containers = listOf(STORAGE_CONTAINER),
                lakeFolders = null,
                preferredUploadMethod = "Storage",
            )
        val managedUploader =
            ManagedUploaderBuilder.create()
                .withConfigurationCache(cache)
                .build()

        val selectedContainers = managedUploader.selectContainers(uploadMethod)

        assertNotNull(selectedContainers)
        assertTrue(selectedContainers.isNotEmpty())
        selectedContainers.forEach {
            assertTrue(
                it.containerInfo.path?.contains("somecontainer") ?: false,
            )
            assertTrue(it.uploadMethod == UploadMethod.STORAGE)
        }
    }

    // ===== Only lake containers available =====

    @ParameterizedTest(name = "OnlyLake_PreferredUploadMethod={0}")
    @CsvSource("DEFAULT", "STORAGE", "LAKE")
    fun selectContainers_onlyLakeAvailable_returnsLake(
        preferredUploadMethod: String,
    ): Unit = runBlocking {
        val uploadMethod = UploadMethod.valueOf(preferredUploadMethod)
        val cache =
            buildCache(
                containers = null,
                lakeFolders = listOf(LAKE_CONTAINER),
                preferredUploadMethod = "Lake",
            )
        val managedUploader =
            ManagedUploaderBuilder.create()
                .withConfigurationCache(cache)
                .build()

        val selectedContainers = managedUploader.selectContainers(uploadMethod)

        assertNotNull(selectedContainers)
        assertTrue(selectedContainers.isNotEmpty())
        selectedContainers.forEach {
            assertTrue(it.containerInfo.path?.contains("alakefolder") ?: false)
            assertTrue(it.uploadMethod == UploadMethod.LAKE)
        }
    }

    // ===== Neither containers available =====

    @Test
    fun selectContainers_noContainersAvailable_throws(): Unit = runBlocking {
        val cache =
            buildCache(
                containers = null,
                lakeFolders = null,
                preferredUploadMethod = null,
            )
        val managedUploader =
            ManagedUploaderBuilder.create()
                .withConfigurationCache(cache)
                .build()

        val exception =
            assertThrows<IngestException> {
                managedUploader.selectContainers(UploadMethod.DEFAULT)
            }
        assertTrue(exception.isPermanent == true)
    }

    // ===== No container settings at all =====

    @Test
    fun selectContainers_noContainerSettings_throws(): Unit = runBlocking {
        val cache =
            InlineConfigurationCache(
                CachedConfigurationData(
                    ConfigurationResponse(
                        containerSettings = null,
                        ingestionSettings =
                        IngestionSettings(
                            maxBlobsPerBatch = 20,
                            maxDataSize = 6442450944,
                        ),
                    ),
                ),
            )
        val managedUploader =
            ManagedUploaderBuilder.create()
                .withConfigurationCache(cache)
                .build()

        val exception =
            assertThrows<IngestException> {
                managedUploader.selectContainers(UploadMethod.DEFAULT)
            }
        assertTrue(exception.isPermanent == true)
    }

    // ===== Both available, server prefers Storage =====

    @Test
    fun selectContainers_bothAvailable_serverPrefersStorage_defaultUsesStorage(): Unit = runBlocking {
        val cache =
            buildCache(
                containers = listOf(STORAGE_CONTAINER),
                lakeFolders = listOf(LAKE_CONTAINER),
                preferredUploadMethod = "Storage",
            )
        val managedUploader =
            ManagedUploaderBuilder.create()
                .withConfigurationCache(cache)
                .build()

        val selectedContainers =
            managedUploader.selectContainers(UploadMethod.DEFAULT)

        assertNotNull(selectedContainers)
        assertTrue(selectedContainers.isNotEmpty())
        selectedContainers.forEach {
            assertTrue(
                it.containerInfo.path?.contains("somecontainer") ?: false,
            )
            assertTrue(it.uploadMethod == UploadMethod.STORAGE)
        }
    }

    // ===== Both available, server preference is null =====

    @Test
    fun selectContainers_bothAvailable_serverPreferenceNull_defaultUsesStorage(): Unit = runBlocking {
        val cache =
            buildCache(
                containers = listOf(STORAGE_CONTAINER),
                lakeFolders = listOf(LAKE_CONTAINER),
                preferredUploadMethod = null,
            )
        val managedUploader =
            ManagedUploaderBuilder.create()
                .withConfigurationCache(cache)
                .build()

        val selectedContainers =
            managedUploader.selectContainers(UploadMethod.DEFAULT)

        assertNotNull(selectedContainers)
        assertTrue(selectedContainers.isNotEmpty())
        selectedContainers.forEach {
            assertTrue(
                it.containerInfo.path?.contains("somecontainer") ?: false,
            )
            assertTrue(it.uploadMethod == UploadMethod.STORAGE)
        }
    }

    // ===== Both available, explicit LAKE overrides server preference =====

    @Test
    fun selectContainers_bothAvailable_serverPrefersStorage_explicitLakeUsesLake(): Unit = runBlocking {
        val cache =
            buildCache(
                containers = listOf(STORAGE_CONTAINER),
                lakeFolders = listOf(LAKE_CONTAINER),
                preferredUploadMethod = "Storage",
            )
        val managedUploader =
            ManagedUploaderBuilder.create()
                .withConfigurationCache(cache)
                .build()

        val selectedContainers =
            managedUploader.selectContainers(UploadMethod.LAKE)

        assertNotNull(selectedContainers)
        assertTrue(selectedContainers.isNotEmpty())
        selectedContainers.forEach {
            assertTrue(it.containerInfo.path?.contains("alakefolder") ?: false)
            assertTrue(it.uploadMethod == UploadMethod.LAKE)
        }
    }

    // ===== Both available, explicit STORAGE overrides server preference =====

    @Test
    fun selectContainers_bothAvailable_serverPrefersLake_explicitStorageUsesStorage(): Unit = runBlocking {
        val cache =
            buildCache(
                containers = listOf(STORAGE_CONTAINER),
                lakeFolders = listOf(LAKE_CONTAINER),
                preferredUploadMethod = "Lake",
            )
        val managedUploader =
            ManagedUploaderBuilder.create()
                .withConfigurationCache(cache)
                .build()

        val selectedContainers =
            managedUploader.selectContainers(UploadMethod.STORAGE)

        assertNotNull(selectedContainers)
        assertTrue(selectedContainers.isNotEmpty())
        selectedContainers.forEach {
            assertTrue(
                it.containerInfo.path?.contains("somecontainer") ?: false,
            )
            assertTrue(it.uploadMethod == UploadMethod.STORAGE)
        }
    }

    // ===== Upload retries =====

    /** Fake blob endpoint: answers [statuses] in order, records body sizes. */
    private fun <T> withBlobServer(
        vararg statuses: Int,
        block: suspend (path: String, bodySizes: List<Int>) -> T,
    ): T = runBlocking {
        val bodySizes = mutableListOf<Int>()
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/") { exchange ->
            bodySizes.add(exchange.requestBody.readAllBytes().size)
            exchange.responseHeaders.add("ETag", "\"x\"")
            exchange.sendResponseHeaders(statuses[bodySizes.size - 1], -1)
            exchange.close()
        }
        server.start()
        try {
            block(
                "http://127.0.0.1:${server.address.port}/account/container?sv=x",
                bodySizes,
            )
        } finally {
            server.stop(0)
        }
    }

    private fun uploader(
        containers: List<ContainerInfo>,
        singleInterval: Boolean = false,
        policy: IngestRetryPolicy? = null,
    ) =
        ManagedUploaderBuilder.create()
            .withConfigurationCache(
                buildCache(containers, null, "Storage"),
            )
            .withRetryPolicy(
                policy
                    ?: if (singleInterval) {
                        CustomRetryPolicy(
                            arrayOf(Duration.ZERO),
                        )
                    } else {
                        SimpleRetryPolicy(Duration.ZERO, 3)
                    },
            )
            .build()

    private fun csvSource(compression: CompressionType) =
        StreamSource(
            ByteArrayInputStream(ByteArray(1000) { 'a'.code.toByte() }),
            Format.csv,
            compression,
        )

    @ParameterizedTest(name = "compression={0}, singleInterval={1}")
    @CsvSource("GZIP,false", "GZIP,true", "NONE,false")
    fun upload_notRetriedAfterStreamWasRead(
        compression: CompressionType,
        singleInterval: Boolean,
    ) =
        // The first upload fails after the data was sent; a retry with the
        // same stream would upload only what is left (here: nothing).
        withBlobServer(409, 201) { path, bodySizes ->
            val uploader =
                uploader(
                    listOf(ContainerInfo(path = path)),
                    singleInterval,
                )
            assertThrows<IngestException> {
                uploader.uploadAsync(csvSource(compression))
            }
            assertEquals(1, bodySizes.size, "uploads: $bodySizes")
        }

    @Test
    fun upload_retriedWhenFailedAttemptReadNothing() =
        // The first container's URL is malformed, so that attempt fails
        // before it reads the stream; the retry uploads all of it.
        withBlobServer(201) { path, bodySizes ->
            val uploader =
                uploader(
                    listOf(
                        ContainerInfo(path = "not a url?sv=x"),
                        ContainerInfo(path = path),
                    ),
                )
            uploader.uploadAsync(csvSource(CompressionType.GZIP))
            assertEquals(listOf(1000), bodySizes)
        }

    /** CSV that gzip cannot shrink below the 1 MiB compression pipe. */
    private fun largeCsvSource() =
        StreamSource(
            ByteArrayInputStream(
                ByteArray(3 * 1024 * 1024).also {
                    Random(1).nextBytes(it)
                },
            ),
            Format.csv,
        )

    @Test
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    fun upload_compressedDataLargerThanThePipe() =
        withBlobServer(201) { path, bodySizes ->
            uploader(listOf(ContainerInfo(path = path)))
                .uploadAsync(largeCsvSource())
            assertTrue(
                bodySizes.single() > STREAM_PIPE_BUFFER_SIZE_BYTES,
                "uploads: $bodySizes",
            )
        }

    @Test
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    fun upload_failureStopsCompressionWaitingOnAFullPipe() {
        // No attempt reads the pipe, so compression blocks once it is full.
        val uploader = uploader(listOf(ContainerInfo(path = "not a url?sv=x")))
        assertThrows<IngestException> {
            runBlocking { uploader.uploadAsync(largeCsvSource()) }
        }
    }

    @Test
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    fun upload_errorStopsCompressionWaitingOnAFullPipe() {
        val failing =
            object : IngestRetryPolicy {
                override fun moveNext(retryNumber: UInt) =
                    throw AssertionError("policy failed")
            }
        val uploader =
            uploader(
                listOf(ContainerInfo(path = "not a url?sv=x")),
                policy = failing,
            )
        assertThrows<AssertionError> {
            runBlocking { uploader.uploadAsync(largeCsvSource()) }
        }
    }

    @Test
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    fun upload_failureStopsCompressionWaitingOnTheSource() {
        // Gives a few bytes, then blocks until it is closed.
        val closed = CountDownLatch(1)
        val stalled =
            object : InputStream() {
                private var sent = false

                override fun available() = if (sent) 0 else 4

                override fun read(): Int = throw IOException("unused")

                override fun read(b: ByteArray, off: Int, len: Int): Int {
                    if (!sent) {
                        sent = true
                        "a,b\n".toByteArray().copyInto(b, off)
                        return 4
                    }
                    closed.await()
                    throw IOException("Stream closed")
                }

                override fun close() = closed.countDown()
            }
        val uploader = uploader(listOf(ContainerInfo(path = "not a url?sv=x")))
        assertThrows<IngestException> {
            runBlocking {
                uploader.uploadAsync(StreamSource(stalled, Format.csv))
            }
        }
    }

    @Test
    fun attemptStream_retiresOnlyWhenUntouched() {
        val untouched =
            ContainerUploaderBase.AttemptStream(
                ByteArrayInputStream(ByteArray(4)),
            )
        assertTrue(untouched.retire())
        assertThrows<IOException> { untouched.read() }

        val read =
            ContainerUploaderBase.AttemptStream(
                ByteArrayInputStream(ByteArray(4)),
            )
        read.read(ByteArray(2), 0, 2)
        assertFalse(read.retire())
    }

    // ===== Helper methods =====

    private fun buildCache(
        containers: List<ContainerInfo>?,
        lakeFolders: List<ContainerInfo>?,
        preferredUploadMethod: String?,
    ): ConfigurationCache {
        return InlineConfigurationCache(
            CachedConfigurationData(
                ConfigurationResponse(
                    containerSettings =
                    ContainerSettings(
                        containers = containers,
                        lakeFolders = lakeFolders,
                        refreshInterval = "01:00:00",
                        preferredUploadMethod =
                        preferredUploadMethod,
                    ),
                    ingestionSettings =
                    IngestionSettings(
                        maxBlobsPerBatch = 20,
                        maxDataSize = 6442450944,
                    ),
                ),
            ),
        )
    }

    private class InlineConfigurationCache(
        private val data: CachedConfigurationData,
    ) : ConfigurationCache {
        override val refreshInterval: Duration = Duration.ofHours(1)

        override suspend fun getConfiguration(): CachedConfigurationData = data

        override fun close() {}
    }

    private class TestConfigurationCache : ConfigurationCache {
        private val json = Json {
            ignoreUnknownKeys = true
            serializersModule = SerializersModule {
                contextual(OffsetDateTime::class, OffsetDateTimeSerializer)
            }
        }
        override val refreshInterval: Duration
            get() = Duration.ofHours(1)

        override suspend fun getConfiguration(): CachedConfigurationData {
            val resourcesDirectory = "src/test/resources/"
            val fileName = "config-response.json"
            val configContent =
                withContext(Dispatchers.IO) {
                    Files.readString(
                        Paths.get(resourcesDirectory + fileName),
                        StandardCharsets.UTF_8,
                    )
                }
            val configurationResponse =
                json.decodeFromString<ConfigurationResponse>(configContent)

            assertNotNull(configurationResponse)
            assertNotNull(configurationResponse.containerSettings)
            return CachedConfigurationData(configurationResponse)
        }

        override fun close() {
            // No resources to clean up in this test implementation
        }
    }
}
