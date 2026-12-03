// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package ingestv2;

import com.azure.core.credential.TokenCredential;
import com.azure.identity.AzureCliCredentialBuilder;
import com.azure.identity.ClientSecretCredentialBuilder;
import com.microsoft.azure.kusto.data.StringUtils;
import com.microsoft.azure.kusto.ingest.v2.builders.QueuedIngestClientBuilder;
import com.microsoft.azure.kusto.ingest.v2.client.QueuedIngestClient;
import com.microsoft.azure.kusto.ingest.v2.common.models.ExtendedIngestResponse;
import com.microsoft.azure.kusto.ingest.v2.common.models.IngestRequestPropertiesBuilder;
import com.microsoft.azure.kusto.ingest.v2.models.Format;
import com.microsoft.azure.kusto.ingest.v2.models.IngestRequestProperties;
import com.microsoft.azure.kusto.ingest.v2.source.StreamSource;
import com.microsoft.azure.kusto.ingest.v2.telemetry.IngestionAdvisorConfig;
import com.microsoft.azure.kusto.ingest.v2.telemetry.TelemetryTables;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.OpenTelemetry;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;

/**
 * Sample demonstrating how to wire OpenTelemetry-based observability into the
 * ingest-v2 client. All three ingest-v2 client builders (queued / streaming /
 * managed-streaming) expose the same telemetry methods, so the wiring shown
 * here applies to all of them — only {@link QueuedIngestClientBuilder} is used
 * for brevity.
 *
 * <p>The SDK emits two kinds of signals (see ADX OTel Connector schema):
 * <ul>
 *   <li><b>Metrics</b> &rarr; table <code>OTELMetrics</code> &mdash;
 *       counters / histograms (kusto.ingest.count, kusto.ingest.duration,
 *       kusto.ingest.bytes.source / .compressed / .wasted, errors, retries,
 *       streaming_fallback, polls, active_operations, …)</li>
 *   <li><b>Traces</b> &rarr; table <code>OTELTraces</code> &mdash;
 *       one parent span per ingest call + child spans for upload / poll, plus
 *       advisor-suggestion span events.</li>
 * </ul>
 *
 * <h2>Three telemetry modes</h2>
 * <ol>
 *   <li><b>Direct-to-Kusto (owned SDK)</b> &mdash;
 *       {@link QueuedIngestClientBuilder#withTelemetryToKusto(String)} or
 *       its 3-arg overload. The SDK constructs an internal OpenTelemetrySdk,
 *       wires it to the Kusto exporters, and shuts it down on client close.
 *       Zero external infrastructure.</li>
 *   <li><b>Bring-your-own OpenTelemetry</b> &mdash;
 *       {@link QueuedIngestClientBuilder#withOpenTelemetry(OpenTelemetry)}.
 *       Use this when your app already has a tracer/meter provider
 *       (OTel Java agent, GlobalOpenTelemetry, App Insights, Datadog…).
 *       The SDK never owns or closes the instance you pass in.</li>
 *   <li><b>Disabled</b> &mdash; the default. Zero overhead, no instruments
 *       are even constructed.</li>
 * </ol>
 *
 * <h2>Run</h2>
 * <pre>
 * mvn -pl samples exec:java \
 *   -Dexec.mainClass="ingestv2.IngestV2WithTelemetry" \
 *   -DclusterPath=https://&lt;cluster&gt;.&lt;region&gt;.kusto.windows.net \
 *   -DdbName=&lt;db&gt; -DtableName=&lt;table&gt; \
 *   -DtelemetryDb=sdk_telemetry       # database to write OTELMetrics/OTELTraces into
 *   [-DtelemetryMode=owned|external|disabled]
 * </pre>
 */
public class IngestV2WithTelemetry {

    public static void main(String[] args) {
        String engineEndpoint = System.getProperty("clusterPath");
        String database = System.getProperty("dbName");
        String table = System.getProperty("tableName");
        String telemetryDb = System.getProperty("telemetryDb", database);
        String mode = System.getProperty("telemetryMode", "owned").toLowerCase();

        if (engineEndpoint == null || engineEndpoint.isEmpty()) {
            throw new IllegalArgumentException(
                    "Cluster endpoint (clusterPath) must be provided as a system property.");
        }
        if (database == null || table == null) {
            throw new IllegalArgumentException(
                    "dbName and tableName must be provided as system properties.");
        }

        TokenCredential credential = buildCredential();

        try (QueuedIngestClient client = buildClientWithTelemetry(
                engineEndpoint, credential, telemetryDb, mode)) {

            System.out.printf("Telemetry mode: %s%n", mode);
            System.out.printf("Metrics/traces will land in database '%s' "
                    + "(tables OTELMetrics, OTELTraces) on %s%n",
                    telemetryDb, engineEndpoint);

            // Issue a few small ingestions so the dashboard tiles have something
            // to show. Each call will:
            //   - emit one kusto.ingest.count point (success or failure outcome)
            //   - record kusto.ingest.duration, bytes.source / .compressed
            //   - start a kusto.ingest span with child kusto.ingest.upload span
            //   - if advisor is on, possibly emit a suggestion event on the span
            for (int i = 0; i < 5; i++) {
                ingestSampleCsv(client, database, table, i);
            }

            // Allow the in-memory OTel batchers to flush before close()
            // (PeriodicMetricReader 60s default; BatchSpanProcessor 2s).
            System.out.println("Waiting 65s for telemetry batchers to flush...");
            Thread.sleep(65_000);

            System.out.println("Done. Open the sdk-telemetry dashboard to see the data.");

        } catch (Exception e) {
            System.err.println("Error: " + e.getMessage());
            e.printStackTrace();
        }
    }

    /**
     * Centralised builder construction so the three telemetry wiring options
     * sit side-by-side for easy comparison.
     */
    private static QueuedIngestClient buildClientWithTelemetry(
            String engineEndpoint,
            TokenCredential credential,
            String telemetryDb,
            String mode) {

        QueuedIngestClientBuilder builder = QueuedIngestClientBuilder.create(engineEndpoint)
                .withAuthentication(credential)
                .withMaxConcurrency(10);

        switch (mode) {
            case "owned": {
                // (1) Direct-to-Kusto — SDK builds + owns an internal OpenTelemetrySdk
                //     that exports straight into ADX. No collector needed.
                //
                //     Short overload: re-uses the same cluster + credential the
                //     client is already authenticating with. Use the 3-arg
                //     overload below to point telemetry at a *different* cluster
                //     (recommended in production so a primary-cluster outage
                //     doesn't silence the dashboards used to diagnose it).
                builder.withTelemetryToKusto(telemetryDb);

                // Equivalent explicit form (separate observability cluster):
                //
                // builder.withTelemetryToKusto(
                //         "https://obs-cluster.region.kusto.windows.net",
                //         telemetryDb,
                //         credential,
                //         TelemetryTables.defaults(),   // OTELMetrics / OTELTraces
                //         60_000L);                     // metric export interval

                // Enable the IngestionAdvisor so anti-patterns (no compression,
                // streaming-too-big, single-blob batches, ...) surface as span
                // events + kusto.ingest.suggestion.count metric increments.
                builder.withAdvisor(new IngestionAdvisorConfig());
                break;
            }
            case "external": {
                // (2) Bring-your-own OpenTelemetry. Typical setups:
                //
                //     - OTel Java agent on the JVM → GlobalOpenTelemetry.get()
                //     - App Insights / Datadog / Prometheus exporters wired in
                //       your app bootstrap; just pass that OpenTelemetry here.
                //
                //     The SDK calls .meterBuilder()/.tracerBuilder() on this
                //     instance and never closes it.
                OpenTelemetry otel = GlobalOpenTelemetry.get();
                builder.withOpenTelemetry(otel);
                builder.withAdvisor(new IngestionAdvisorConfig());
                break;
            }
            case "disabled":
            default: {
                // (3) Default — telemetry off, zero overhead. Shown explicitly
                //     for documentation purposes.
                builder.withTelemetryDisabled();
                break;
            }
        }

        // Suppress unused-import warnings when the explicit example above is
        // commented out; TelemetryTables is referenced solely for that case.
        TelemetryTables.defaults();

        return builder.build();
    }

    private static void ingestSampleCsv(QueuedIngestClient client,
                                        String database,
                                        String table,
                                        int seq) throws Exception {
        String csv = String.format(
                "%d,sample-record-%d,%s%n",
                seq, seq, java.time.Instant.now());
        StreamSource source = new StreamSource(
                new ByteArrayInputStream(csv.getBytes(StandardCharsets.UTF_8)),
                Format.csv);

        IngestRequestProperties props = IngestRequestPropertiesBuilder.create()
                .withEnableTracking(true)
                .build();

        ExtendedIngestResponse resp = client
                .ingestAsyncJava(database, table, source, props)
                .get(2, TimeUnit.MINUTES);

        System.out.printf("  ingest #%d queued, op-id=%s%n",
                seq, resp.getIngestResponse().getIngestionOperationId());
    }

    private static TokenCredential buildCredential() {
        String appId = System.getProperty("app-id");
        String appKey = System.getProperty("appKey");
        String tenant = System.getProperty("tenant");

        if (StringUtils.isNotBlank(appId)
                && StringUtils.isNotBlank(appKey)
                && StringUtils.isNotBlank(tenant)) {
            return new ClientSecretCredentialBuilder()
                    .clientId(appId)
                    .clientSecret(appKey)
                    .tenantId(tenant)
                    .build();
        }
        return new AzureCliCredentialBuilder().build();
    }
}
