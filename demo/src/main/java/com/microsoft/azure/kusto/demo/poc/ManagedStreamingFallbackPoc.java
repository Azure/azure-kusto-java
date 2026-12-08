// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package com.microsoft.azure.kusto.demo.poc;

import com.microsoft.azure.kusto.data.auth.ConnectionStringBuilder;
import com.microsoft.azure.kusto.ingest.IngestClientFactory;
import com.microsoft.azure.kusto.ingest.IngestionProperties;
import com.microsoft.azure.kusto.ingest.ManagedStreamingIngestClient;
import com.microsoft.azure.kusto.ingest.result.IngestionResult;
import com.microsoft.azure.kusto.ingest.source.StreamSourceInfo;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

/**
 * POC: prove (or disprove) whether the Java SDK's ManagedStreamingIngestClient
 * falls back to queued ingestion when the streaming-ingestion policy is enabled
 * ONLY at the database level (not at the table level).
 *
 * Run against THREE tables in the same DB:
 *   - inheritTable        : NO table-level policy (inherits DB policy)
 *   - explicitOnTable     : table-level policy explicitly enabled  (control: should always stream)
 *   - explicitOffTable    : table-level policy explicitly disabled (control: should always fall back)
 *
 * System properties:
 *   -DclusterUrl         e.g. https://trd-xxxx.z4.kusto.fabric.microsoft.com
 *   -DingestClusterUrl   e.g. https://ingest-trd-xxxx.z4.kusto.fabric.microsoft.com   (optional, default = auto)
 *   -DdbName             database name
 *   -DinheritTable       table that inherits DB policy
 *   -DexplicitOnTable    table with explicit ON policy
 *   -DexplicitOffTable   table with explicit OFF policy
 *   -Dauth               one of: azcli | appkey | msi   (default: azcli)
 *   -DappId / -DappKey / -Dtenant   (required if auth=appkey)
 *
 * To see the SDK's "falling back to queued" log line, also pass:
 *   -Dorg.slf4j.simpleLogger.log.com.microsoft.azure.kusto.ingest=info
 */
public class ManagedStreamingFallbackPoc {

    private static final String CSV_ROW =
            "0,00000000-0000-0000-0001-020304050607,0,0,0,0,0,0,0,0,0,0,2014-01-01T01:01:01.0000000Z,Zero,\"Zero\",0,00:00:00,,null";

    public static void main(String[] args) throws Exception {
        String clusterUrl       = req("clusterUrl");
        String ingestClusterUrl = System.getProperty("ingestClusterUrl"); // optional; SDK will auto-derive
        String dbName           = req("dbName");
        String inheritTable     = req("inheritTable");
        String explicitOnTable  = req("explicitOnTable");
        String explicitOffTable = req("explicitOffTable");

        ConnectionStringBuilder engineCsb  = buildCsb(clusterUrl);
        ConnectionStringBuilder ingestCsb  = ingestClusterUrl == null ? null : buildCsb(ingestClusterUrl);

        // autoCorrectEndpoint=true lets the SDK switch between engine and DM URLs internally
        ManagedStreamingIngestClient client = ingestCsb == null
                ? IngestClientFactory.createManagedStreamingIngestClient(engineCsb)
                : IngestClientFactory.createManagedStreamingIngestClient(engineCsb, ingestCsb);

        try {
            runCase("INHERIT     (no table policy)",  client, dbName, inheritTable);
            runCase("EXPLICIT_ON (table policy on) ", client, dbName, explicitOnTable);
            runCase("EXPLICIT_OFF(table policy off)", client, dbName, explicitOffTable);
        } finally {
            client.close();
        }
    }

    private static void runCase(String label, ManagedStreamingIngestClient client,
                                String db, String table) {
        UUID sourceId = UUID.randomUUID();
        IngestionProperties props = new IngestionProperties(db, table);
        props.setDataFormat(IngestionProperties.DataFormat.CSV);

        byte[] bytes = CSV_ROW.getBytes(StandardCharsets.UTF_8);
        StreamSourceInfo src = new StreamSourceInfo(new ByteArrayInputStream(bytes));
        src.setSourceId(sourceId);

        System.out.println("\n================================================================");
        System.out.println("CASE        : " + label);
        System.out.println("Table       : " + table);
        System.out.println("PayloadBytes: " + bytes.length + "  (well under 4 MB streaming gate)");
        System.out.println("SourceId    : " + sourceId);
        System.out.println("----------------------------------------------------------------");

        long t0 = System.nanoTime();
        try {
            IngestionResult result = client.ingestFromStream(src, props);
            long ms = (System.nanoTime() - t0) / 1_000_000;
            String resultClass = result.getClass().getSimpleName();

            // Decode the path taken by the SDK
            // - IngestionStatusResult   -> StreamingIngestClient handled it (streaming SUCCESS)
            // - TableReportIngestionResult -> QueuedIngestClient handled it (fell back OR pre-flight bypass)
            String verdict;
            if ("IngestionStatusResult".equals(resultClass)) {
                verdict = "STREAMING SUCCEEDED (no fallback)";
            } else if ("TableReportIngestionResult".equals(resultClass)) {
                verdict = "QUEUED PATH (fallback OR pre-flight size bypass)";
            } else {
                verdict = "UNKNOWN result type";
            }

            System.out.println("Result class: " + resultClass);
            System.out.println("Verdict     : " + verdict);
            System.out.println("Elapsed     : " + ms + " ms");
            System.out.println("Statuses    : " + result.getIngestionStatusCollection());
        } catch (Exception e) {
            long ms = (System.nanoTime() - t0) / 1_000_000;
            System.out.println("Result class: <exception>");
            System.out.println("Verdict     : ERROR (no fallback applied - error is permanent)");
            System.out.println("Elapsed     : " + ms + " ms");
            System.out.println("Exception   : " + e.getClass().getName() + ": " + e.getMessage());
            // print full chain for predicate analysis
            Throwable c = e.getCause();
            int depth = 1;
            while (c != null && depth < 6) {
                System.out.println("  caused by[" + depth + "]: " + c.getClass().getName() + ": " + c.getMessage());
                c = c.getCause();
                depth++;
            }
        }
    }

    private static ConnectionStringBuilder buildCsb(String url) {
        String auth = System.getProperty("auth", "azcli").toLowerCase();
        switch (auth) {
            case "appkey":
                return ConnectionStringBuilder.createWithAadApplicationCredentials(
                        url, req("appId"), req("appKey"), req("tenant"));
            case "msi":
                return ConnectionStringBuilder.createWithAadManagedIdentity(url);
            case "azcli":
            default:
                return ConnectionStringBuilder.createWithAzureCli(url);
        }
    }

    private static String req(String key) {
        String v = System.getProperty(key);
        if (v == null || v.isEmpty()) {
            throw new IllegalArgumentException("Missing required system property: -D" + key);
        }
        return v;
    }
}
