package com.microsoft.azure.kusto.quickstart.telemetry;

import com.azure.identity.AzureCliCredentialBuilder;
import com.microsoft.azure.kusto.data.Client;
import com.microsoft.azure.kusto.data.ClientFactory;
import com.microsoft.azure.kusto.data.KustoResultColumn;
import com.microsoft.azure.kusto.data.KustoResultSetTable;
import com.microsoft.azure.kusto.data.auth.ConnectionStringBuilder;

/**
 * Quick utility to verify that telemetry data landed in ADX.
 *
 * <pre>
 * export ENGINE_URL=https://sdkse2etestppe.westus2.kusto.windows.net
 * mvn -pl quickstart exec:java \
 *   -Dexec.mainClass="com.microsoft.azure.kusto.quickstart.telemetry.VerifyTelemetryData"
 * </pre>
 */
public class VerifyTelemetryData {

    public static void main(String[] args) throws Exception {
        String engineUrl = System.getenv("ENGINE_URL");
        if (engineUrl == null || engineUrl.isBlank()) {
            engineUrl = "https://sdkse2etestppe.westus2.kusto.windows.net";
        }
        String database = System.getenv().getOrDefault("KUSTO_DB", "e2e");

        System.out.println("Connecting to " + engineUrl + " / " + database + " ...\n");

        ConnectionStringBuilder csb = ConnectionStringBuilder.createWithAzureCli(engineUrl);
        Client client = ClientFactory.createClient(csb);

        // Create OTel tables if they don't exist
        System.out.println("═══ Creating OTel Tables ═══");
        try {
            client.executeMgmt(database,
                    ".create-merge table OTELTraces ("
                            + "TraceID: string, SpanID: string, ParentID: string, "
                            + "SpanName: string, SpanStatus: string, SpanKind: string, "
                            + "StartTime: datetime, EndTime: datetime, "
                            + "ResourceAttributes: dynamic, TraceAttributes: dynamic, "
                            + "Events: dynamic, Links: dynamic)");
            System.out.println("  ✓ OTELTraces created/verified");
        } catch (Exception e) {
            System.out.println("  OTELTraces: " + e.getMessage());
        }
        try {
            client.executeMgmt(database,
                    ".create-merge table OTELMetrics ("
                            + "Timestamp: datetime, MetricName: string, "
                            + "MetricType: string, MetricUnit: string, "
                            + "MetricDescription: string, MetricValue: real, "
                            + "Host: string, ResourceAttributes: dynamic, "
                            + "MetricAttributes: dynamic)");
            System.out.println("  ✓ OTELMetrics created/verified");
        } catch (Exception e) {
            System.out.println("  OTELMetrics: " + e.getMessage());
        }

        // Check what tables exist
        System.out.println("═══ Available Tables ═══");
        try {
            var tablesResult = client.executeMgmt(database, ".show tables | project TableName");
            var tablesTable = tablesResult.getPrimaryResults();
            while (tablesTable.next()) {
                System.out.println("  " + tablesTable.getString(0));
            }
        } catch (Exception e) {
            System.out.println("  Error listing tables: " + e.getMessage());
        }

        // Query OTELTraces
        System.out.println("═══ OTELTraces ═══");
        runQuery(client, database,
                "OTELTraces | summarize Count=count() by SpanName | order by Count desc");

        System.out.println("\n═══ OTELTraces (recent spans) ═══");
        runQuery(client, database,
                "OTELTraces | where SpanName == 'kusto.ingest' "
                        + "| extend Db = tostring(TraceAttributes['kusto.database']), "
                        + "Tbl = tostring(TraceAttributes['kusto.table']), "
                        + "Kind = tostring(TraceAttributes['kusto.ingest.kind']), "
                        + "Outcome = tostring(TraceAttributes['kusto.ingest.outcome']), "
                        + "DurationMs = datetime_diff('millisecond', EndTime, StartTime) "
                        + "| project StartTime, TraceID, Db, Tbl, Kind, Outcome, DurationMs "
                        + "| order by StartTime desc | take 10");

        // Query OTELMetrics
        System.out.println("\n═══ OTELMetrics ═══");
        runQuery(client, database,
                "OTELMetrics | summarize Rows=count(), Total=sum(MetricValue) by MetricName | order by MetricName asc");

        // Advisor suggestions
        System.out.println("\n═══ Advisor Suggestions (from metrics) ═══");
        runQuery(client, database,
                "OTELMetrics | where MetricName == 'kusto.ingest.suggestion.count' "
                        + "| extend SuggestionId = tostring(MetricAttributes['kusto.advisor.suggestion_id']) "
                        + "| summarize TotalFired=sum(MetricValue) by SuggestionId");

        System.out.println("\n═══ Advisor Suggestions (from trace events) ═══");
        runQuery(client, database,
                "OTELTraces | where SpanName == 'kusto.ingest' "
                        + "| mv-expand Event = Events "
                        + "| where tostring(Event.Name) == 'kusto.advisor.suggestion' "
                        + "| extend SuggestionId = tostring(Event.Attributes['kusto.advisor.suggestion_id']), "
                        + "Message = tostring(Event.Attributes['kusto.advisor.suggestion_message']) "
                        + "| project StartTime, SuggestionId, Message | take 10");

        System.out.println("\n✓ Verification complete");
    }

    private static void runQuery(Client client, String database, String query) throws Exception {
        try {
            var result = client.executeQuery(database, query);
            KustoResultSetTable mainTable = result.getPrimaryResults();

            // Print column headers
            KustoResultColumn[] columns = mainTable.getColumns();
            StringBuilder header = new StringBuilder();
            for (int i = 0; i < columns.length; i++) {
                if (i > 0) header.append(" | ");
                header.append(String.format("%-20s", columns[i].getColumnName()));
            }
            System.out.println(header);
            System.out.println("-".repeat(header.length()));

            // Print rows
            int rowCount = 0;
            while (mainTable.next()) {
                StringBuilder row = new StringBuilder();
                for (int i = 0; i < columns.length; i++) {
                    if (i > 0) row.append(" | ");
                    Object val = mainTable.getObject(i);
                    row.append(String.format("%-20s", val != null ? val.toString() : "null"));
                }
                System.out.println(row);
                rowCount++;
            }
            if (rowCount == 0) {
                System.out.println("  (no rows)");
            }
        } catch (Exception e) {
            System.out.println("  Query error: " + e.getMessage());
        }
    }
}
