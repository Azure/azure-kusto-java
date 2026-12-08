# Demo: query ingest-v2 telemetry in Azure Data Explorer

What you get:

- A Java app that keeps ingesting test data through all three ingest-v2
  clients: **queued**, **streaming** and **managed streaming**.
- The same app writing **its own telemetry** (one trace row per ingest call,
  plus metrics) into ADX — no collector, agent or Grafana needed.
- KQL queries and existing PoC stored functions to inspect the exported data.

Turning it on in your own code is one builder line:

```java
QueuedIngestClient client = QueuedIngestClientBuilder.create(dmUrl)
        .withAuthentication(credential)
        .withTelemetryToKusto(database)   // writes OTELTraces / OTELMetrics
        .build();
```

Already have OpenTelemetry? Use `.withOpenTelemetry(otel)` instead and the
same spans and metrics go to your existing pipeline.

---

## 1. One-time setup (~2 min)

1. `az login` as a user that can ingest into the database.
2. In https://dataexplorer.azure.com, on your database, run each command in
   [`setup-otel-tables.kql`](setup-otel-tables.kql). It creates `OTELTraces`
   and `OTELMetrics` (same schema as the
   [ADX OpenTelemetry connector](https://learn.microsoft.com/azure/data-explorer/open-telemetry-connector))
   and sets a 20-second
   [batching policy](https://learn.microsoft.com/kusto/management/batching-policy)
   so telemetry shows up quickly (default is 5 minutes).
3. Create the table the demo ingests into:

   ```kql
   .create-merge table TelemetryTest (Name:string, Age:int, City:string, Timestamp:datetime, Value:real)
   .alter table TelemetryTest policy streamingingestion enable
   ```
4. (Optional) Run each command in
   [`ingest-stats-functions.kql`](ingest-stats-functions.kql) to add
   command-style stats functions (see "Query from the cluster" below).

> **Shared test clusters:** some shared databases (e.g. the SDK `e2e` test DB)
> run a cleanup job that sets an auto-delete policy on tables it doesn't own,
> and Kusto then drops them. If queries start failing with
> `General_BadRequest`, check `.show journal | where EntityName startswith "OTEL"`
> and re-run the setup.

## 2. Run the demo

Edit [`telemetry-config.env`](telemetry-config.env) (cluster, database,
duration) and run:

```bash
cd quickstart
./setup-telemetry.sh
```

Or run the steps by hand from the repo root:

```bash
mvn -q -pl ingest-v2 -am install -DskipTests
mvn -q -pl quickstart compile
export DM_CONNECTION_STRING=https://ingest-<cluster>.<region>.kusto.windows.net
export KUSTO_DB=e2e KUSTO_TABLE=TelemetryTest
export DURATION_MINUTES=5 INTERVAL_SECONDS=10 FAILURE_RATE=0.1
mvn -q -pl quickstart exec:java \
  -Dexec.mainClass=com.microsoft.azure.kusto.quickstart.telemetry.ContinuousIngestDemo
```

Each line of output shows which client was used and the submission path,
e.g. `managed → submitted via STREAMING`. Queued submission success does not
confirm final ingestion. `FAILURE_RATE` sends that share of calls to a table
that doesn't exist to exercise failure diagnostics; queued failures may occur
after SDK submission and are outside this telemetry's scope.

## 3. Check the data arrived

Once telemetry has been exported and ingested (allow for both the export
interval and Kusto batching):

```kql
OTELTraces
| where StartTime > ago(15m) and SpanName == "kusto.ingest"
| summarize Calls = count() by Kind = tostring(TraceAttributes["kusto.ingest.kind"]),
                               Outcome = tostring(TraceAttributes["kusto.ingest.outcome"])
```

Each logical call is recorded once at SDK level. Export is best-effort, so
the rows available in Kusto may not include every call. Or run
`VerifyTelemetryData` (same `mvn exec:java` pattern) for a printed summary.

## 4. Query from the cluster

Kusto doesn't support custom `.show` commands, so
[`ingest-stats-functions.kql`](ingest-stats-functions.kql) adds
[stored functions](https://learn.microsoft.com/kusto/management/create-alter-function)
you can run in any query window:

| Command | Shows |
|---|---|
| `IngestStats(1h)` | Per table and kind: calls, succeeded, failed, failure %, MB, avg/p95 ms, retries, fallbacks |
| `IngestFailures(1h)` | Each failed call: time, table, kind, error type, retries, fallback, bytes |
| `IngestTimeline(1h, 5m)` | Calls, failures and MB per time bucket |
| `IngestAdvisorSuggestions(1d)` | Tuning tips raised by the SDK advisor |

All parameters are optional; the values shown are the defaults.

These are existing PoC helpers, not a new `IngestionInsights` API. Their
outcome and byte calculations still need review before production use.
For current signal semantics and query examples, use the
[customer telemetry guide](../ingest-v2/README-telemetry.md).

---

## What is recorded

The [customer telemetry guide](../ingest-v2/README-telemetry.md) documents
logical-call outcomes (`success`, `failure`, `cancelled`), submission latency,
stage/recovery timing, routing decisions and concurrency.

**Traces** use `OTELTraces`; root calls have `SpanName == "kusto.ingest"`.
Child spans share their root's `TraceID`.

**Metrics** use `OTELMetrics` and are exported every `METRIC_EXPORT_SECONDS`
(default 15s in this demo, 60s in the SDK). Direct Kusto export uses delta
counters and histograms, but cumulative active-operation snapshots. Histogram
rows include `_sum`, `_count`, `_min`, `_max` and cumulative-bound `_bucket`
rows. Follow the guide's aggregation examples rather than summing every
metric or applying percentiles to histogram averages.

**Advisor suggestions** are events on the trace rows
(`Events[].Name == "kusto.advisor.suggestion"`), also logged as warnings.

## Cleanup

```kql
.clear table TelemetryTest data
.clear table OTELTraces data
.clear table OTELMetrics data
```

## Troubleshooting

| Symptom | Fix |
| --- | --- |
| No rows after a minute | Check the batching policy from step 1; default delay is 5 minutes |
| `Forbidden` | The `az login` user needs ingest rights on the database |
| Streaming calls fail with "streaming ingestion is disabled" | Enable the streaming policy on the target table (step 1.3) |
| Queries return no rows | Widen the time range; check the selected cluster/database and allow for export and ingestion delays |
