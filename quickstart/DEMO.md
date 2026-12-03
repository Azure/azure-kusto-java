# Demo: ingest-v2 telemetry in an Azure Data Explorer dashboard

What you get:

- A Java app that keeps ingesting test data through all three ingest-v2
  clients: **queued**, **streaming** and **managed streaming**.
- The same app writing **its own telemetry** (one trace row per ingest call,
  plus metrics) into ADX — no collector, agent or Grafana needed.
- A ready-made ADX dashboard (4 pages, 19 tiles) on top of that data.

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

Each line of output shows which client was used and how the data actually
landed, e.g. `managed → landed as STREAMING`. `FAILURE_RATE` sends that share
of calls to a table that doesn't exist, so the error tiles have something to
show.

## 3. Check the data arrived

About 20–40 seconds after the first ingest:

```kql
OTELTraces
| where StartTime > ago(15m) and SpanName == "kusto.ingest"
| summarize Calls = count() by Kind = tostring(TraceAttributes["kusto.ingest.kind"]),
                               Outcome = tostring(TraceAttributes["kusto.ingest.outcome"])
```

`Calls` should match the number of ingestions the demo printed — each call is
recorded exactly once. Or run `VerifyTelemetryData` (same `mvn exec:java`
pattern) for a printed summary.

## 4. Import the dashboard

https://dataexplorer.azure.com/dashboards → **New dashboard** → **Import
dashboard from file** → pick
[`adx-dashboard-telemetry.json`](adx-dashboard-telemetry.json) → **Create**.

The file points at `sdkse2etestppe.westus2` / `e2e`. For another cluster,
change the data source in the dashboard (**Data sources** → edit), or edit
`clusterUri` / `database` in the JSON before importing.

| Page | Tiles |
| --- | --- |
| Overview | Ingestions, success rate, P95 latency, MB sent; calls/min and P50/P95 latency by kind; kind split; per-table summary |
| Reliability | Failures by error type; retries and fallbacks to queued; error breakdown; recent failures |
| Cost & Advisor | MB/min by kind; average payload size; blob upload time; bytes wasted on failed streaming attempts; advisor suggestions |
| Traces | Every recent call (kind, outcome, duration, size, retries, fallback, operation id); inner calls made by managed streaming |

Every tile's KQL is also in [`dashboard-queries.kql`](dashboard-queries.kql).

## 5. Query from the cluster (no dashboard)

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

---

## What is recorded

**One trace row per ingest call** (`OTELTraces`, `SpanName == "kusto.ingest"`),
with these keys in `TraceAttributes`:

| Key | Meaning |
| --- | --- |
| `kusto.database`, `kusto.table` | Target |
| `kusto.ingest.kind` | How the data actually went in: `streaming` or `queued` (managed streaming that fell back shows `queued`) |
| `kusto.ingest.outcome` | `success` / `failure` |
| `kusto.error.type`, `kusto.error.permanent` | On failure |
| `kusto.ingest.retries` | Extra streaming attempts made by managed streaming |
| `kusto.ingest.fallback_to_queued` | Managed streaming switched to queued |
| `kusto.source.bytes`, `kusto.source.type`, `kusto.source.compression` | What was sent |
| `kusto.ingest.operation_id` | Service operation id (queued only returns one when tracking is enabled) |

Managed streaming also writes one child row per inner attempt
(`kusto.ingest.streaming` / `kusto.ingest.queued`), linked by `TraceID`.

**Metrics** (`OTELMetrics`) are exported every `METRIC_EXPORT_SECONDS`
(default 60s in the SDK). Each row holds the change since the previous export,
so add them up with `sum()`. Histograms appear as `<name>_sum`, `_count`,
`_min`, `_max`. Names: `kusto.ingest.count`, `.duration`, `.errors`,
`.active_operations`, `.bytes.source`, `.bytes.wasted`, `.upload.duration`,
`.suggestion.count`.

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
| Dashboard tiles empty | Widen the time range; check the data source points at your cluster/database |
