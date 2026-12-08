# Demo: query ingest-v2 telemetry in Azure Data Explorer

## Folder ownership

This is temporary feature-development material, isolated from the SDK and
the upstream `quickstart` / `samples` modules. Maven includes it only with
`-Pdemo`; the demo artifact is not deployed.

| Location | Purpose |
|---|---|
| `src/main/java/.../demo/telemetry/` | Telemetry, advisor, continuous-ingestion and verification demos |
| `src/main/java/.../demo/selftuning/` | Experimental routing/compression A/B demo, not SDK automatic tuning |
| `src/main/java/.../demo/poc/` | Separate legacy-SDK fallback investigation |
| `scripts/` | Live demo launchers and presentation walkthrough |
| `config/telemetry.env` | Demo-only endpoint, target and run settings |
| [selftuning/README.md](selftuning/README.md) | Notes for the separate self-tuning experiment |
| [../insights/](../insights/) | Shipping KQL functions and table setup; not temporary demo code |

SDK implementation/tests remain in `ingest-v2`. Removing the demo later
requires removing this directory and the `demo` profile from the root POM,
not removing telemetry, advisor support or insights functions.

What you get:

- A Java app that keeps ingesting test data through all three ingest-v2
  clients: **queued**, **streaming** and **managed streaming**.
- The same app writing **its own telemetry** (one trace row per ingest call,
  plus metrics) into ADX — no collector, agent or Grafana needed.
- `IngestionInsights(1d)` for measured summaries and
  `IngestionFindings(1d)` for observations, evidence and suggested investigation.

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
   [`setup-otel-tables.kql`](../insights/setup-otel-tables.kql). It creates `OTELTraces`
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
4. Run each `.create-or-alter function` command in
   [`ingest-stats-functions.kql`](../insights/ingest-stats-functions.kql) **separately, in
   file order**, in the database holding your telemetry. You need permission
   to create functions. Re-running these commands updates the insights functions;
   it does not change SDK behavior or enable automatic tuning.

> **Shared test clusters:** some shared databases (e.g. the SDK `e2e` test DB)
> run a cleanup job that sets an auto-delete policy on tables it doesn't own,
> and Kusto then drops them. If queries start failing with
> `General_BadRequest`, check `.show journal | where EntityName startswith "OTEL"`
> and re-run the setup.

## 2. Run the demo

Edit [`config/telemetry.env`](config/telemetry.env) (cluster, database,
duration) and run from the repository root:

```bash
bash demo/scripts/setup-telemetry.sh
```

Or run the steps by hand from the repo root:

```bash
mvn -q -Pdemo -pl demo -am install -DskipTests
export DM_CONNECTION_STRING=https://ingest-<cluster>.<region>.kusto.windows.net
export KUSTO_DB=e2e KUSTO_TABLE=TelemetryTest
export DURATION_MINUTES=5 INTERVAL_SECONDS=10 FAILURE_RATE=0.1
mvn -q -Pdemo -pl demo exec:java \
  -Dexec.mainClass=com.microsoft.azure.kusto.demo.telemetry.ContinuousIngestDemo
```

Each line of output shows which client was used and the submission path,
e.g. `managed → submitted via STREAMING`. Queued submission success does not
confirm final ingestion. `FAILURE_RATE` sends that share of calls to a table
that doesn't exist to exercise failure diagnostics; queued failures may occur
after SDK submission and are outside this telemetry's scope.

Other entry points use the same Maven command with a different
`-Dexec.mainClass`:

| Class under `com.microsoft.azure.kusto.demo` | Purpose |
|---|---|
| `telemetry.TelemetrySampleApp` | Customer-owned OTel logging or OTLP export |
| `telemetry.AdvisorDemo` | Exercise SDK advisor suggestions |
| `telemetry.VerifyTelemetryData` | Create/verify telemetry tables and print queries |
| `telemetry.IngestV2WithTelemetry` | Compare owned, external and disabled telemetry wiring |
| `selftuning.SelfTuningDemo` | Separate routing/compression experiment; supports `SELFTUNE_DRY_RUN=1` |
| `poc.ManagedStreamingFallbackPoc` | Legacy SDK database/table streaming-policy investigation |

Entry points have different required settings; see each class's usage notes.
Except for the self-tuning dry run, the ingestion demos make real calls and
write data. The Java verifier can also create tables; it is not read-only.
The optional presentation launcher is `bash demo/scripts/lt-demo.sh`.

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

## 4. Get insights through functions

Kusto doesn't support custom `.show` commands, so
[`ingest-stats-functions.kql`](../insights/ingest-stats-functions.kql) adds
[stored functions](https://learn.microsoft.com/kusto/management/create-alter-function)
you can run in a query window connected to your telemetry database:

The shipping [insights guide](../insights/README.md) describes installation
and usage independently of this demo module.

```kql
IngestionInsights(1d)
```

This returns one row per target database/table, client kind, source type and
submission shape. It includes observed completed calls, separate success /
failure / cancellation / unknown counts, successful-call trace latency,
managed retry metadata, selected paths, queued recovery and observed terminal
HTTP 429 counts. `FailurePct` and `CancellationPct` use all observed completed
calls as the denominator, including calls with unknown outcomes.

```kql
IngestionFindings(1d)
```

Each finding has `FindingId`, `Severity`, `Observation`, structured `Evidence`
and `SuggestedAction`, alongside the target/workload dimensions. Findings
identify observed submission failures, terminal 429s, cancellations, managed
retries, queued recovery, slow successful calls, limited latency samples and
incomplete metadata. They are **query-time observations**, distinct from the
SDK's rolling-window advisor suggestions. They do not automatically change
concurrency, routing, retries, compression or timeouts.

For example, `queued_recovery` reports how many calls selected queued recovery
and how many completed SDK submission successfully. It does not claim that
the data became queryable, that routing was wrong or that recovery was
avoidable waste.

Scope results to a comparable workload:

```kql
IngestionInsights(1d)
| where Database == "e2e" and Table == "TelemetryTest"
| where ClientKind == "managed_streaming" and SourceType == "stream"
```

The slow-call finding defaults to at least **20 valid successful-call trace
durations** and successful trace p95 above **10000 ms**. These are demo
investigation settings, not service limits or universal tuning advice:

```kql
IngestionFindings(1d, 50, 5000.0)
| where Database == "e2e" and Table == "TelemetryTest"
```

This requires 50 valid successful latency samples and uses a 5000 ms
threshold. Small samples still appear in the summary, but generate
`limited_latency_sample` instead of a slow-call finding.

### Drill down into the evidence

| Command | Shows |
|---|---|
| `IngestCalls(1d)` | Normalized root calls, outcome, final route, retries and trace/span IDs |
| `IngestFailures(1h)` | Terminal failures with stage, category, observed HTTP status and correlation IDs |
| `IngestRouting(1d)` | Calls by final routing reason, selected kind and outcome |
| `IngestStageTimings(1d)` | Inclusive per-call timing groups by stage, initial/retry/fallback phase and execution outcome |
| `IngestTimeline(1h, 5m)` | Separate call outcomes per completion-time bucket |
| `IngestAdvisorSuggestions(1d)` | SDK advisor events on observed completed root calls |
| `IngestStats(1h)` | Legacy per-kind summary with separate outcomes and successful trace latency |

Lookbacks are optional: `IngestStats`, `IngestFailures` and `IngestTimeline`
default to one hour; the other functions default to one day. The timeline
step defaults to five minutes. Lookback and step must be positive;
`minimumLatencySamples` must be at least one and `slowSuccessfulP95Ms` must
be finite and positive. Invalid parameters fail rather than returning an
apparently healthy empty result.

The older helpers retain their original column names and add diagnostic
context. `IngestStats.AvgMs` / `P95Ms` now describe successful traces only;
cancellation and unknown outcomes are separate from success. Legacy `TotalMB`,
`MB` and `Bytes` are SDK-reported source-size metadata, which can be estimated
or refer to already-encoded input. They are **not measured transferred bytes,
compression savings or billing data**; missing sizes remain null and summary
coverage is exposed as `SourceSizeSamples`. The new insights/findings do not
use those byte estimates. `IngestFailures.Permanent` is the legacy exception
flag, not a query-derived retryability guarantee.

### Interpretation and boundaries

- **Observed calls, not guaranteed application totals.** Trace functions
  select completed root spans named `kusto.ingest`, using
  `ago(lookback) < EndTime <= now()`. A long-running call that started before
  the window is included if it completed inside it. Child attempts/stages
  are not additional logical calls. Repeated root rows are deduplicated by
  `(TraceID, SpanID)`; rows without either identity are excluded.
- **Successful latency is trace latency.** `Successful*TraceMs` uses
  `EndTime - StartTime` for successful root calls with valid durations.
  Span setup/finalization, metric processing and advisor overhead can make
  it differ from the monotonic `kusto.ingest.duration` histogram. These
  percentiles describe observed spans; they are not computed from histogram
  averages and are not estimates of unsampled calls.
- **Missing is not success or zero retries.** Unknown/missing outcomes stay
  `unknown`; missing retry metadata is reflected by `RetrySamples`, and
  `RetryAttempts` is null when no retry samples exist. Partial metadata
  produces a finding. Calls ending before routing retain
  `RouteReason == "not_selected"` rather than reporting an optimistic path
  as an actual selection. Size/policy routing is not queued recovery.
- **Independent data populations.** `IngestStageTimings` is only for the
  current SDK-owned **direct delta metric exporter**. Its window uses metric
  export timestamps, not span completion timestamps. Do not join its group
  counts to trace counts as if they were the same population. External
  cumulative metrics need reset-aware delta conversion first. Stage totals
  overlap and counts describe calls with a group, not individual attempts.
  Missing summary components produce null timing/count values rather than
  invented zero durations.
- **Delivery and scope.** Sampling, attribute dropping, delayed export,
  retention and best-effort delivery can affect results. The trace functions
  also work with customer-managed export only when it preserves this table,
  attribute and event schema. Query the actual telemetry database; OTLP
  export by itself does not put telemetry in Kusto. Keep workloads comparable
  and avoid mixing identically named targets from different workload clusters.
- **No unsupported inference.** An empty summary yields a
  `no_observed_calls` finding, not a healthy verdict. No matching findings
  likewise does not prove health. Findings do not diagnose root cause,
  measure compression savings/cost, estimate an ingestion-service backlog,
  infer configured parallelism or confirm final queued ingestion.

The [customer telemetry guide](../ingest-v2/README-telemetry.md) documents
the underlying instruments and histogram-based latency analysis.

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
