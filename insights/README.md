# Ingestion insights functions

Shipping query assets for customer-owned Kusto ingestion telemetry. These
are separate from the temporary [demo module](../demo/README.md); the SDK
does not depend on that module.

## Install

Connect to the database containing your telemetry. You need permissions to
create the tables/functions and read the data.

1. If needed, run the commands in [setup-otel-tables.kql](setup-otel-tables.kql)
   separately. The optional batching-policy command changes telemetry-table
   ingestion latency; review it for your environment.
2. Run each `.create-or-alter function` command in
   [ingest-stats-functions.kql](ingest-stats-functions.kql) separately, in
   file order. Re-running them updates the functions.

The scripts use the default `OTELTraces` / `OTELMetrics` table names.
Telemetry must already be configured to reach this database; installing
functions does not enable export or change ingestion behavior.

## Start here

```kql
IngestionInsights(1d)
```

One row per target database/table, client kind, source type and submission
shape: observed completed calls, separate success/failure/cancellation/unknown
counts, successful-call trace latency, managed retries, selected paths,
queued recovery and observed terminal HTTP 429s. Percentages use all observed
completed calls as the denominator, including unknown outcomes.

```kql
IngestionFindings(1d)
```

Returns an observation, structured evidence and suggested investigation for
observed failures, terminal 429s, cancellations, retries, queued recovery,
slow successful calls, limited samples or incomplete/invalid metadata.
These query-time findings are not the SDK's rolling-window advisor and do
not automatically tune anything.

Lookback can be any positive timespan, such as `30m`, `6h` or `7d`. Both
functions default to one day. Filter comparable workloads:

```kql
IngestionInsights(6h)
| where Database == "e2e" and Table == "TelemetryTest"
| where ClientKind == "managed_streaming" and SourceType == "stream"
```

The default slow-call rule requires 20 valid successful-call trace durations
and successful trace p95 above 10000 ms. Override those investigation
settings, not SDK timeouts, using:

```kql
IngestionFindings(1d, 50, 5000.0)
```

Here, 50 is the minimum latency sample count and 5000 is the threshold in
milliseconds. Too few samples produce `limited_latency_sample`, not a
slow-call verdict. The minimum must be at least one, and the threshold must
be finite and positive; invalid parameters fail explicitly.

## Drill-down functions

| Function | Purpose |
|---|---|
| `IngestCalls(1d)` | Normalized root calls, metadata and trace/span IDs |
| `IngestFailures(1h)` | Terminal failures with stage, category and observed HTTP status |
| `IngestRouting(1d)` | Final route reasons and outcomes, including pre-selection termination |
| `IngestStageTimings(1d)` | Inclusive per-call timing groups from SDK-owned direct delta metrics |
| `IngestTimeline(1h, 5m)` | Separate call outcomes by completion-time bucket |
| `IngestAdvisorSuggestions(1d)` | SDK advisor events on observed completed root calls |
| `IngestStats(1h)` | Legacy per-kind summary |

Shown lookbacks/step are the defaults. All lookbacks and the timeline step
must be positive.

## Interpretation

- Trace functions use completed root spans named `kusto.ingest` with
  `ago(lookback) < EndTime <= now()`. They include calls that started before
  the window but completed in it. Child attempts/stages are not extra
  logical calls. Repeated rows are deduplicated by `(TraceID, SpanID)`; rows
  without either ID are excluded.
- Successful latency is `EndTime - StartTime` for successful calls with
  valid durations. It includes span overhead and is not the monotonic
  `kusto.ingest.duration` histogram measurement. Percentiles describe
  observed successful spans, not unsampled application calls.
- Missing outcomes remain unknown, not successes. Missing retry metadata
  reduces `RetrySamples`; `RetryAttempts` is null if no samples exist.
  `not_selected` does not report an optimistic initial kind as a selected
  path. Size/policy routing is not queued recovery.
- `IngestStageTimings` requires the current SDK-owned **direct delta
  exporter**. External cumulative metrics require reset-aware delta
  conversion first. Its window uses export timestamps, so its counts are
  not the same population as completion-window trace counts. Stage totals
  overlap and group counts are not attempt counts. Missing summary
  components produce nulls, not invented zero durations.
- Sampling, attribute dropping, delivery delay, retention and best-effort
  export affect observations. Customer-managed export must preserve the
  table, attribute and event schema. OTLP export alone does not store data
  in Kusto. Avoid combining identically named workload targets from
  different clusters.
- No data yields `no_observed_calls`, not a healthy verdict. Likewise,
  no matching findings does not prove health. Queued success means
  submission accepted, not final ingestion or query availability. Findings
  do not prove root cause, compute compression savings/cost, estimate a
  service backlog or infer configured concurrency.

The legacy helpers keep their original column names and add diagnostic
context. `IngestStats.AvgMs` / `P95Ms` now describe successful traces only.
Legacy `TotalMB`, `MB` and `Bytes` are SDK-reported source sizes, potentially
estimated or already encoded, **not measured transfer/billing data**.
Missing sizes stay null and `SourceSizeSamples` exposes coverage.
`IngestFailures.Permanent` is the legacy exception flag, not a query-derived
retryability guarantee.

See the [telemetry guide](../ingest-v2/README-telemetry.md) for instrument
boundaries and histogram-based latency analysis.
