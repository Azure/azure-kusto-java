# Ingestion telemetry

Customer guide to observing SDK submission health, latency, bottlenecks, routing
and managed-streaming recovery through customer-managed OpenTelemetry or direct
export to your Kusto environment.

For query-based historical analysis, install the stored functions described in
[`insights/README.md`](../insights/README.md), then run `IngestionInsights(1d)`
for observed-call summaries or `IngestionFindings(1d)` for evidence-backed
investigation suggestions. Those summaries use completed root spans and
explicitly labeled trace latency, not this guide's monotonic duration histogram.
Stage metrics have a separate direct-delta drill-down.
The optional runnable demos live in [`demo/`](../demo/README.md), separately
from the SDK and shipping insights functions.

## SDK submission latency

When telemetry is enabled, `kusto.ingest.duration` is a histogram in **milliseconds**
with one observation per completed logical SDK call. It includes successful calls,
failures, and recognized cancellations; use `kusto.ingest.outcome` to analyze them
separately. Fast rejections must not be mistaken for healthy successful latency.

The timer surrounds the recorded ingestion body, using monotonic elapsed time:

| Path | Included work |
|---|---|
| Queued file/stream | In-call validation/preparation, configuration, compression/upload, and submission response |
| Queued blob reference(s) | In-call validation/configuration and submission response; no source-data upload |
| Streaming | In-call preparation and request/response |
| Managed streaming | The whole recorded path, including streaming attempts, retry waits, and queued routing/fallback |

Overlapping work is measured as elapsed time, not summed stage durations. Nested
attempts contribute to the outer duration without additional overall-duration observations.
The timer excludes client construction, application buffering/serialization before
SDK entry, Java-future scheduling before the recorded coroutine starts, initial
span/instrument setup, and metric/advisor processing after the body.
**Queued success means submission accepted, not final ingestion or query availability.**
Separate status polling is not included. Stage timing is described below.

Both `withOpenTelemetry(...)` (customer-owned OTel) and `withTelemetryToKusto(...)`
(SDK-owned direct export) use this same instrument and its attributes:
`kusto.ingest.outcome`, `kusto.ingest.client_kind` (stable client identity),
`kusto.ingest.kind` (effective path), `kusto.source.type`,
`kusto.ingest.submission_shape`, `kusto.database`, and `kusto.table`.
Compare similar workloads using these dimensions, rather than combining unrelated
sources or targets. Failure-only dimensions should not be used to select successes.

### Duration buckets and customer overrides

The recommended finite upper bounds, in milliseconds, are:

```text
0, 5, 10, 25, 50, 75, 100, 250, 500, 750, 1000, 2500,
5000, 7500, 10000, 30000, 60000, 120000, 300000
```

An unbounded overflow bucket retains calls longer than five minutes. These ranges
are not latency targets or timeouts. They preserve the previous OTel short-call
boundaries and distinguish uploads/recovery lasting longer than ten seconds.
Each attribute combination has 20 buckets; more detailed boundaries increase
aggregation memory and export volume.

The boundaries are **instrument advice**, not a forced OTel View. Customer-owned
OTel providers can override them for their latency requirements, for example when
building their provider (using their existing metric reader):

```kotlin
val provider = SdkMeterProvider.builder()
    .registerMetricReader(reader)
    .registerView(
        InstrumentSelector.builder()
            .setMeterName("com.microsoft.azure.kusto.ingest.v2")
            .setName("kusto.ingest.duration")
            .build(),
        View.builder()
            .setAggregation(
                Aggregation.explicitBucketHistogram(
                    listOf(100.0, 500.0, 1_000.0, 5_000.0, 30_000.0),
                ),
            )
            .build(),
    )
    .build()
val otel = OpenTelemetrySdk.builder().setMeterProvider(provider).build()
// Supply otel to withOpenTelemetry(...); the application owns its lifecycle.
```

The builder types above are from `io.opentelemetry.sdk.metrics`, with
`OpenTelemetrySdk` from `io.opentelemetry.sdk`. Views may also change aggregation
type or drop attributes: retain histogram aggregation and the dimensions needed
for analysis. Use observed bucket boundaries, not assumed defaults.

### Reading latency in customer-managed OTel

Calculate p50/p95/p99 from the aggregated histogram distribution using the
customer's OTel backend. Do not average instance/interval percentiles.
OTel explicit histogram bucket counts are **disjoint**, so prefix-sum through a
boundary before calculating its cumulative count.
For a threshold `T` that is an actual boundary:

```text
fraction slower than T = (total observations - observations at or below T)
                        / total observations
```

Use the same outcome, dimensions, and time window in numerator and denominator;
an empty window has no latency result. Percentiles are estimates within bucket
ranges, not exact durations. If a percentile falls in overflow, report "above the
largest finite boundary"; do not invent a finite value.

### Reading latency in direct Kusto export

`OTELMetrics` retains `_sum`, `_count`, `_min`, and `_max` summary rows and adds
`kusto.ingest.duration_bucket` rows. `MetricAttributes.le` is the inclusive upper
bound (or `+Inf`); `MetricValue` is already cumulative **across bounds**, so do not
prefix-sum it again. The owned exporter uses **delta time intervals**: sum matching
bucket rows across intervals/instances. Cumulative-across-time OTel data requires
reset-aware deltas first and must not be summed as if it were delta data.

The example below reports successful-call counts, fraction above one second, and
the finite bucket **upper bounds** containing p50/p95/p99 (not interpolated
percentiles). A null percentile bound means overflow: above 300000 ms with the
default advice. Use only a window with consistent bucket boundaries, including
1000 ms, across all producers; do not combine pre-change/default/custom layouts.
The window uses export timestamps, so calls near a window edge follow their
collection interval rather than an exact per-call completion timestamp.

```kql
let Buckets =
    OTELMetrics
    | where Timestamp > ago(1h)
    | where MetricName == "kusto.ingest.duration_bucket"
    | where MetricUnit == "ms"
    | where tostring(MetricAttributes["kusto.ingest.outcome"]) == "success"
    | where tostring(MetricAttributes["otel.aggregation.temporality"]) == "delta"
    | extend Db = tostring(MetricAttributes["kusto.database"]),
             TargetTable = tostring(MetricAttributes["kusto.table"]),
             ClientKind = tostring(MetricAttributes["kusto.ingest.client_kind"]),
             Kind = tostring(MetricAttributes["kusto.ingest.kind"]),
             SourceType = tostring(MetricAttributes["kusto.source.type"]),
             Shape = tostring(MetricAttributes["kusto.ingest.submission_shape"]),
             UpperBound = tostring(MetricAttributes.le)
    | summarize CumulativeCount = sum(MetricValue)
        by Window = bin(Timestamp, 5m), Db, TargetTable, ClientKind,
           Kind, SourceType, Shape, UpperBound;
let Totals =
    Buckets
    | where UpperBound == "+Inf"
    | project Window, Db, TargetTable, ClientKind, Kind, SourceType, Shape,
              Total = CumulativeCount;
Buckets
| join kind=inner Totals on Window, Db, TargetTable, ClientKind, Kind, SourceType, Shape
| where Total > 0
| extend BoundMs = iff(UpperBound == "+Inf", real(null), todouble(UpperBound))
| summarize Calls = take_any(Total),
            Within1s = sumif(CumulativeCount, BoundMs == 1000.0),
            P50UpperMs = minif(BoundMs, CumulativeCount >= 0.50 * Total),
            P95UpperMs = minif(BoundMs, CumulativeCount >= 0.95 * Total),
            P99UpperMs = minif(BoundMs, CumulativeCount >= 0.99 * Total)
    by Window, Db, TargetTable, ClientKind, Kind, SourceType, Shape
| extend FractionOver1s = (Calls - Within1s) / Calls
| project-away Within1s
| order by Window desc
```

## Shared bottleneck and recovery timing

Bottleneck analysis asks **where** time went; recovery analysis asks which work
belonged to **retries or queued fallback**. They share one timing model, not
separate copies of the same measurements.

`kusto.ingest.stage.duration` records inclusive elapsed stage time in milliseconds.
The existing `kusto.ingest.upload.duration` records the complete uploader call;
upload is **not duplicated** in the stage-duration histogram.

| Stage | Boundary |
|---|---|
| `validation` | Instrumented property preparation and validation blocks |
| `source_prepare` | Instrumented source opening, size checks, streaming reads and cleanup |
| `configuration` | Queued configuration-cache access and uploader container selection |
| `upload` | Complete uploader call, including preparation, configuration, compression/transfer and storage retries; uses `kusto.ingest.upload.duration` |
| `queued_submit` | Queued request through response/error handling |
| `streaming_request` | Streaming request through response/error handling |
| `retry_wait` | Actual managed-streaming retry delay, including scheduling delay; excludes policy callbacks and stream reset |

These are not an exhaustive, non-overlapping timeline. Validation may contain
configuration access; upload contains configuration and source preparation.
Compression and transfer can overlap. **Do not add inclusive parent/child times,
sum stage percentiles, or label overall duration minus stage totals as retry
time.** Slow upload alone does not establish whether CPU, source reads or the
network is responsible.

### Execution groups and outcomes

Each executed stage is timed once. Repeated executions in a logical call are
accumulated by the following bounded dimensions, then exported at call completion:

| Attribute | Meaning |
|---|---|
| `kusto.ingest.stage` | Stage from the table above |
| `kusto.ingest.attempt.phase` | `initial`, `retry`, or `fallback` |
| `kusto.ingest.stage.kind` | Concrete stage path: `streaming` or `queued`; `shared` for managed preparation/inter-attempt work outside a concrete path |
| `kusto.ingest.stage.outcome` | Stage execution result: `success`, `failure`, or recognized `cancelled` |
| `kusto.ingest.outcome` | Final outcome of the logical SDK call |

`initial` includes ordinary queued calls and managed calls routed directly to
queued ingestion by size/policy. **Direct queued routing is not recovery fallback.**
`retry` identifies managed-streaming attempts after the first and actual retry
waits. `fallback` identifies queued work performed after streaming fails.
`kusto.ingest.kind` continues to describe the logical call's final effective path;
use `kusto.ingest.stage.kind` to identify earlier streaming work in a queued result.
Shared preparation is not optimistically labeled streaming before routing is known.
The stable client/source/target attributes remain available.

For each logical call and distinct execution group, a histogram receives **one
observation equal to the group's total elapsed time**. Unexecuted stages produce
no observation. For example, two failed streaming retries contribute to one
`streaming_request/retry/failure` observation containing their combined time.
Initial failed streaming, successful retries and queued fallback have separate
groups. A percentile of these observations describes per-call group totals,
**not individual attempt latency**. Histogram counts count calls with that group,
not attempts; do not sum them to obtain logical-call or retry counts.

Child spans named `kusto.ingest.stage.<stage>` retain individual executions and
parentage under the logical call/attempt. Use the trace for a single call's
timeline or individual attempt durations. Stage spans carry their execution
outcome; the root span and completed-call metrics carry the final call outcome.
There is no attempt number, operation ID or exception message in timing labels.

A successful call can have `stage.outcome=failure` on an earlier attempt and
`kusto.ingest.outcome=success` overall. Those are recovered failures, not extra
failed logical calls. Terminal error categories/status codes are not copied onto
unrelated stages. The existing logical-call count and overall-duration histogram
still receive exactly one observation per call.

### Recovery coverage and upload compatibility

Retry-specific timing covers the **managed-streaming retry loop** and its explicit
waits. It does not expose retries hidden inside HTTP or Azure Storage clients.
SDK uploader retries remain included in the upload envelope but are not separately
attributed by this model. Zero/skipped delays and exhausted policies produce no
wait observation. Cancellation during an actual wait retains elapsed wait time.
Policy callbacks, stream reset, routing decisions and other uninstrumented work
can contribute only to the overall duration.

Recovery duration is not automatically avoidable waste. Selecting `phase=retry`
shows repeated streaming work/waits; selecting `phase=fallback` shows queued
recovery work. These are elapsed times, not additional bytes, CPU usage or cost.

Upload timing retains its complete-uploader boundary, now includes failed and
cancelled uploads, and is exported when the logical call finishes. Older data
recorded only successful uploader completions, with fewer attributes. Filter
`kusto.ingest.stage.outcome=success` for successful-upload comparisons, and do not
mix old and new series as if they were identical.

Both timing histograms use the same recommended duration boundaries as overall
duration. Customer OTel Views can override each instrument independently.
In direct Kusto export their `_sum`, `_count` and `_bucket` rows use the existing
schema and bucket semantics. No second recovery-duration metric is added.

### Comparing stage and recovery groups in Kusto

For SDK-owned direct export, this example aggregates delta-interval summary rows
from the current timing model. `MeanGroupMs` is a mean per-call group total,
not a per-attempt mean. Each group count includes only calls executing that group.
Filter `CallOutcome == "success"` to study recovery within successful calls,
or `Phase == "retry"` / `Phase == "fallback"` for those execution roles.

```kql
OTELMetrics
| where Timestamp > ago(1h) and MetricUnit == "ms"
| where MetricName in (
    "kusto.ingest.stage.duration_sum", "kusto.ingest.stage.duration_count",
    "kusto.ingest.upload.duration_sum", "kusto.ingest.upload.duration_count")
| where isnotempty(tostring(MetricAttributes["kusto.ingest.stage"]))
| extend Stage = tostring(MetricAttributes["kusto.ingest.stage"]),
         Phase = tostring(MetricAttributes["kusto.ingest.attempt.phase"]),
         StageOutcome = tostring(MetricAttributes["kusto.ingest.stage.outcome"]),
         CallOutcome = tostring(MetricAttributes["kusto.ingest.outcome"]),
         StageKind = tostring(MetricAttributes["kusto.ingest.stage.kind"]),
         ClientKind = tostring(MetricAttributes["kusto.ingest.client_kind"]),
         Db = tostring(MetricAttributes["kusto.database"]),
         TargetTable = tostring(MetricAttributes["kusto.table"]),
         SourceType = tostring(MetricAttributes["kusto.source.type"]),
         Shape = tostring(MetricAttributes["kusto.ingest.submission_shape"])
| summarize TotalGroupMs = sumif(MetricValue, MetricName endswith "_sum"),
            CallsWithGroup = sumif(MetricValue, MetricName endswith "_count")
    by Stage, Phase, StageOutcome, CallOutcome, StageKind, ClientKind,
       Db, TargetTable, SourceType, Shape
| where CallsWithGroup > 0
| extend MeanGroupMs = TotalGroupMs / CallsWithGroup
| order by TotalGroupMs desc
```

Only use that summary query for the SDK-owned delta exporter; externally exported
cumulative series require reset-aware delta conversion first. For percentiles,
use histogram buckets as described above, retaining the stage/group dimensions
and selecting the appropriate instrument. Do not mix different bucket layouts.

## Why a call used streaming or queued ingestion

`kusto.ingest.route.reason` explains the last routing decision observed in a
logical call. It is included on the existing `kusto.ingest.count`,
`kusto.ingest.duration`, and root span. There is no additional routing counter.
Use it together with the stable `kusto.ingest.client_kind`, effective
`kusto.ingest.kind`, and final `kusto.ingest.outcome`.

| Reason | Meaning |
|---|---|
| `explicit_client` | Application directly used a queued or streaming client |
| `streaming_selected` | Managed client selected streaming; it may subsequently retry streaming |
| `size_threshold` | Managed client's existing local-source size check selected queued ingestion |
| `policy_selected` | Managed policy selected queued before a streaming attempt |
| `streaming_recovery` | Managed client selected queued after unsuccessful streaming |
| `not_selected` | Managed call ended before selecting a path, for example during source/property preparation |

These are **selection reasons, not confirmations of a successful HTTP request**.
A selected path can fail or be cancelled during preparation/submission. Filter
by `kusto.ingest.outcome` when comparing successful submissions. With
`not_selected`, do not treat the existing optimistic `kusto.ingest.kind` value
as evidence that a request occurred; inspect executed stages/spans instead.

The local-source size decision uses the SDK's existing `InputStream.available()`
check against its configured size factor. That is not a reliable total-payload
measurement for every stream. Blob references do not use that local-stream check.
Telemetry reports the decision actually made; it does not read the source again,
change thresholds, or change which policy checks run.

`policy_selected` describes the policy's observed choice, not its internal
reason. A policy can, for example, remember a prior service condition or use
application-specific rules. No explanation such as "streaming disabled" is
inferred from a final exception message. Likewise, `streaming_recovery` does not
assert a specific exhaustion/permanence classification.

### Routing history and recovery

Only the root span emits `kusto.ingest.route` events. Each event contains
`kusto.ingest.route.reason` and the selected `kusto.ingest.kind`.
Nested clients do not reclassify managed work as `explicit_client`, and streaming
retries do not add routing decisions when the selected path has not changed.
For example:

```text
streaming_selected (streaming) -> streaming_recovery (queued)
```

The final count/duration/span reason is `streaming_recovery`, even if queued
fallback fails. A call routed directly to queued ingestion by size or policy has
only that initial selection event and is **not** counted as a recovery fallback.
A pre-selection failure has `not_selected` and no route event.

Use the shared stage/recovery measurements to inspect time spent in the selected
paths. Routing adds context rather than another copy of those measurements.
Compare similar sources/targets; differences between routing groups alone do
not prove that choosing another route would improve latency or reduce cost.

### Routing analysis in Kusto

With the SDK-owned direct delta exporter, count calls by final reason and outcome:

```kql
OTELMetrics
| where Timestamp > ago(1h) and MetricName == "kusto.ingest.count"
| extend Reason = tostring(MetricAttributes["kusto.ingest.route.reason"]),
         ClientKind = tostring(MetricAttributes["kusto.ingest.client_kind"]),
         Kind = tostring(MetricAttributes["kusto.ingest.kind"]),
         Outcome = tostring(MetricAttributes["kusto.ingest.outcome"]),
         Db = tostring(MetricAttributes["kusto.database"]),
         TargetTable = tostring(MetricAttributes["kusto.table"]),
         SourceType = tostring(MetricAttributes["kusto.source.type"])
| where isnotempty(Reason)
| summarize Calls = sum(MetricValue)
    by Reason, ClientKind, Kind, Outcome, Db, TargetTable, SourceType
| order by Calls desc
```

Older telemetry without the new attribute is excluded, not treated as an unknown
SDK decision. Customer-managed cumulative counters require reset-aware deltas
instead of summing raw cumulative values. The same reason attribute can be used
to group overall-duration histograms in either delivery mode.

For individual decisions, the direct exporter retains root events in
`OTELTraces.Events`:

```kql
OTELTraces
| where StartTime > ago(1h) and SpanName == "kusto.ingest"
| mv-expand Event = Events
| where tostring(Event.Name) == "kusto.ingest.route"
| project TraceID, SpanID, DecisionTime = todatetime(Event.Timestamp),
          Reason = tostring(Event.Attributes["kusto.ingest.route.reason"]),
          SelectedKind = tostring(Event.Attributes["kusto.ingest.kind"])
| order by TraceID asc, DecisionTime asc
```

## Evaluating application concurrency

This capability reuses existing metrics; it adds no concurrency instrument or
automatic concurrency controller. Run ingestion calls normally with telemetry
enabled, then vary **application-controlled parallelism** in separate comparable
runs. Keep source sizes/formats, client kind, target, request shape and other
configuration as consistent as possible. Record each run's parallelism and time
window in your experiment notes; parallelism is not inferred from the metrics.

| Existing signal | Interpretation |
|---|---|
| `kusto.ingest.active_operations` | Currently unfinished instrumented logical SDK calls |
| `kusto.ingest.count` by outcome | Completed calls; derive successful submission calls/sec and failure/cancellation rates |
| `kusto.ingest.duration` by outcome | Latency distribution; compare successful-call p50/p95/p99 separately from fast failures |
| Failure stage/category/observed status | Diagnose terminal errors, including observed terminal HTTP 429 responses |
| Stage/recovery timings | Locate additional time, including managed-streaming retries and explicit waits |
| Client kind and route reason | Keep workload comparisons meaningful if routes differ |

One logical call occupies one active slot from the recorded start until its
body completes, fails or is cancelled. Nested streaming attempts and queued
fallback share that slot, including time spent waiting for retries. Concurrent
logical calls occupy independent slots; completing one must not clear another.
Completion updates the same attribute series that start incremented, even if a
managed call's final effective route changes to queued.

The active metric is a **cumulative up/down sum representing current state**, not
a monotonic call counter or a delta of work started in an interval. Do not sum
its values across collection times. Do not calculate a rate from it.
For managed streaming its `kusto.ingest.kind` label reflects the initial recorder
kind, not the eventual route; use stable client/source/target dimensions when
correlating it with completed-call metrics. It has no final-outcome or route-reason
attribute, since those are not known when the call starts.

Active calls are not CPU-active threads, upload-worker counts, a configured SDK
limit, or Kusto's service backlog. Periodic collection can miss short-lived peaks;
an observed zero does not mean no calls ran between exports. Incomplete calls
appear in active state but have no completed count/duration sample yet. A crashed
producer cannot export its final decrement; stale state is not evidence that work
is still running.

### Comparing runs

For example, compare parallelism 5, 10 and 20 over steady-state windows, excluding
warm-up and drain. If successful calls/sec plateaus while successful-call p95,
terminal throttling or recovery time increases, lower parallelism may be worth
testing. This is diagnostic evidence, not proof of a server capacity limit.
Calls/sec is not rows/sec or bytes/sec; larger sources or multi-source requests
can make call-rate comparisons misleading.

In customer-managed OTel, derive completion rates using your backend's
temporality-aware counter functions, and calculate latency percentiles from
histogram distributions rather than averaging exported percentiles.
Terminal HTTP 429 counts do **not** count every throttled attempt: recovered
throttling can occur inside successful calls. Use recovery telemetry and traces
as complementary evidence; hidden transport/storage retries remain unclassified.

For the SDK-owned direct **delta** exporter, the following query reports
completion rates for full one-minute export-time windows. Adjust the window to
cover several configured export intervals; short windows can be uneven because
observations are assigned to collection timestamps, not individual completions.
Constrain the experiment to the same producers/workload in each run.

```kql
let Window = 1m;
let WindowSeconds = 60.0;
OTELMetrics
| where Timestamp > ago(1h)
| where MetricName == "kusto.ingest.count"
| extend TimeWindow = bin(Timestamp, Window),
         Outcome = tostring(MetricAttributes["kusto.ingest.outcome"]),
         Status = tolong(MetricAttributes["http.response.status_code"]),
         ClientKind = tostring(MetricAttributes["kusto.ingest.client_kind"]),
         Db = tostring(MetricAttributes["kusto.database"]),
         TargetTable = tostring(MetricAttributes["kusto.table"]),
         SourceType = tostring(MetricAttributes["kusto.source.type"]),
         Shape = tostring(MetricAttributes["kusto.ingest.submission_shape"])
| where TimeWindow > bin(ago(1h), Window) and TimeWindow < bin(now(), Window)
| summarize Completed = sum(MetricValue),
            Successful = sumif(MetricValue, Outcome == "success"),
            Failed = sumif(MetricValue, Outcome == "failure"),
            Cancelled = sumif(MetricValue, Outcome == "cancelled"),
            Terminal429 = sumif(MetricValue, Outcome == "failure" and Status == 429)
    by TimeWindow, ClientKind, Db, TargetTable, SourceType, Shape
| where Completed > 0
| extend SuccessfulCallsPerSecond = Successful / WindowSeconds,
         FailureFraction = Failed / Completed,
         CancellationFraction = Cancelled / Completed,
         Terminal429Fraction = Terminal429 / Completed
| order by TimeWindow asc
```

Missing windows are not automatically zeros: there may have been no completions,
no export, or an export failure. The denominator includes all completed logical
calls, including cancellations. Use the earlier duration-bucket example for
successful-call latency over matching dimensions/windows; no new duration metric
is necessary.

For active operations, inspect collection snapshots rather than summing over
time. This query deliberately requires **one producer per telemetry destination
or an additional filter that identifies a single producer**. The SDK-owned default
resource does not guarantee a unique process/instance identity; grouping identical
resource attributes cannot reliably separate multiple producers.

```kql
OTELMetrics
| where Timestamp > ago(1h)
| where MetricName == "kusto.ingest.active_operations"
// Restrict to one producer before using this query.
| extend ClientKind = tostring(MetricAttributes["kusto.ingest.client_kind"]),
         Db = tostring(MetricAttributes["kusto.database"]),
         TargetTable = tostring(MetricAttributes["kusto.table"]),
         SourceType = tostring(MetricAttributes["kusto.source.type"]),
         Shape = tostring(MetricAttributes["kusto.ingest.submission_shape"]),
         InitialKind = tostring(MetricAttributes["kusto.ingest.kind"]),
         Compression = tostring(MetricAttributes["kusto.source.compression"])
| project Timestamp, ClientKind, Db, TargetTable, SourceType, Shape,
          InitialKind, Compression, ActiveCalls = MetricValue
| order by Timestamp asc
```

Each row is one exported attribute-series snapshot, not an experiment-wide
concurrency peak. Customer-managed OTel can use unique resource identities and
backend-aware last-value/freshness handling to combine distinct live producers;
never blindly sum historical samples or mix stale instances.

These features provide measurements and query examples only, not dashboards,
automatic tuning, alerts, or final-ingestion tracking.
