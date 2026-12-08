# Ingestion telemetry

Customer guide to observing SDK submission latency through customer-managed
OpenTelemetry or direct export to your Kusto environment.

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
attempts contribute to the outer duration without additional histogram observations.
The timer excludes client construction, application buffering/serialization before
SDK entry, Java-future scheduling before the recorded coroutine starts, initial
span/instrument setup, and metric/advisor processing after the body.
**Queued success means submission accepted, not final ingestion or query availability.**
Separate status polling is not included. No stage-duration breakdown is added here.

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

This feature provides measurements and query examples only, not dashboards,
automatic tuning, alerts, or final-ingestion tracking.
