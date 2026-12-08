# Self-Tuning Ingestion — Live POC (ingest-v2)

A 5-minute, leadership-ready demo that shows the **measurable** value of
self-tuning the Java ingest-v2 SDK. Runs against a real ADX cluster and
prints a side-by-side A/B scoreboard.

This is a branch-only experiment in the optional `demo` module, not SDK
automatic tuning or the production `IngestionAdvisor`. Run Maven commands
below from the repository root.

## What it shows

| Feature | What it does | Why customers care |
|---|---|---|
| **Adaptive Router** | Chooses streaming vs queued *before* sending, using payload size + per-table fallback memory. | Eliminates wasted streaming attempts → less latency, fewer retries, lower bill. |
| **Compression Auto-Select** | Sniffs payload bytes, recognizes already-compressed data (gzip/parquet/orc/avro/zip), and auto-gzips highly-compressible text. | Stops customers from gzipping Parquet (CPU waste); stops customers from shipping uncompressed JSON (bandwidth waste). |
| **Decision Telemetry** | Every decision is logged with a one-line "why". | Earns trust — leadership can see the SDK explaining itself. |

## Default target

Hard-wired to the SDK team's PPE cluster:

```
cluster   : https://ingest-sdkse2etestppe.westus2.kusto.windows.net
database  : e2e
table     : SelfTuningPocSink
```

Override any of these with `SELFTUNE_DM_URL`, `SELFTUNE_DB`, `SELFTUNE_TABLE`.

## Pre-reqs

1. `az login` (uses `AzureCliCredential`).
2. The target table exists with a permissive schema. A 3-column CSV-shaped
   table works for every payload in the demo:
   ```kql
   .create table SelfTuningPocSink (Id:string, Value:string, Note:string)
   .alter table SelfTuningPocSink policy streamingingestion enable
   ```
3. Build the optional demo module and its SDK dependencies:
   ```bash
   mvn -Pdemo -pl demo -am install -DskipTests
   ```

## Run the live A/B

```bash
mvn -Pdemo -pl demo exec:java \
  -Dexec.mainClass=com.microsoft.azure.kusto.demo.selftuning.SelfTuningDemo
```

For a clean leadership view, hide the per-decision logs:

```bash
SELFTUNE_QUIET=1 mvn -Pdemo -pl demo exec:java \
  -Dexec.mainClass=com.microsoft.azure.kusto.demo.selftuning.SelfTuningDemo
```

## Rehearse offline (no cluster needed)

```bash
SELFTUNE_DRY_RUN=1 mvn -Pdemo -pl demo exec:java \
  -Dexec.mainClass=com.microsoft.azure.kusto.demo.selftuning.SelfTuningDemo
```

In dry-run mode the routing/compression decisions and bytes-on-wire numbers
are real (they only depend on the workload + advisor logic). Latency is
simulated as 0 — useful for rehearsing the pitch when you don't have a
cluster handy.

## What you'll see

A workload of 30 ingestions (10 small CSV, 5 oversized CSV, 5 already-gzipped,
5 parquet-shaped, 5 highly-compressible JSON) is run twice — once with
defaults, once with the smart router. Output ends with:

```
╔════════════════════════════════════════════════════════════════════╗
║                    SELF-TUNING A/B SCOREBOARD                      ║
╚════════════════════════════════════════════════════════════════════╝
│ metric                           │ BASELINE     │ SMART        │ delta      │
├──────────────────────────────────┼──────────────┼──────────────┼────────────┤
│ requests                         │ 30           │ 30           │ +0         │
│ successes                        │ 30           │ 30           │ +0         │
│ streaming chosen                 │ 25           │ 10           │ -15        │
│ queued chosen                    │ 5            │ 20           │ +15        │
│ streaming->queued fallbacks      │ 10           │ 0            │ -10        │
│ compression skipped              │ 0            │ 10           │ +10        │
│ compression applied              │ 0            │ 5            │ +5         │
├──────────────────────────────────┼──────────────┼──────────────┼────────────┤
│ raw bytes                        │ 47.3 MB      │ 47.3 MB      │ +0 B       │
│ on-wire bytes                    │ 47.3 MB      │ 8.1 MB       │ -39.2 MB   │
│ wasted bytes                     │ 32.5 MB      │ 0 B          │ -32.5 MB   │
└──────────────────────────────────┴──────────────┴──────────────┴────────────┘
┌─ HEADLINE ────────────────────────────────────────────────────────┐
│  39.2 MB less data on the wire                                   │
│  32.5 MB less wasted on doomed streaming attempts                │
│  10 fewer streaming->queued fallbacks                            │
│  450 ms lower average ingestion latency                          │
└──────────────────────────────────────────────────────────────────┘
```

(Numbers above are illustrative — the live run will print the actual deltas
for the day.)

## Files in this package

Java sources are under `demo/src/main/java/com/microsoft/azure/kusto/demo/selftuning/`.

- `CompressionAdvisor.java` — magic-byte sniff + sample-based ratio estimator.
- `SmartIngestRouter.java`  — the brain; wraps streaming + queued clients,
   per-table sliding window, fallback cooldown.
- `Scoreboard.java`         — thread-safe metrics aggregator + A/B renderer.
- `SelfTuningDemo.java`     — main entry point with built-in workload.

## How this would graduate into the SDK

This POC lives in the optional `demo` module so it's isolated and easy to run. The
production integration would:

1. Move `CompressionAdvisor` into `ingest-v2/.../telemetry/` next to
   `IngestionAdvisor`.
2. Extend `ManagedStreamingPolicy` with a default
   `shouldRouteToQueued(table, payload)` hook fed by the existing
   `IngestRecorder` window.
3. Add a `SelfTuningPolicy.AUTO` opt-in flag on
   `BaseIngestClientBuilder` so customers can turn it on with one line:
   ```kotlin
   ManagedStreamingIngestClientBuilder.create(uri)
       .withAuthentication(cred)
       .withSelfTuning(SelfTuningPolicy.AUTO)   // <— one-line opt-in
       .build()
   ```
4. Emit decisions via the existing OTel `kusto.advisor.suggestion` event
   channel (already wired in `IngestionAdvisor.kt`).

That's the leadership ask: ship the POC's headline number, then ship the
opt-in flag. Both are bounded, reversible, and observable.
