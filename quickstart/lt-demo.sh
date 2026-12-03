#!/usr/bin/env bash
# ════════════════════════════════════════════════════════════════════════════
#  lt-demo.sh — Kusto LT walkthrough driver for ingest-v2 telemetry → ADX
#
#  Branch: feat/ingest-v2-otel-telemetry-wiring
#
#  Tells the full story, end to end, with talking points and pauses so you can
#  narrate each step live:
#
#    Java app  ──ingests data──▶  ADX (workload table)
#         │
#         └──streams its OWN telemetry (traces + metrics)──▶ ADX (OTEL* tables)
#                                                                  │
#                                                       ADX Dashboard lights up:
#                                                       throughput, latency,
#                                                       COMPRESSION RATIO,
#                                                       AVG BLOB SIZE, wasted
#                                                       bytes (COGS), and the
#                                                       S1-S8 optimizer/advisor
#                                                       suggestions.
#
#  No OTel Collector, no Grafana, no Prometheus. Just Java + ADX.
#
#  ── Usage ───────────────────────────────────────────────────────────────────
#    cd quickstart
#    chmod +x lt-demo.sh
#    ./lt-demo.sh                 # full interactive walkthrough
#
#  ── Knobs (env vars) ──────────────────────────────────────────────────────────
#    DM_CONNECTION_STRING   ingest- URL (default: team PPE cluster)
#    ENGINE_URL             engine URL  (default: derived from DM_CONNECTION_STRING)
#    KUSTO_DB               database     (default: e2e)
#    KUSTO_TABLE            workload table (default: LtDemoSink)
#    DURATION_MINUTES       how long the live load runs (default: 5)
#    INTERVAL_SECONDS       delay between batches (default: 8)
#    TRACK                  A = telemetry→dashboard (default) | B = self-tuning A/B
#    AUTO=1                 don't pause between steps (for rehearsal recordings)
#    DRY_RUN=1              print the commands, don't execute build/run steps
#    SKIP_BUILD=1           assume jars already built
# ════════════════════════════════════════════════════════════════════════════
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

# ── config / defaults ─────────────────────────────────────────────────────────
DM_CONNECTION_STRING="${DM_CONNECTION_STRING:-https://ingest-sdkse2etestppe.westus2.kusto.windows.net}"
KUSTO_DB="${KUSTO_DB:-e2e}"
KUSTO_TABLE="${KUSTO_TABLE:-LtDemoSink}"
DURATION_MINUTES="${DURATION_MINUTES:-5}"
INTERVAL_SECONDS="${INTERVAL_SECONDS:-8}"
TRACK="${TRACK:-A}"
AUTO="${AUTO:-0}"
DRY_RUN="${DRY_RUN:-0}"
SKIP_BUILD="${SKIP_BUILD:-0}"
# Engine URL = ingest URL without the "ingest-" prefix (used for verification queries).
ENGINE_URL="${ENGINE_URL:-${DM_CONNECTION_STRING/ingest-/}}"
EXEC_PLUGIN="org.codehaus.mojo:exec-maven-plugin:3.1.0:java"

# ── colors ────────────────────────────────────────────────────────────────────
if [ -t 1 ]; then
  R='\033[0;31m'; G='\033[0;32m'; Y='\033[1;33m'; C='\033[0;36m'; B='\033[1m'; D='\033[2m'; N='\033[0m'
else
  R=''; G=''; Y=''; C=''; B=''; D=''; N=''
fi

hr()   { printf "${D}────────────────────────────────────────────────────────────────────────${N}\n"; }
title(){ echo; printf "${C}${B}━━━ %s ━━━${N}\n" "$1"; }
say()  { printf "  %s\n" "$1"; }
note() { printf "  ${D}%s${N}\n" "$1"; }
ok()   { printf "  ${G}✓ %s${N}\n" "$1"; }
warn() { printf "  ${Y}⚠ %s${N}\n" "$1"; }
err()  { printf "  ${R}✗ %s${N}\n" "$1"; }
talk() { printf "  ${Y}🗣  %s${N}\n" "$1"; }       # presenter talking point
kql()  { printf "  ${G}%s${N}\n" "$1"; }           # KQL line

pause() {
  [ "$AUTO" = "1" ] && { echo; return; }
  echo
  printf "  ${B}↵  Press Enter to continue...${N}"
  read -r _ || true
  echo
}

run() {
  # run "<human label>" cmd args...
  local label="$1"; shift
  note "\$ $*"
  if [ "$DRY_RUN" = "1" ]; then
    warn "DRY_RUN — skipped ($label)"
    return 0
  fi
  "$@"
}

# ════════════════════════════════════════════════════════════════════════════
clear 2>/dev/null || true
cat <<'BANNER'

  ╔══════════════════════════════════════════════════════════════════════╗
  ║   ingest-v2 Telemetry → Azure Data Explorer Dashboard                 ║
  ║   Live observability + COGS optimizer advisor, zero extra infra       ║
  ╚══════════════════════════════════════════════════════════════════════╝
BANNER
echo
say   "Cluster (ingest): ${B}${DM_CONNECTION_STRING}${N}"
say   "Cluster (engine): ${B}${ENGINE_URL}${N}"
say   "Database:         ${B}${KUSTO_DB}${N}"
say   "Workload table:   ${B}${KUSTO_TABLE}${N}"
say   "Telemetry tables: ${B}OTELTraces${N}, ${B}OTELMetrics${N} (ADX OTel Connector schema)"
say   "Track:            ${B}${TRACK}${N}  (A = telemetry→dashboard, B = self-tuning A/B)"
[ "$DRY_RUN" = "1" ] && warn "DRY_RUN mode — heavy steps will only be printed."
pause

# ════════════════════════════════════════════════════════════════════════════
title "The pitch (30 seconds)"
talk "Every ingest-v2 call can now emit OpenTelemetry traces + metrics."
talk "The SDK ships its OWN exporter that writes those signals straight into"
talk "ADX — no OTel Collector, no Grafana, no agent to install or operate."
talk "On top of the raw signals, a client-side ADVISOR watches a rolling window"
talk "and surfaces S1-S8 COGS-reduction suggestions (compression, batching,"
talk "streaming-vs-queued routing, retries, polling, wasted bytes)."
echo
say "What lights up on the dashboard:"
say "  • Throughput, latency p50/p95/p99, success vs failure"
say "  • ${B}Compression ratio${N} (source bytes ÷ compressed bytes)"
say "  • ${B}Average blob size${N} + blob-size distribution"
say "  • Wasted bytes (direct COGS \$ signal), retry rate, streaming fallback rate"
say "  • ${B}Advisor / optimizer suggestions${N} S1-S8"
say "Enablement is a single fluent line: ${B}.withTelemetryToKusto(database)${N}"
pause

# ════════════════════════════════════════════════════════════════════════════
title "Step 0 — Pre-flight checks"
PREREQ_OK=1
if command -v az >/dev/null 2>&1; then
  if az account show >/dev/null 2>&1; then
    ok "Azure CLI logged in ($(az account show --query name -o tsv 2>/dev/null))"
  else
    warn "Azure CLI present but not logged in — run: az login"; PREREQ_OK=0
  fi
else
  warn "Azure CLI not found (the demos authenticate via AzureCliCredential)"; PREREQ_OK=0
fi
if command -v java >/dev/null 2>&1; then ok "Java: $(java -version 2>&1 | head -1)"; else err "Java not found"; PREREQ_OK=0; fi
if command -v mvn  >/dev/null 2>&1; then ok "Maven: $(mvn -v 2>/dev/null | head -1)"; else err "Maven not found"; PREREQ_OK=0; fi
echo
if [ "$PREREQ_OK" = "1" ]; then ok "All prerequisites satisfied"; else warn "Some prerequisites missing — fix before a live run (ok for a dry rehearsal)"; fi
pause

# ════════════════════════════════════════════════════════════════════════════
title "Step 1 — Create the ADX tables (run once, in the ADX Web UI)"
say "Open https://dataexplorer.azure.com → your cluster → database '${KUSTO_DB}',"
say "and run the following. (Telemetry table schema = official ADX OTel Connector.)"
echo
note "── Telemetry tables (the SDK exporter writes here) ──"
kql ".create-merge table OTELTraces (TraceID:string, SpanID:string, ParentID:string, SpanName:string, SpanStatus:string, SpanKind:string, StartTime:datetime, EndTime:datetime, ResourceAttributes:dynamic, TraceAttributes:dynamic, Events:dynamic, Links:dynamic)"
kql ".create-merge table OTELMetrics (Timestamp:datetime, MetricName:string, MetricType:string, MetricUnit:string, MetricDescription:string, MetricValue:real, Host:string, ResourceAttributes:dynamic, MetricAttributes:dynamic)"
echo
note "── Workload table (matches ContinuousIngestDemo's 5-column CSV; all strings = no parse errors) ──"
kql ".create-merge table ${KUSTO_TABLE} (Name:string, Age:string, City:string, Timestamp:string, Value:string)"
echo
note "── (Recommended for a SNAPPY live demo) shrink the batching window so data lands in ~30s, not ~5min ──"
kql ".alter table OTELTraces  policy ingestionbatching '{\"MaximumBatchingTimeSpan\":\"00:00:30\",\"MaximumNumberOfItems\":100,\"MaximumRawDataSizeMB\":256}'"
kql ".alter table OTELMetrics policy ingestionbatching '{\"MaximumBatchingTimeSpan\":\"00:00:30\",\"MaximumNumberOfItems\":100,\"MaximumRawDataSizeMB\":256}'"
kql ".alter table ${KUSTO_TABLE} policy ingestionbatching '{\"MaximumBatchingTimeSpan\":\"00:00:30\",\"MaximumNumberOfItems\":100,\"MaximumRawDataSizeMB\":256}'"
echo
note "Full canonical file: quickstart/setup-otel-tables.kql"
talk "Two telemetry tables + one workload table. The SDK exporter uses the normal"
talk "queued/DM path, so the OTEL tables fill via batched ingestion — the batching"
talk "tweak above just makes the demo feel live instead of waiting 5 minutes."
pause

# ════════════════════════════════════════════════════════════════════════════
if [ "$SKIP_BUILD" = "1" ]; then
  title "Step 2 — Build (skipped: SKIP_BUILD=1)"
else
  title "Step 2 — Build the SDK + demo"
  talk "ingest-v2 must be installed to the local repo before quickstart can see it."
  run "install ingest-v2" mvn -q -pl ingest-v2 clean install -DskipTests -f "$REPO_ROOT/pom.xml"; rc=$?
  if [ "$DRY_RUN" != "1" ] && [ "$rc" -ne 0 ]; then err "ingest-v2 build failed"; exit 1; fi
  run "compile quickstart" mvn -q -pl quickstart compile -f "$REPO_ROOT/pom.xml"; rc=$?
  if [ "$DRY_RUN" != "1" ] && [ "$rc" -ne 0 ]; then err "quickstart build failed"; exit 1; fi
  ok "Build complete"
fi
pause

# ════════════════════════════════════════════════════════════════════════════
if [ "$TRACK" = "B" ]; then
  # ── Track B: self-tuning A/B scoreboard (the "optimizers" headline) ─────────
  title "Step 3 — Self-tuning A/B (the optimizer headline number)"
  talk "Same 30-ingestion workload run twice: BASELINE (today's defaults) vs SMART"
  talk "(adaptive streaming-vs-queued router + compression auto-select)."
  talk "The scoreboard prints REAL deltas: MB off the wire, wasted bytes avoided,"
  talk "streaming→queued fallbacks eliminated, latency saved."
  note "Tip: SELFTUNE_DRY_RUN=1 rehearses offline (no cluster). SELFTUNE_QUIET=1 hides per-decision logs."
  pause
  export SELFTUNE_DM_URL="$DM_CONNECTION_STRING"
  export SELFTUNE_DB="$KUSTO_DB"
  run "self-tuning demo" mvn -q -pl quickstart $EXEC_PLUGIN \
      -Dexec.mainClass=com.microsoft.azure.kusto.quickstart.selftuning.SelfTuningDemo -f "$REPO_ROOT/pom.xml"
  echo
  ok "Track B complete — point the room at the SCOREBOARD + HEADLINE block above."
  note "Full notes: quickstart/src/main/java/com/microsoft/azure/kusto/quickstart/selftuning/README.md"
  pause
else
  # ── Track A: live telemetry → dashboard ─────────────────────────────────────
  title "Step 3 — Run the live ingestion + telemetry load"
  talk "ContinuousIngestDemo loops, sends realistic variable-size CSV batches, and"
  talk "calls .withTelemetryToKusto(db) + .withAdvisor(...) internally — so traces"
  talk "and metrics flow into OTELTraces/OTELMetrics alongside the workload data."
  talk "It deliberately mixes tiny + large UNCOMPRESSED payloads so the advisor"
  talk "fires S3 (no compression) and S5 (small batches) — visible on the dashboard."
  echo
  say "Running for ${B}${DURATION_MINUTES} min${N}, a batch every ~${INTERVAL_SECONDS}s."
  pause
  export DM_CONNECTION_STRING KUSTO_DB KUSTO_TABLE DURATION_MINUTES INTERVAL_SECONDS
  run "continuous ingest demo" mvn -q -pl quickstart $EXEC_PLUGIN \
      -Dexec.mainClass=com.microsoft.azure.kusto.quickstart.telemetry.ContinuousIngestDemo -f "$REPO_ROOT/pom.xml"
  echo
  ok "Load run complete (telemetry flushed on client.close())"
  pause

  # ── verification ────────────────────────────────────────────────────────────
  title "Step 4 — Prove the telemetry landed in ADX"
  say "Run these in the ADX Web UI against '${KUSTO_DB}':"
  echo
  kql "OTELTraces | where StartTime > ago(15m) | where SpanName == 'kusto.ingest' | summarize Calls=count(), AvgMs=avg(toreal(EndTime-StartTime)/1ms) by SpanStatus"
  kql "OTELMetrics | where Timestamp > ago(15m) | summarize Count=count(), Latest=max(Timestamp) by MetricName | order by Count desc"
  echo
  if [ "$KUSTO_DB" = "e2e" ]; then
    talk "I'll also run the bundled Java verifier (auto-creates OTEL tables + queries them)."
    pause
    export ENGINE_URL
    run "verify telemetry" mvn -q -pl quickstart $EXEC_PLUGIN \
        -Dexec.mainClass=com.microsoft.azure.kusto.quickstart.telemetry.VerifyTelemetryData -f "$REPO_ROOT/pom.xml"
  else
    note "VerifyTelemetryData targets db 'e2e' only — use the Web UI queries above for '${KUSTO_DB}'."
  fi
  pause

  # ── dashboard ─────────────────────────────────────────────────────────────
  title "Step 5 — Import & narrate the dashboard"
  say "https://dataexplorer.azure.com → Dashboards → New → Import:"
  kql "quickstart/adx-dashboard-telemetry.json"
  say "Bind its data source to ${B}${ENGINE_URL}${N} / ${B}${KUSTO_DB}${N}, time picker = Last 30 min, auto-refresh 30s."
  echo
  say "Tiles that answer the LT's questions (KQL in quickstart/dashboard-queries.kql):"
  say "  • ${B}Compression ratio${N}            → Panel 3  (bytes.source ÷ bytes.compressed)"
  say "  • ${B}Average blob size${N} + histogram → Panels 13 & 16"
  say "  • Throughput / latency / errors    → Panels 1, 2, 10, 11"
  say "  • Wasted bytes (COGS \$)            → Panels 4 & 14"
  say "  • Streaming fallback / retry rate  → Panels 5 & (retry metric)"
  say "  • ${B}Optimizer/advisor suggestions${N}  → Panels 6 & 12  (S1-S8)"
  say "  • COGS scorecard (one-glance KPIs) → Panel 15"
  echo
  talk "Watch the wasted-bytes tile climb, then a GREEN advisor row appear for"
  talk "'S3 — ingesting CSV without compression, enable gzip' — that's the"
  talk "optimizer reducing COGS in the loop, live."
  pause
fi

# ════════════════════════════════════════════════════════════════════════════
title "How users enable this (the ask: usage + enablement)"
say "All three ingest-v2 builders (Queued / Streaming / ManagedStreaming) expose"
say "the SAME telemetry methods. Three modes:"
echo
note "1) Direct-to-Kusto (zero infra) — SDK builds & owns an OpenTelemetrySdk:"
kql "QueuedIngestClientBuilder.create(dmUrl)"
kql "    .withAuthentication(cred)"
kql "    .withTelemetryToKusto(\"sdk_telemetry\")   // OTELTraces/OTELMetrics on same cluster"
kql "    .withAdvisor(new IngestionAdvisorConfig()) // optional S1-S8 optimizer"
kql "    .build();"
note "   Prod tip: use the 3-arg overload to send telemetry to a SEPARATE cluster"
note "   so a primary-cluster outage can't silence the dashboards used to debug it."
echo
note "2) Bring-your-own OpenTelemetry (OTel agent / App Insights / Datadog / Prometheus):"
kql "    .withOpenTelemetry(GlobalOpenTelemetry.get())"
echo
note "3) Disabled (default) — zero overhead, no instruments constructed:"
kql "    .withTelemetryDisabled()   // or simply omit the telemetry calls"
echo
talk "Lifecycle: in mode 1 the SDK shuts the exporter down on client.close() and"
talk "flushes pending spans/metrics. In mode 2 the caller owns the lifecycle."
say "Canonical, copy-paste sample: samples/src/main/java/ingestv2/IngestV2WithTelemetry.java"
pause

# ════════════════════════════════════════════════════════════════════════════
title "What's done vs. what's next"
say "${G}Already wired on this branch:${N}"
say "  • OTel instruments for all ingest ops (duration, count, bytes.source/.compressed/"
say "    .wasted/.sent, retries, streaming_fallback, batch.size, polls, active_ops, errors)."
say "  • KustoSpanExporter + KustoMetricExporter (direct-to-ADX, OTel Connector schema)."
say "  • IngestionAdvisor S1-S8 (read-only suggestions via logs + span events + counter)."
say "  • Builder methods: withTelemetryToKusto / withOpenTelemetry / withAdvisor / withTelemetryDisabled."
say "  • Demos, dashboard JSON, dashboard KQL, table setup, unit tests."
echo
say "${Y}Proposed next steps (graduation):${N}"
say "  • Move CompressionAdvisor + SmartIngestRouter from quickstart POC into ingest-v2."
say "  • Flip the advisor from read-only suggestions into an opt-in AUTO self-tuning"
say "    policy:  .withSelfTuning(SelfTuningPolicy.AUTO)  (one-line opt-in)."
say "  • Add a CHANGELOG entry for the telemetry feature (currently not listed)."
echo
hr
ok "Demo complete."
say "Files used:  quickstart/DEMO.md · setup-otel-tables.kql · dashboard-queries.kql · adx-dashboard-telemetry.json"
say "Cleanup:     .drop table ${KUSTO_TABLE}  |  .clear table OTELTraces data  |  .clear table OTELMetrics data"
echo
