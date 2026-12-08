#!/usr/bin/env bash
# setup-telemetry.sh - build and run the ingest-v2 telemetry demo.
#
# 1. Loads demo/config/telemetry.env
# 2. Builds the demo and its SDK dependencies
# 3. Runs ContinuousIngestDemo (writes data + its own telemetry to ADX)
# 4. Prints a quick verification of OTELTraces / OTELMetrics
#
# Before running: create the tables once with insights/setup-otel-tables.kql and
# `az login` as a user that can ingest into the database.
#
# Usage from the repository root: bash demo/scripts/setup-telemetry.sh
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEMO_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
ROOT_DIR="$(cd "$DEMO_DIR/.." && pwd)"

set -a
# shellcheck disable=SC1091
source "$DEMO_DIR/config/telemetry.env"
set +a

: "${DM_CONNECTION_STRING:?set DM_CONNECTION_STRING in demo/config/telemetry.env}"
: "${KUSTO_DB:?set KUSTO_DB in demo/config/telemetry.env}"

command -v mvn >/dev/null || { echo "Maven is required"; exit 1; }
az account show >/dev/null 2>&1 || { echo "Run 'az login' first"; exit 1; }

echo "== Building the demo and SDK dependencies =="
cd "$ROOT_DIR"
mvn -q -Pdemo -pl demo -am install -DskipTests

echo "== Running ContinuousIngestDemo for ${DURATION_MINUTES} min against ${KUSTO_DB} =="
mvn -q -Pdemo -pl demo exec:java \
    -Dexec.mainClass="com.microsoft.azure.kusto.demo.telemetry.ContinuousIngestDemo"

echo "== Waiting 30s for batched telemetry to land =="
sleep 30
mvn -q -Pdemo -pl demo exec:java \
    -Dexec.mainClass="com.microsoft.azure.kusto.demo.telemetry.VerifyTelemetryData"

echo
echo "Done. Install the functions in insights/ingest-stats-functions.kql in file order."
echo "Then run IngestionInsights(1d) and IngestionFindings(1d) in your telemetry database."
echo "Demo setup: demo/README.md. Query permissions and interpretation: insights/README.md."
echo "Current telemetry semantics and examples: ingest-v2/README-telemetry.md."
