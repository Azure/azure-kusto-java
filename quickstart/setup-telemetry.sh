#!/usr/bin/env bash
# setup-telemetry.sh - build and run the ingest-v2 telemetry demo.
#
# 1. Loads telemetry-config.env
# 2. Builds ingest-v2 and the quickstart
# 3. Runs ContinuousIngestDemo (writes data + its own telemetry to ADX)
# 4. Prints a quick verification of OTELTraces / OTELMetrics
#
# Before running: create the tables once with setup-otel-tables.kql and
# `az login` as a user that can ingest into the database.
#
# Usage:  cd quickstart && ./setup-telemetry.sh
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

set -a
# shellcheck disable=SC1091
source "$SCRIPT_DIR/telemetry-config.env"
set +a

: "${DM_CONNECTION_STRING:?set DM_CONNECTION_STRING in telemetry-config.env}"
: "${KUSTO_DB:?set KUSTO_DB in telemetry-config.env}"

command -v mvn >/dev/null || { echo "Maven is required"; exit 1; }
az account show >/dev/null 2>&1 || { echo "Run 'az login' first"; exit 1; }

echo "== Building ingest-v2 and quickstart =="
cd "$ROOT_DIR"
mvn -q -pl ingest-v2 -am install -DskipTests
mvn -q -pl quickstart compile

echo "== Running ContinuousIngestDemo for ${DURATION_MINUTES} min against ${KUSTO_DB} =="
mvn -q -pl quickstart exec:java \
    -Dexec.mainClass="com.microsoft.azure.kusto.quickstart.telemetry.ContinuousIngestDemo"

echo "== Waiting 30s for batched telemetry to land =="
sleep 30
mvn -q -pl quickstart exec:java \
    -Dexec.mainClass="com.microsoft.azure.kusto.quickstart.telemetry.VerifyTelemetryData"

echo
echo "Done. See quickstart/DEMO.md for KQL queries and stored-function usage."
echo "Current telemetry semantics and examples: ingest-v2/README-telemetry.md."
