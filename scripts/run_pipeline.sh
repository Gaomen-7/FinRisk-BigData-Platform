#!/usr/bin/env bash
# FinRisk T5 unified idempotent pipeline entry (runs inside fin-etl).
# Stages (serial): optional SeaTunnel ingest -> optional PySpark warehouse -> quality gate -> atomic publish.
# Exit codes: 0 pass (P1 WARN allowed, publish allowed); 2 P0 quality block (never publishes); 1 infra/argument error.
set -u -o pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TOOL="$SCRIPT_DIR/pipeline_tool.py"
CHECK="$SCRIPT_DIR/check_quality.py"
DDL="$SCRIPT_DIR/sql/governance_ddl.sql"
PY="${PYTHON_BIN:-python}"

BATCH_ID=""
STAT_DATE=""
STAGING_SCHEMA="risk_staging"
WAREHOUSE_ROOT="/warehouse_hdfs"
RUN_ID=""
RUN_TAG="PIPE_$(date -u +%Y%m%dT%H%M%SZ)"
DRILL=0
DRILL_ID=""
WITH_INGEST=0
WITH_WAREHOUSE=0
CORE_ONLY=0
SLA_MINUTES="45.0"
TIM_MODE="historical"
EXPECTED_CUTOFF_TS=""
GATE_DB_HOST=""
GATE_DB_PORT=""
OUT=""
LOCK_TIMEOUT="30"

json_escape() {
  "$PY" -c 'import json,sys; print(json.dumps(sys.argv[1], ensure_ascii=False))' "$1"
}

fail_arg() {
  echo "{\"error\":\"INVALID_ARGUMENT\",\"message\":$(json_escape "$1"),\"exit_code\":1}"
  exit 1
}

while [ $# -gt 0 ]; do
  case "$1" in
    --batch-id) [ $# -ge 2 ] || fail_arg "--batch-id requires value"; BATCH_ID="$2"; shift 2 ;;
    --stat-date) [ $# -ge 2 ] || fail_arg "--stat-date requires value"; STAT_DATE="$2"; shift 2 ;;
    --staging-schema) [ $# -ge 2 ] || fail_arg "--staging-schema requires value"; STAGING_SCHEMA="$2"; shift 2 ;;
    --warehouse-root) [ $# -ge 2 ] || fail_arg "--warehouse-root requires value"; WAREHOUSE_ROOT="$2"; shift 2 ;;
    --run-id) [ $# -ge 2 ] || fail_arg "--run-id requires value"; RUN_ID="$2"; shift 2 ;;
    --run-tag) [ $# -ge 2 ] || fail_arg "--run-tag requires value"; RUN_TAG="$2"; shift 2 ;;
    --drill) DRILL=1; shift ;;
    --drill-id) [ $# -ge 2 ] || fail_arg "--drill-id requires value"; DRILL_ID="$2"; shift 2 ;;
    --with-ingest) WITH_INGEST=1; shift ;;
    --with-warehouse) WITH_WAREHOUSE=1; shift ;;
    --core-only) CORE_ONLY=1; shift ;;
    --sla-minutes) [ $# -ge 2 ] || fail_arg "--sla-minutes requires value"; SLA_MINUTES="$2"; shift 2 ;;
    --tim-mode) [ $# -ge 2 ] || fail_arg "--tim-mode requires value"; TIM_MODE="$2"; shift 2 ;;
    --expected-cutoff-ts) [ $# -ge 2 ] || fail_arg "--expected-cutoff-ts requires value"; EXPECTED_CUTOFF_TS="$2"; shift 2 ;;
    --gate-db-host) [ $# -ge 2 ] || fail_arg "--gate-db-host requires value"; GATE_DB_HOST="$2"; shift 2 ;;
    --gate-db-port) [ $# -ge 2 ] || fail_arg "--gate-db-port requires value"; GATE_DB_PORT="$2"; shift 2 ;;
    --out) [ $# -ge 2 ] || fail_arg "--out requires value"; OUT="$2"; shift 2 ;;
    --lock-timeout) [ $# -ge 2 ] || fail_arg "--lock-timeout requires value"; LOCK_TIMEOUT="$2"; shift 2 ;;
    -h|--help) echo "run_pipeline.sh --batch-id ID --stat-date YYYY-MM-DD [--staging-schema S] [--warehouse-root P] [--drill --drill-id DRILL-X] [--with-ingest] [--with-warehouse] [--sla-minutes N] [--tim-mode historical|daily] [--expected-cutoff-ts TS] [--run-id UUID] [--run-tag TAG] [--out PATH]"; exit 0 ;;
    *) fail_arg "unknown argument: $1" ;;
  esac
done

[ -n "$BATCH_ID" ] || fail_arg "--batch-id is required"
[ -n "$STAT_DATE" ] || fail_arg "--stat-date is required"
[[ "$BATCH_ID" =~ ^[A-Za-z0-9][A-Za-z0-9._-]{2,63}$ ]] || fail_arg "invalid --batch-id"
[[ "$STAT_DATE" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || fail_arg "invalid --stat-date (expect YYYY-MM-DD)"
[[ "$RUN_TAG" =~ ^[A-Za-z0-9._-]{1,64}$ ]] || fail_arg "invalid --run-tag"
[[ "$STAGING_SCHEMA" =~ ^[a-z][a-z0-9_]{2,62}$ ]] || fail_arg "invalid --staging-schema"
[[ "$SLA_MINUTES" =~ ^[0-9]+([.][0-9]+)?$ ]] || fail_arg "invalid --sla-minutes"
case "$TIM_MODE" in historical|daily) ;; *) fail_arg "invalid --tim-mode";; esac
case "$WAREHOUSE_ROOT" in *..*|"") fail_arg "invalid --warehouse-root";; esac

if [ "$DRILL" = "1" ]; then
  [ -n "$DRILL_ID" ] || fail_arg "--drill requires --drill-id DRILL-..."
  [[ "$DRILL_ID" =~ ^DRILL-[A-Za-z0-9._-]{1,56}$ ]] || fail_arg "invalid --drill-id"
  [[ "$STAGING_SCHEMA" == risk_staging_drill_* ]] || fail_arg "drill requires --staging-schema risk_staging_drill_*"
  [[ "$WAREHOUSE_ROOT" == /warehouse_hdfs/drill_sandbox/* ]] || fail_arg "drill requires --warehouse-root under /warehouse_hdfs/drill_sandbox/"
  LEDGER_BATCH="$DRILL_ID"
  JOB_NAME="run_pipeline_drill"
else
  [ -z "$DRILL_ID" ] || fail_arg "--drill-id is only valid with --drill"
  [ "$STAGING_SCHEMA" = "risk_staging" ] || fail_arg "normal mode requires --staging-schema risk_staging"
  [ "$WAREHOUSE_ROOT" = "/warehouse_hdfs" ] || fail_arg "normal mode requires --warehouse-root /warehouse_hdfs"
  LEDGER_BATCH="$BATCH_ID"
  JOB_NAME="run_pipeline"
fi

if [ -n "$RUN_ID" ]; then
  [[ "$RUN_ID" =~ ^[0-9a-fA-F-]{36}$ ]] || fail_arg "invalid --run-id UUID"
else
  RUN_ID="$("$PY" -c 'import uuid; print(uuid.uuid4())')"
fi
GATE_RUN_ID="$("$PY" -c 'import uuid; print(uuid.uuid4())')"
PUBLISH_RUN_ID="$("$PY" -c 'import uuid; print(uuid.uuid4())')"

if [ -z "$OUT" ]; then OUT="/logs/t5_pipeline_${RUN_TAG}.json"; fi
LOG_DIR="$(dirname "$OUT")"
mkdir -p "$LOG_DIR" 2>/dev/null || true
GATE_OUT="${LOG_DIR}/t5_gate_${RUN_TAG}.json"
PUBLISH_OUT="${LOG_DIR}/t5_publish_${RUN_TAG}.json"
rm -f "$GATE_OUT" "$PUBLISH_OUT" 2>/dev/null || true

LEDGER_STARTED=0
FINALIZED=0
LOCK_PID=""
LOCK_READY=""
LOCK_STOP=""
FINAL_EXIT=1

finalize_ledger() {
  local status="$1" exit_code="$2" qstatus="$3" failed_json="$4" err="$5" rows="$6"
  if [ "$LEDGER_STARTED" = "1" ] && [ "$FINALIZED" = "0" ]; then
    FINALIZED=1
    if [ -n "$rows" ]; then
      "$PY" "$TOOL" ledger-finish --run-id "$RUN_ID" --status "$status" --exit-code "$exit_code" \
        --quality-status "$qstatus" --failed-rule-ids-json "$failed_json" --error-summary "$err" \
        --rows-written "$rows" >/dev/null 2>&1 || true
    else
      "$PY" "$TOOL" ledger-finish --run-id "$RUN_ID" --status "$status" --exit-code "$exit_code" \
        --quality-status "$qstatus" --failed-rule-ids-json "$failed_json" --error-summary "$err" \
        >/dev/null 2>&1 || true
    fi
  fi
}

cleanup() {
  if [ "$FINALIZED" = "0" ] && [ "$LEDGER_STARTED" = "1" ]; then
    finalize_ledger "FAILED" 1 "" "[]" "pipeline aborted unexpectedly (trap)" ""
  fi
  if [ -n "$LOCK_STOP" ]; then touch "$LOCK_STOP" 2>/dev/null || true; fi
  if [ -n "$LOCK_PID" ]; then wait "$LOCK_PID" 2>/dev/null || true; fi
  [ -n "$LOCK_READY" ] && rm -f "$LOCK_READY" 2>/dev/null || true
  [ -n "$LOCK_STOP" ] && rm -f "$LOCK_STOP" 2>/dev/null || true
}
trap cleanup EXIT

bundle() {
  local status="$1" exit_code="$2" err="$3"
  local -a extra=()
  if [ "$DRILL" = "1" ]; then extra=(--drill); fi
  "$PY" "$TOOL" bundle --out "$OUT" --run-id "$RUN_ID" --batch-id "$BATCH_ID" \
    --ledger-batch-id "$LEDGER_BATCH" --stat-date "$STAT_DATE" --run-tag "$RUN_TAG" \
    --status "$status" --exit-code "$exit_code" --gate-out "$GATE_OUT" --publish-out "$PUBLISH_OUT" \
    --error "$err" "${extra[@]}" >/dev/null 2>&1 || true
}

gate_failed_json() {
  "$PY" -c 'import json,sys
try:
    d=json.load(open(sys.argv[1],encoding="utf-8"))
    print(json.dumps(d.get("failed_rule_ids",[]),ensure_ascii=False))
except Exception:
    print("[]")' "$GATE_OUT" 2>/dev/null || echo "[]"
}

gate_qstatus() {
  "$PY" -c 'import json,sys
try:
    d=json.load(open(sys.argv[1],encoding="utf-8"))
    print(d.get("quality_status") or "")
except Exception:
    print("")' "$GATE_OUT" 2>/dev/null || true
}

# 1) Apply idempotent governance DDL before anything writes ledger/journal rows.
if ! "$PY" "$TOOL" init-ddl --ddl "$DDL" >/dev/null 2>&1; then
  bundle "FAILED" 1 "governance DDL init failed"
  echo "{\"error\":\"INFRASTRUCTURE_ERROR\",\"message\":\"governance DDL init failed\",\"exit_code\":1}"
  exit 1
fi

# 2) Batch lock: PG session advisory lock held by a background helper process.
LOCK_KEY="finrisk:pipeline"
LOCK_READY="/tmp/finrisk_lock_${RUN_ID}.ready"
LOCK_STOP="/tmp/finrisk_lock_${RUN_ID}.stop"
rm -f "$LOCK_READY" "$LOCK_STOP" 2>/dev/null || true
"$PY" "$TOOL" hold-lock --lock-name "$LOCK_KEY" --ready-file "$LOCK_READY" --stop-file "$LOCK_STOP" \
  --timeout "$LOCK_TIMEOUT" >/dev/null 2>&1 &
LOCK_PID=$!
WAIT_STEPS=$(( ${LOCK_TIMEOUT%.*} * 4 + 20 ))
i=0
while [ "$i" -lt "$WAIT_STEPS" ]; do
  if [ -f "$LOCK_READY" ]; then break; fi
  if ! kill -0 "$LOCK_PID" 2>/dev/null; then break; fi
  sleep 0.25
  i=$((i + 1))
done
LOCK_STATE="$(cat "$LOCK_READY" 2>/dev/null || echo "LOCK_NOT_READY")"
if [ "$LOCK_STATE" != "ACQUIRED" ]; then
  bundle "FAILED" 1 "pipeline lock not acquired: $LOCK_STATE"
  echo "{\"error\":\"LOCK_UNAVAILABLE\",\"message\":$(json_escape "$LOCK_STATE"),\"exit_code\":1}"
  exit 1
fi

# 3) Orchestrator ledger row.
CFG_HASH="$(printf '%s|%s|%s|%s|%s|%s|%s' "$BATCH_ID" "$STAT_DATE" "$STAGING_SCHEMA" "$WAREHOUSE_ROOT" "$DRILL" "$RUN_TAG" "$RUN_ID" | sha256sum | cut -d' ' -f1)"
if ! "$PY" "$TOOL" ledger-start --run-id "$RUN_ID" --batch-id "$LEDGER_BATCH" --job-name "$JOB_NAME" \
      --config-hash "$CFG_HASH" >/dev/null 2>&1; then
  bundle "FAILED" 1 "failed to create orchestrator ledger row"
  echo "{\"error\":\"INFRASTRUCTURE_ERROR\",\"message\":\"ledger-start failed\",\"exit_code\":1}"
  exit 1
fi
LEDGER_STARTED=1

# 4) Optional serial upstream stages (T3 SeaTunnel ingest, T4 PySpark warehouse).
if [ "$WITH_INGEST" = "1" ]; then
  if [ "$DRILL" = "1" ]; then
    finalize_ledger "FAILED" 1 "" "[]" "--with-ingest not allowed in drill mode" ""
    bundle "FAILED" 1 "--with-ingest not allowed in drill mode"
    echo "{\"error\":\"INVALID_ARGUMENT\",\"message\":\"--with-ingest not allowed in drill mode\",\"exit_code\":1}"
    exit 1
  fi
  "$PY" "$SCRIPT_DIR/run_t3_ingest.py" --batch-id "$BATCH_ID" --run-tag "${RUN_TAG}_INGEST" \
    --result-out "${LOG_DIR}/t3_ingest_${RUN_TAG}.json" \
    $( [ "$CORE_ONLY" = "1" ] && echo "--core-only" )
  rc=$?
  if [ "$rc" -ne 0 ]; then
    finalize_ledger "FAILED" 1 "" "[]" "ingest stage failed rc=$rc" ""
    bundle "FAILED" 1 "ingest stage failed rc=$rc"
    exit 1
  fi
fi
if [ "$WITH_WAREHOUSE" = "1" ]; then
  if [ "$DRILL" = "1" ]; then
    finalize_ledger "FAILED" 1 "" "[]" "--with-warehouse not allowed in drill mode" ""
    bundle "FAILED" 1 "--with-warehouse not allowed in drill mode"
    echo "{\"error\":\"INVALID_ARGUMENT\",\"message\":\"--with-warehouse not allowed in drill mode\",\"exit_code\":1}"
    exit 1
  fi
  "$PY" "$SCRIPT_DIR/run_t4_pipeline.py" --batch-id "$BATCH_ID" --stat-date "$STAT_DATE" \
    --run-tag "${RUN_TAG}_WH" --out "${LOG_DIR}/t4_pipeline_${RUN_TAG}.json" \
    $( [ "$CORE_ONLY" = "1" ] && echo "--core-only" )
  rc=$?
  if [ "$rc" -ne 0 ]; then
    finalize_ledger "FAILED" 1 "" "[]" "warehouse stage failed rc=$rc" ""
    bundle "FAILED" 1 "warehouse stage failed rc=$rc"
    exit 1
  fi
fi

# 5) Six-dimension quality gate.
GATE_ARGS=(--batch-id "$BATCH_ID" --stat-date "$STAT_DATE" --staging-schema "$STAGING_SCHEMA" \
  --warehouse-root "$WAREHOUSE_ROOT" --run-id "$GATE_RUN_ID" --orchestrator-run-id "$RUN_ID" \
  --sla-minutes "$SLA_MINUTES" --tim-mode "$TIM_MODE" --out "$GATE_OUT")
[ -n "$EXPECTED_CUTOFF_TS" ] && GATE_ARGS+=(--expected-cutoff-ts "$EXPECTED_CUTOFF_TS")
[ "$DRILL" = "1" ] && GATE_ARGS+=(--drill --drill-id "$LEDGER_BATCH")
[ "$CORE_ONLY" = "1" ] && GATE_ARGS+=(--core-only)
if [ -n "$GATE_DB_HOST" ]; then export GATE_DB_HOST; fi
if [ -n "$GATE_DB_PORT" ]; then export GATE_DB_PORT; fi

GATE_STDOUT="$("$PY" "$CHECK" "${GATE_ARGS[@]}")"
GATE_RC=$?
case "$GATE_RC" in
  0|1|2) ;;
  *) GATE_RC=1 ;;
esac

if [ "$GATE_RC" -eq 2 ]; then
  FAILED_JSON="$(gate_failed_json)"
  QSTATUS="$(gate_qstatus)"
  finalize_ledger "QUALITY_BLOCKED" 2 "$QSTATUS" "$FAILED_JSON" "QUALITY_BLOCKED failed_rule_ids=$FAILED_JSON" ""
  bundle "QUALITY_BLOCKED" 2 "P0 quality block; publish skipped"
  echo "{\"result_version\":\"t5-pipeline-v1\",\"status\":\"QUALITY_BLOCKED\",\"exit_code\":2,\"run_id\":\"$RUN_ID\",\"batch_id\":\"$BATCH_ID\",\"ledger_batch_id\":\"$LEDGER_BATCH\",\"failed_rule_ids\":$FAILED_JSON,\"published\":false}"
  exit 2
fi
if [ "$GATE_RC" -ne 0 ]; then
  finalize_ledger "FAILED" 1 "" "[]" "quality_gate infrastructure error rc=$GATE_RC" ""
  bundle "FAILED" 1 "quality_gate infrastructure error rc=$GATE_RC"
  echo "{\"result_version\":\"t5-pipeline-v1\",\"status\":\"FAILED\",\"exit_code\":1,\"run_id\":\"$RUN_ID\",\"batch_id\":\"$BATCH_ID\",\"ledger_batch_id\":\"$LEDGER_BATCH\",\"error\":\"quality_gate infrastructure error rc=$GATE_RC\",\"published\":false}"
  exit 1
fi

QSTATUS="$(gate_qstatus)"
FAILED_JSON="$(gate_failed_json)"

# 6) Publish stage: drill never publishes; P0 pass (PASS or P1 WARN) allows atomic publish.
if [ "$DRILL" = "1" ]; then
  if [ "$QSTATUS" = "WARN" ]; then STATUS="DEGRADED"; else STATUS="SUCCEEDED"; fi
  finalize_ledger "$STATUS" 0 "$QSTATUS" "$FAILED_JSON" "" ""
  bundle "$STATUS" 0 ""
  echo "GATE_STDOUT:$GATE_STDOUT" >/dev/null
  echo "{\"result_version\":\"t5-pipeline-v1\",\"status\":\"$STATUS\",\"quality_status\":\"$QSTATUS\",\"exit_code\":0,\"run_id\":\"$RUN_ID\",\"batch_id\":\"$BATCH_ID\",\"ledger_batch_id\":\"$LEDGER_BATCH\",\"failed_rule_ids\":$FAILED_JSON,\"published\":false,\"publish_skipped_reason\":\"drill_mode_never_publishes\"}"
  exit 0
fi

"$PY" "$TOOL" publish --run-id "$PUBLISH_RUN_ID" --batch-id "$BATCH_ID" --stat-date "$STAT_DATE" \
  --staging-schema "$STAGING_SCHEMA" --out "$PUBLISH_OUT" >/dev/null 2>&1
PUB_RC=$?
if [ "$PUB_RC" -ne 0 ]; then
  PUB_ERR="$("$PY" -c 'import json,sys
try:
    print(json.load(open(sys.argv[1],encoding="utf-8")).get("message","publish failed"))
except Exception:
    print("publish failed")' "$PUBLISH_OUT" 2>/dev/null || echo "publish failed")"
  finalize_ledger "FAILED" 1 "$QSTATUS" "$FAILED_JSON" "publish failed: $PUB_ERR" ""
  bundle "FAILED" 1 "publish failed: $PUB_ERR"
  echo "{\"result_version\":\"t5-pipeline-v1\",\"status\":\"FAILED\",\"exit_code\":1,\"run_id\":\"$RUN_ID\",\"batch_id\":\"$BATCH_ID\",\"ledger_batch_id\":\"$LEDGER_BATCH\",\"error\":\"publish failed\",\"published\":false}"
  exit 1
fi

ROWS_WRITTEN="$("$PY" -c 'import json,sys
try:
    d=json.load(open(sys.argv[1],encoding="utf-8"))
    print(int(d.get("rows_portfolio",0))+int(d.get("rows_segment",0))+int(d.get("rows_recon",0)))
except Exception:
    print("")' "$PUBLISH_OUT" 2>/dev/null || true)"
PUB_STATUS="$("$PY" -c 'import json,sys
try:
    print(json.load(open(sys.argv[1],encoding="utf-8")).get("publish_status",""))
except Exception:
    print("")' "$PUBLISH_OUT" 2>/dev/null || true)"
if [ "$QSTATUS" = "WARN" ]; then STATUS="DEGRADED"; else STATUS="SUCCEEDED"; fi
finalize_ledger "$STATUS" 0 "$QSTATUS" "$FAILED_JSON" "publish_status=$PUB_STATUS" "$ROWS_WRITTEN"
bundle "$STATUS" 0 ""
echo "{\"result_version\":\"t5-pipeline-v1\",\"status\":\"$STATUS\",\"quality_status\":\"$QSTATUS\",\"exit_code\":0,\"run_id\":\"$RUN_ID\",\"batch_id\":\"$BATCH_ID\",\"ledger_batch_id\":\"$LEDGER_BATCH\",\"failed_rule_ids\":$FAILED_JSON,\"published\":true,\"publish_status\":\"$PUB_STATUS\",\"rows_written\":\"$ROWS_WRITTEN\"}"
exit 0