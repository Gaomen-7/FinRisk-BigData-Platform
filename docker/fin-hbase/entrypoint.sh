#!/usr/bin/env bash
# FinRisk-BigData-Platform | HBase Standalone entrypoint
# Starts HMaster (embedded ZK + RegionServer), REST gateway on 8085, and Thrift on 9090.
set -euo pipefail

export HBASE_HOME=/opt/hbase
export HBASE_CONF_DIR="${HBASE_HOME}/conf"
export HBASE_LOG_DIR=/opt/hbase-data/logs
export HBASE_PID_DIR=/opt/hbase-data/pids

mkdir -p "${HBASE_LOG_DIR}" "${HBASE_PID_DIR}" /opt/hbase-data/hbase /opt/hbase-data/zookeeper

log() { echo "[fin-hbase] $(date '+%F %T') $*"; }

HBASE_DAEMON="${HBASE_HOME}/bin/hbase-daemon.sh"

log "Starting HBase standalone HMaster (embedded ZooKeeper, HBASE_HEAPSIZE=${HBASE_HEAPSIZE:-768M})"
"${HBASE_DAEMON}" --config "${HBASE_CONF_DIR}" start master

# Wait for Master Web UI + REST-ready cluster (embedded RS registration can take tens of seconds).
READY=0
for i in $(seq 1 90); do
  if curl -fsS http://127.0.0.1:16010/master-status >/dev/null 2>&1; then
    READY=1
    log "Master Web UI is up on 16010 after ~$((i * 2))s"
    break
  fi
  sleep 2
done
if [ "${READY}" != "1" ]; then
  log "ERROR: HMaster Web UI did not become ready in time; dumping tail of master log"
  tail -n 120 "${HBASE_LOG_DIR}"/*master*.log 2>/dev/null || true
  exit 1
fi

log "Starting HBase REST gateway on 8085"
"${HBASE_DAEMON}" --config "${HBASE_CONF_DIR}" start rest -p 8085

# Wait until REST reports cluster version before declaring startup done.
for i in $(seq 1 45); do
  if curl -fsS http://127.0.0.1:8085/version/cluster >/dev/null 2>&1; then
    log "REST gateway is up on 8085 after ~$((i))s"
    break
  fi
  sleep 1
done

log "Starting HBase Thrift server on 9090 (non-fatal if the optional daemon fails)"
if "${HBASE_DAEMON}" --config "${HBASE_CONF_DIR}" start thrift -p 9090; then
  log "Thrift daemon launch requested"
else
  log "WARN: Thrift daemon failed to launch; REST (8085) remains the HBase gateway"
fi

cleanup() {
  log "Stopping HBase daemons"
  "${HBASE_DAEMON}" --config "${HBASE_CONF_DIR}" stop thrift >/dev/null 2>&1 || true
  "${HBASE_DAEMON}" --config "${HBASE_CONF_DIR}" stop rest >/dev/null 2>&1 || true
  "${HBASE_DAEMON}" --config "${HBASE_CONF_DIR}" stop master >/dev/null 2>&1 || true
  exit 0
}
trap cleanup TERM INT

log "HBase standalone startup complete; watching HMaster process"
while true; do
  if ! pgrep -f 'org\.apache\.hadoop\.hbase\.master\.HMaster' >/dev/null 2>&1; then
    log "ERROR: HMaster process exited unexpectedly; dumping last 80 log lines"
    tail -n 80 "${HBASE_LOG_DIR}"/*master*.log 2>/dev/null || true
    exit 1
  fi
  sleep 10 &
  wait $! || true
done