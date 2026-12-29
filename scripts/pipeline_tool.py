#!/usr/bin/env python3
"""DB helper for run_pipeline.sh: DDL apply, ledger rows, publish call, advisory lock holder."""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import signal
import sys
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from governance.model import (  # noqa: E402
    LABEL, ORIGIN, guard_publish_allowed, split_sql_statements, validate_isolation,
)


def resolve_labels(batch_id: str | None) -> tuple[str, str]:
    if batch_id:
        for base in (Path("/warehouse_hdfs"), ROOT / "warehouse_hdfs", Path("warehouse_hdfs")):
            p = base / "landing" / "home_credit" / batch_id / "manifest.json"
            if p.is_file():
                try:
                    doc = json.loads(p.read_text(encoding="utf-8"))
                    if doc.get("data_origin") and doc.get("evidence_label"):
                        return str(doc["data_origin"]), str(doc["evidence_label"])
                except Exception:
                    pass
    return (os.environ.get("FIN_DATA_ORIGIN", ORIGIN), os.environ.get("FIN_EVIDENCE_LABEL", LABEL))


def pg_cfg() -> dict:
    return {
        "host": os.environ.get("FIN_DB_HOST", "fin-pg"),
        "port": int(os.environ.get("FIN_DB_PORT", "5432")),
        "dbname": os.environ.get("FIN_DB_NAME", os.environ.get("POSTGRES_DB", "fin_gov")),
        "user": os.environ.get("POSTGRES_USER", "fin_admin"),
        "password": os.environ.get("POSTGRES_PASSWORD", ""),
        "connect_timeout": 5,
    }


def out(payload: dict) -> None:
    print(json.dumps(payload, ensure_ascii=False, default=str), flush=True)


def cmd_init_ddl(args) -> int:
    import psycopg
    sql = Path(args.ddl).read_text(encoding="utf-8")
    stmts = split_sql_statements(sql)
    with psycopg.connect(**pg_cfg(), autocommit=True) as conn:
        for stmt in stmts:
            conn.execute(stmt)
    out({"status": "OK", "statements": len(stmts), "ddl": args.ddl})
    return 0


def cmd_ledger_start(args) -> int:
    import psycopg
    with psycopg.connect(**pg_cfg(), autocommit=True) as conn:
        conn.execute(
            "INSERT INTO public.gov_etl_runs (run_id, batch_id, job_name, data_origin, evidence_label, "
            "status, started_at, last_heartbeat_at, config_hash) VALUES (%s,%s,%s,%s,%s,'RUNNING',now(),now(),%s)",
            (args.run_id, args.batch_id, args.job_name, ORIGIN, LABEL, args.config_hash))
    out({"status": "RUNNING", "run_id": args.run_id, "job_name": args.job_name, "batch_id": args.batch_id})
    return 0


def cmd_ledger_finish(args) -> int:
    import psycopg
    failed = json.loads(args.failed_rule_ids_json or "[]")
    qstatus = args.quality_status or None
    err_summary = args.error_summary or None
    with psycopg.connect(**pg_cfg(), autocommit=True) as conn:
        conn.execute(
            "UPDATE public.gov_etl_runs SET status=%s, exit_code=%s, quality_status=%s, failed_rule_ids=%s::jsonb, "
            "finished_at=now(), last_heartbeat_at=now(), error_summary=%s, "
            "rows_written=COALESCE(%s, rows_written) WHERE run_id=%s",
            (args.status, args.exit_code, qstatus, json.dumps(failed, ensure_ascii=False),
             err_summary, args.rows_written, args.run_id))
    out({"status": args.status, "exit_code": args.exit_code, "run_id": args.run_id})
    return 0


def _read_json(path: str | None) -> dict | None:
    if not path:
        return None
    p = Path(path)
    if not p.is_file():
        return None
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except Exception:
        return None


def cmd_bundle(args) -> int:
    gate = _read_json(args.gate_out)
    publish = _read_json(args.publish_out)
    payload = {
        "result_version": "t5-pipeline-v1",
        "run_id": args.run_id,
        "batch_id": args.batch_id,
        "ledger_batch_id": args.ledger_batch_id,
        "stat_date": args.stat_date,
        "drill": bool(args.drill),
        "run_tag": args.run_tag,
        "status": args.status,
        "exit_code": args.exit_code,
        "quality_status": gate.get("quality_status") if gate else None,
        "failed_rule_ids": gate.get("failed_rule_ids") if gate else [],
        "gate": ({k: gate.get(k) for k in ("result_version", "run_id", "gate_status", "quality_status",
                                            "ledger_status", "exit_code", "failed_rule_ids",
                                            "failed_p0_rule_ids", "failed_p1_rule_ids", "counts",
                                            "duration_sec", "staging_schema", "warehouse_root")}
                 if gate else None),
        "publish": publish,
        "failed_gate_rules": ([r for r in (gate or {}).get("rules", []) if not r.get("passed")]
                              if gate else []),
        "error": args.error,
        "data_origin": ORIGIN,
        "evidence_label": LABEL,
        "finished_at": dt.datetime.now(dt.timezone.utc).isoformat(),
    }
    if args.out:
        Path(args.out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out).write_text(json.dumps(payload, ensure_ascii=False, default=str) + "\n", encoding="utf-8")
    out({k: payload[k] for k in ("result_version", "run_id", "batch_id", "ledger_batch_id", "stat_date",
                                 "drill", "status", "exit_code", "quality_status", "failed_rule_ids",
                                 "error", "finished_at")})
    return 0


def cmd_publish(args) -> int:
    import psycopg
    try:
        guard_publish_allowed(drill=False, staging_schema=args.staging_schema, target_schema="risk_mart")
    except ValueError as exc:
        out({"error": "PUBLISH_GUARD", "message": str(exc)})
        return 1
    try:
        with psycopg.connect(**pg_cfg(), autocommit=True) as conn:
            conn.execute(
                "INSERT INTO public.gov_etl_runs (run_id, batch_id, job_name, data_origin, evidence_label, "
                "status, started_at, last_heartbeat_at) VALUES (%s,%s,'publish_pg',%s,%s,'RUNNING',now(),now())",
                (args.run_id, args.batch_id, ORIGIN, LABEL))
            try:
                with conn.transaction():
                    with conn.cursor() as cur:
                        cur.execute("SELECT publish_id, publish_status, rows_portfolio, rows_segment, rows_recon, "
                                    "content_sha256, as_of_ts FROM public.gov_publish_risk_mart(%s,%s,%s)",
                                    (args.batch_id, args.stat_date, args.run_id))
                        row = cur.fetchone()
                        cols = [d.name for d in cur.description]
                        data = dict(zip(cols, row))
                rows_written = int(data["rows_portfolio"]) + int(data["rows_segment"]) + int(data["rows_recon"])
                error_summary = ("publish_status=SKIPPED_IDEMPOTENT no-op"
                                 if data["publish_status"] == "SKIPPED_IDEMPOTENT" else None)
                conn.execute(
                    "UPDATE public.gov_etl_runs SET status='SUCCEEDED', exit_code=0, quality_status='PASS', "
                    "rows_written=%s, target_watermark=%s, finished_at=now(), last_heartbeat_at=now(), "
                    "error_summary=%s WHERE run_id=%s",
                    (rows_written, data["as_of_ts"], error_summary, args.run_id))
            except Exception as exc:
                conn.execute(
                    "UPDATE public.gov_etl_runs SET status='FAILED', exit_code=1, finished_at=now(), "
                    "last_heartbeat_at=now(), error_summary=%s WHERE run_id=%s",
                    (f"{type(exc).__name__}: {exc}"[:2000], args.run_id))
                raise
        payload = {
            "result_version": "t5-publish-v1",
            "status": "SUCCEEDED",
            "publish_status": data["publish_status"],
            "publish_id": str(data["publish_id"]),
            "batch_id": args.batch_id,
            "stat_date": args.stat_date,
            "run_id": args.run_id,
            "rows_portfolio": int(data["rows_portfolio"]),
            "rows_segment": int(data["rows_segment"]),
            "rows_recon": int(data["rows_recon"]),
            "content_sha256": data["content_sha256"],
            "as_of_ts": data["as_of_ts"],
            "idempotent_skip": data["publish_status"] == "SKIPPED_IDEMPOTENT",
            "data_origin": ORIGIN,
            "evidence_label": LABEL,
        }
        if args.out:
            Path(args.out).parent.mkdir(parents=True, exist_ok=True)
            Path(args.out).write_text(json.dumps(payload, ensure_ascii=False, default=str) + "\n", encoding="utf-8")
        out(payload)
        return 0
    except Exception as exc:
        payload = {"error": "PUBLISH_FAILED", "message": f"{type(exc).__name__}: {exc}",
                   "exit_code": 1, "batch_id": args.batch_id, "stat_date": args.stat_date, "run_id": args.run_id}
        if args.out:
            try:
                Path(args.out).parent.mkdir(parents=True, exist_ok=True)
                Path(args.out).write_text(json.dumps(payload, ensure_ascii=False, default=str) + "\n", encoding="utf-8")
            except Exception:
                pass
        out(payload)
        return 1


def cmd_hold_lock(args) -> int:
    import psycopg
    ready = Path(args.ready_file)
    stop = Path(args.stop_file)
    stop_requested = {"v": False}

    def _handler(signum, frame):
        stop_requested["v"] = True

    signal.signal(signal.SIGTERM, _handler)
    signal.signal(signal.SIGINT, _handler)
    ready.parent.mkdir(parents=True, exist_ok=True)
    try:
        conn = psycopg.connect(**pg_cfg(), autocommit=True)
    except Exception as exc:
        ready.write_text(f"CONNECT_FAILED {type(exc).__name__}: {exc}", encoding="utf-8")
        return 1
    acquired = False
    deadline = time.time() + float(args.timeout)
    try:
        while time.time() < deadline and not stop_requested["v"]:
            acquired = bool(conn.execute("SELECT pg_try_advisory_lock(hashtextextended(%s, 0))",
                                        (args.lock_name,)).fetchone()[0])
            if acquired:
                break
            time.sleep(0.25)
        if not acquired:
            ready.write_text("LOCK_TIMEOUT", encoding="utf-8")
            return 1
        ready.write_text("ACQUIRED", encoding="utf-8")
        while not stop_requested["v"] and not stop.exists():
            time.sleep(0.25)
        return 0
    finally:
        try:
            if acquired:
                conn.execute("SELECT pg_advisory_unlock(hashtextextended(%s, 0))", (args.lock_name,))
        except Exception:
            pass
        try:
            conn.close()
        except Exception:
            pass


def main() -> int:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("init-ddl")
    p.add_argument("--ddl", required=True)
    p.set_defaults(fn=cmd_init_ddl)

    p = sub.add_parser("ledger-start")
    p.add_argument("--run-id", required=True)
    p.add_argument("--batch-id", required=True)
    p.add_argument("--job-name", required=True)
    p.add_argument("--config-hash", default=None)
    p.set_defaults(fn=cmd_ledger_start)

    p = sub.add_parser("ledger-finish")
    p.add_argument("--run-id", required=True)
    p.add_argument("--status", required=True)
    p.add_argument("--exit-code", type=int, required=True)
    p.add_argument("--quality-status", default=None)
    p.add_argument("--failed-rule-ids-json", default="[]")
    p.add_argument("--error-summary", default=None)
    p.add_argument("--rows-written", type=int, default=None)
    p.set_defaults(fn=cmd_ledger_finish)

    p = sub.add_parser("bundle")
    p.add_argument("--out", default=None)
    p.add_argument("--run-id", required=True)
    p.add_argument("--batch-id", required=True)
    p.add_argument("--ledger-batch-id", required=True)
    p.add_argument("--stat-date", required=True)
    p.add_argument("--run-tag", default=None)
    p.add_argument("--status", required=True)
    p.add_argument("--exit-code", type=int, required=True)
    p.add_argument("--gate-out", default=None)
    p.add_argument("--publish-out", default=None)
    p.add_argument("--error", default=None)
    p.add_argument("--drill", action="store_true")
    p.set_defaults(fn=cmd_bundle)

    p = sub.add_parser("publish")
    p.add_argument("--run-id", required=True)
    p.add_argument("--batch-id", required=True)
    p.add_argument("--stat-date", required=True)
    p.add_argument("--staging-schema", default="risk_staging")
    p.add_argument("--out", default=None)
    p.set_defaults(fn=cmd_publish)

    p = sub.add_parser("hold-lock")
    p.add_argument("--lock-name", required=True)
    p.add_argument("--ready-file", required=True)
    p.add_argument("--stop-file", required=True)
    p.add_argument("--timeout", type=float, default=30.0)
    p.set_defaults(fn=cmd_hold_lock)

    args = ap.parse_args()
    global ORIGIN, LABEL
    ORIGIN, LABEL = resolve_labels(getattr(args, "batch_id", None))
    try:
        return int(args.fn(args))
    except Exception as exc:
        out({"error": "INFRASTRUCTURE_ERROR", "message": f"{type(exc).__name__}: {exc}", "exit_code": 1})
        return 1


if __name__ == "__main__":
    sys.exit(main())