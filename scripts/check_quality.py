#!/usr/bin/env python3
"""T5 six-dimension data quality gate.

Exit codes (strictly aligned with docs/data_governance_rules.md):
  0  P0 all pass (P1 WARN allowed; quality_status WARN)
  2  P0 quality block (ledger row QUALITY_BLOCKED + 24 gov_quality_results rows always written)
  1  infrastructure or argument error (ledger row FAILED when DB is reachable)
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import sys
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from governance.model import (  # noqa: E402
    BATCH_RE, DATE_RE, DEFAULT_SLA_MINUTES, LABEL, ORIGIN, ORIGIN_LABEL_PAIRS, SCHEMA_RE, GateContext,
    decide_exit, validate_isolation,
)
from governance.rules import run_all, summarize  # noqa: E402


class ArgError(Exception):
    pass


class StrictParser(argparse.ArgumentParser):
    def error(self, message):  # argparse defaults to exit 2, which collides with P0 block
        raise ArgError(message)


def build_parser() -> StrictParser:
    p = StrictParser(description="FinRisk T5 six-dimension quality gate")
    p.add_argument("--batch-id", required=True)
    p.add_argument("--stat-date", required=True)
    p.add_argument("--staging-schema", default="risk_staging")
    p.add_argument("--warehouse-root", default="/warehouse_hdfs")
    p.add_argument("--run-id", default=None)
    p.add_argument("--drill", action="store_true")
    p.add_argument("--drill-id", default=None, help="DRILL-* ledger batch id (drill mode only)")
    p.add_argument("--orchestrator-run-id", default=None)
    p.add_argument("--sla-minutes", type=float, default=DEFAULT_SLA_MINUTES)
    p.add_argument("--tim-mode", choices=["historical", "daily"], default="historical")
    p.add_argument("--historical-backfill", action="store_true")
    p.add_argument("--expected-cutoff-ts", default=None)
    p.add_argument("--statement-timeout-ms", type=int, default=30000)
    p.add_argument("--db-host", default=None)
    p.add_argument("--db-port", type=int, default=None)
    p.add_argument("--data-origin", default=None)
    p.add_argument("--evidence-label", default=None)
    p.add_argument("--core-only", action="store_true")
    p.add_argument("--out", default=None)
    return p


def emit(payload: dict, out_path: str | None) -> None:
    text = json.dumps(payload, ensure_ascii=False, default=str)
    if out_path:
        p = Path(out_path)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(text + "\n", encoding="utf-8")


def emit_error(payload: dict, out_path: str | None) -> None:
    emit(payload, out_path)
    print(json.dumps(payload, ensure_ascii=False, default=str), flush=True)


def db_cfg(host_override=None, port_override=None) -> dict:
    return {
        "host": host_override or os.environ.get("GATE_DB_HOST") or os.environ.get("FIN_DB_HOST", "fin-pg"),
        "port": int(port_override or os.environ.get("GATE_DB_PORT") or os.environ.get("FIN_DB_PORT", "5432")),
        "dbname": os.environ.get("FIN_DB_NAME", os.environ.get("POSTGRES_DB", "fin_gov")),
        "user": os.environ.get("POSTGRES_USER", "fin_admin"),
        "password": os.environ.get("POSTGRES_PASSWORD", ""),
        "connect_timeout": 5,
        "autocommit": True,
    }


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    out_path = None
    try:
        try:
            args = parser.parse_args(argv)
            out_path = args.out
        except ArgError as exc:
            emit_error({"error": "INVALID_ARGUMENT", "message": str(exc), "exit_code": 1}, out_path)
            return 1
        out_path = args.out
        if not BATCH_RE.fullmatch(args.batch_id or ""):
            raise ArgError(f"invalid --batch-id: {args.batch_id!r}")
        if not DATE_RE.fullmatch(args.stat_date or ""):
            raise ArgError(f"invalid --stat-date (YYYY-MM-DD): {args.stat_date!r}")
        try:
            dt.date.fromisoformat(args.stat_date)
        except ValueError as exc:
            raise ArgError(f"invalid --stat-date: {exc}") from exc
        if args.tim_mode == "daily" and not args.expected_cutoff_ts:
            # daily mode defaults to now() cutoff; allowed
            pass
        if args.drill and not args.drill_id:
            raise ArgError("--drill requires --drill-id DRILL-...")
        if args.drill_id and not args.drill:
            raise ArgError("--drill-id is only valid together with --drill")
        ledger_batch_id = args.drill_id if args.drill else args.batch_id
        landing_manifest = Path(args.warehouse_root) / "landing" / "home_credit" / args.batch_id / "manifest.json"
        landing_doc = json.loads(landing_manifest.read_text(encoding="utf-8")) if landing_manifest.is_file() else {}
        origin = args.data_origin or landing_doc.get("data_origin") or os.environ.get("FIN_DATA_ORIGIN") or ORIGIN
        label = args.evidence_label or landing_doc.get("evidence_label") or os.environ.get("FIN_EVIDENCE_LABEL") or LABEL
        if (origin, label) not in ORIGIN_LABEL_PAIRS:
            raise ArgError(f"illegal data_origin/evidence_label pairing: {origin}/{label}")
        core_only = bool(args.core_only or landing_doc.get("core_only") is True)
        try:
            validate_isolation(drill=args.drill, staging_schema=args.staging_schema,
                               warehouse_root=args.warehouse_root, ledger_batch_id=ledger_batch_id)
        except ValueError as exc:
            raise ArgError(str(exc)) from exc
        run_id = args.run_id or str(uuid.uuid4())
        uuid.UUID(run_id)
        tim_mode = "historical" if args.historical_backfill else args.tim_mode
    except (ArgError, ValueError) as exc:
        emit_error({"error": "INVALID_ARGUMENT", "message": str(exc), "exit_code": 1}, out_path)
        return 1

    started = time.time()
    started_at = dt.datetime.now(dt.timezone.utc)
    job_name = "quality_gate_drill" if args.drill else "quality_gate"
    cfg_hash = hashlib.sha256(json.dumps({
        "batch_id": args.batch_id, "stat_date": args.stat_date, "staging_schema": args.staging_schema,
        "warehouse_root": args.warehouse_root, "run_id": run_id, "drill": args.drill,
        "sla_minutes": args.sla_minutes, "tim_mode": tim_mode,
        "expected_cutoff_ts": args.expected_cutoff_ts,
    }, sort_keys=True).encode()).hexdigest()

    conn = None
    try:
        import psycopg
    except Exception as exc:  # pragma: no cover
        emit_error({"error": "INFRASTRUCTURE_ERROR", "message": f"psycopg unavailable: {exc}", "exit_code": 1}, out_path)
        return 1

    try:
        conn = psycopg.connect(**db_cfg(args.db_host, args.db_port))
        conn.execute(f"SET statement_timeout = '{int(args.statement_timeout_ms)}ms'")
        conn.execute(
            "INSERT INTO public.gov_etl_runs (run_id, batch_id, job_name, data_origin, evidence_label, "
            "status, started_at, last_heartbeat_at, config_hash) VALUES (%s,%s,%s,%s,%s,'RUNNING',now(),now(),%s)",
            (run_id, ledger_batch_id, job_name, origin, label, cfg_hash))
    except Exception as exc:
        emit_error({"error": "INFRASTRUCTURE_ERROR", "message": f"database unavailable: {type(exc).__name__}: {exc}",
              "exit_code": 1, "batch_id": args.batch_id, "ledger_batch_id": ledger_batch_id,
              "stat_date": args.stat_date}, out_path)
        return 1

    def finish_ledger(status: str, exit_code: int, quality_status: str | None, failed: list[str],
                      error_summary: str | None = None) -> None:
        try:
            conn.execute(
                "UPDATE public.gov_etl_runs SET status=%s, exit_code=%s, quality_status=%s, "
                "failed_rule_ids=%s::jsonb, finished_at=now(), last_heartbeat_at=now(), "
                "rows_read=%s, rows_written=%s, error_summary=%s WHERE run_id=%s",
                (status, exit_code, quality_status, json.dumps(failed, ensure_ascii=False),
                 len(results), len(results), error_summary, run_id))
        except Exception as exc:  # pragma: no cover
            print(f"[GOV] WARN failed to finalize ledger row: {exc}", file=sys.stderr)

    results = []
    gate_started = started_at
    try:
        ctx = GateContext(
            conn, batch_id=args.batch_id, ledger_batch_id=ledger_batch_id, stat_date=args.stat_date,
            run_id=run_id, staging_schema=args.staging_schema, warehouse_root=args.warehouse_root,
            drill=args.drill, sla_minutes=args.sla_minutes, tim_mode=tim_mode,
            expected_cutoff_ts=args.expected_cutoff_ts, orchestrator_run_id=args.orchestrator_run_id,
            gap_started_at=gate_started, data_origin=origin, evidence_label=label, core_only=core_only,
        )

        def _progress(res):
            print(f"[GOV] {res.rule_id} {res.severity} {'PASS' if res.passed else 'FAIL'} "
                  f"dim={res.dimension}", file=sys.stderr, flush=True)

        results = run_all(ctx, on_result=_progress)
        # Independent audit transaction: P0 block always persists all 24 rows.
        params = [r.to_db_params(run_id, ledger_batch_id, origin, label) for r in results]
        with conn.transaction():
            with conn.cursor() as cur:
                cur.executemany(
                    "INSERT INTO public.gov_quality_results (run_id, batch_id, rule_id, dimension, severity, "
                    "passed, observed_value, threshold, sample_evidence_hash, data_origin, evidence_label) "
                    "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)", params)
        summary = summarize(results)
        p0_failed, p1_failed = summary["p0_failed"], summary["p1_failed"]
        exit_code, quality_status, ledger_status = decide_exit(p0_failed, p1_failed)
        failed = p0_failed + p1_failed
        err = None
        if p0_failed:
            err = "QUALITY_BLOCKED failed_rule_ids=" + ",".join(p0_failed)
        elif p1_failed:
            err = "P1_WARN failed_rule_ids=" + ",".join(p1_failed)
        finish_ledger(ledger_status, exit_code, quality_status, failed, err)
    except Exception as exc:  # infrastructure failure inside rule execution
        finish_ledger("FAILED", 1, None, [r.rule_id for r in results if not r.passed],
                      f"{type(exc).__name__}: {exc}")
        emit_error({"error": "INFRASTRUCTURE_ERROR", "message": f"{type(exc).__name__}: {exc}",
              "exit_code": 1, "batch_id": args.batch_id, "ledger_batch_id": ledger_batch_id,
              "stat_date": args.stat_date, "run_id": run_id, "rules_completed": len(results)}, out_path)
        return 1

    finished = dt.datetime.now(dt.timezone.utc)
    summary = summarize(results)
    payload = {
        "result_version": "t5-quality-gate-v1",
        "gate_status": summary["quality_status"],
        "quality_status": summary["quality_status"],
        "ledger_status": summary["ledger_status"],
        "exit_code": summary["exit_code"],
        "batch_id": args.batch_id,
        "ledger_batch_id": ledger_batch_id,
        "stat_date": args.stat_date,
        "run_id": run_id,
        "job_name": job_name,
        "drill": bool(args.drill),
        "staging_schema": args.staging_schema,
        "warehouse_root": args.warehouse_root,
        "core_only": core_only,
        "data_origin": origin,
        "evidence_label": label,
        "failed_rule_ids": summary["failed_rule_ids"],
        "failed_p0_rule_ids": summary["p0_failed"],
        "failed_p1_rule_ids": summary["p1_failed"],
        "counts": summary["counts"],
        "rules": [r.to_dict() for r in results],
        "started_at": started_at.isoformat(),
        "finished_at": finished.isoformat(),
        "duration_sec": round(time.time() - started, 3),
    }
    try:
        emit(payload, out_path)
    except Exception as exc:  # pragma: no cover
        print(json.dumps({"error": "OUTPUT_WRITE_FAILED", "message": str(exc)}, ensure_ascii=False))
        return 1
    print(json.dumps({k: payload[k] for k in (
        "gate_status", "quality_status", "ledger_status", "exit_code", "batch_id", "ledger_batch_id",
        "stat_date", "run_id", "failed_rule_ids", "counts", "duration_sec")}, ensure_ascii=False))
    return int(summary["exit_code"])


if __name__ == "__main__":
    sys.exit(main())