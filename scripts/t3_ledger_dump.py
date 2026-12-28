#!/usr/bin/env python3
"""FinRisk-BigData-Platform | T3 ledger dump helper (runs inside fin-etl).

Outputs PG public.gov_etl_runs rows for a batch (job_name='seatunnel_ingest') and a
read-only row-count snapshot of the 3 whitelist tables (risk_mart.*) to prove T3
never writes production whitelist tables.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
from pathlib import Path


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--batch-id", default="T2-20261228-SEED42")
    ap.add_argument("--out", required=True)
    args = ap.parse_args()

    import psycopg

    env = dict(os.environ)
    cfg = {
        "host": env.get("FIN_DB_HOST", "fin-pg"),
        "port": int(env.get("FIN_DB_PORT", "5432")),
        "dbname": env.get("POSTGRES_DB", "fin_gov"),
        "user": env.get("POSTGRES_USER", "fin_admin"),
        "password": env["POSTGRES_PASSWORD"],
    }
    out: dict = {"batch_id": args.batch_id, "gov_etl_runs": [], "risk_mart_row_counts": {}}
    with psycopg.connect(**cfg) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT run_id::text, batch_id, job_name, data_origin, evidence_label, status, exit_code, "
                "rows_read, rows_written, source_watermark, quality_status, failed_rule_ids::text, "
                "image_digest, config_hash, started_at, finished_at, last_heartbeat_at, target_watermark, "
                "error_summary FROM public.gov_etl_runs WHERE batch_id=%s AND job_name='seatunnel_ingest' "
                "ORDER BY started_at, run_id",
                (args.batch_id,),
            )
            cols = [d.name for d in cur.description]
            for row in cur.fetchall():
                rec = {}
                for k, v in zip(cols, row):
                    rec[k] = v.isoformat() if isinstance(v, dt.datetime) else v
                out["gov_etl_runs"].append(rec)
            for tbl in ("ads_portfolio_risk_d", "dws_risk_segment_d", "ads_recon_check_d"):
                try:
                    cur.execute(f"SELECT COUNT(*) FROM risk_mart.{tbl}")
                    out["risk_mart_row_counts"][tbl] = int(cur.fetchone()[0])
                except Exception as exc:  # noqa: BLE001
                    conn.rollback()
                    out["risk_mart_row_counts"][tbl] = None
                    out.setdefault("risk_mart_errors", {})[tbl] = type(exc).__name__
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.out).write_text(json.dumps(out, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())