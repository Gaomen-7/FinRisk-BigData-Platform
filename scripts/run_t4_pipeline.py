#!/usr/bin/env python3
"""FinRisk-BigData-Platform | T4 pipeline orchestrator (runs inside fin-etl).

Executes strictly serial PySpark jobs in one container (Spark local[2], driver 1536m):
  1. job_dwd.py            -> DWD 5 tables + 4 pre-aggregations + dwd_client_wide
  2. job_ads.py            -> ADS portfolio / DWS segments / recon Parquet snapshots
  3. load_staging()        -> risk_staging.* (PG staging ONLY; risk_mart stays untouched)
  4. job_hbase_profile.py  -> HBase risk:client_profile_snapshot (REST) + replay buffer
Each job is recorded in public.gov_etl_runs (status SUCCEEDED/FAILED). Never runs
concurrently with SeaTunnel. Exit code 0 only when every step succeeds.
"""
from __future__ import annotations

import argparse
import datetime as dt
import glob
import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
import uuid
from pathlib import Path

import psycopg
import pyarrow.parquet as pq

ORIGIN = "SYNTHETIC_HOME_CREDIT_SEED42"
LABEL = "模拟"
IMAGE_DIGEST = "finrisk/fin-etl:1.0.0"
WAREHOUSE = Path("/warehouse_hdfs")

STAGING_TABLES = {
    "ads_portfolio_risk_d": {
        "pg": "risk_staging.ads_portfolio_risk_d_stg",
        "cols": ["stat_date", "data_origin", "evidence_label", "apply_cnt", "default_cnt", "default_rate",
                 "avg_credit_amt", "cash_loan_rate", "annuity_income_ratio", "bureau_active_per_client",
                 "bureau_overdue_client_rate", "instalment_dpd_pos_rate", "instalment_dpd30_rate",
                 "prev_refuse_rate", "recon_diff_rate", "bureau_covered_cnt", "due_instalment_cnt",
                 "prev_app_cnt", "as_of_ts"],
    },
    "dws_risk_segment_d": {
        "pg": "risk_staging.dws_risk_segment_d_stg",
        "cols": ["stat_date", "segment_type", "segment_value", "data_origin", "evidence_label", "apply_cnt",
                 "default_cnt", "default_rate", "avg_credit_amt", "cash_loan_rate", "annuity_income_ratio",
                 "bureau_active_per_client", "bureau_overdue_client_rate", "instalment_dpd_pos_rate",
                 "instalment_dpd30_rate", "prev_refuse_rate", "bureau_covered_cnt", "due_instalment_cnt",
                 "prev_app_cnt", "as_of_ts"],
    },
    "ads_recon_check_d": {
        "pg": "risk_staging.ads_recon_check_d_stg",
        "cols": ["stat_date", "source_system", "recon_rule_code", "source_cnt", "target_cnt", "cnt_diff",
                 "source_amt", "target_amt", "amt_diff", "recon_status", "data_origin", "evidence_label",
                 "as_of_ts"],
    },
}


def now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def log(stage: str, msg: str, **fields) -> None:
    rec = {"ts": now().isoformat(), "stage": stage, "msg": msg, **fields}
    print(json.dumps(rec, ensure_ascii=False, default=str), flush=True)


def pg_cfg() -> dict:
    return {
        "host": os.environ.get("FIN_DB_HOST", "fin-pg"),
        "port": int(os.environ.get("FIN_DB_PORT", "5432")),
        "dbname": os.environ.get("FIN_DB_NAME", os.environ.get("POSTGRES_DB", "fin_gov")),
        "user": os.environ.get("POSTGRES_USER", "fin_admin"),
        "password": os.environ["POSTGRES_PASSWORD"],
    }


def find_spark_submit() -> str:
    cands = [os.environ.get("SPARK_HOME", "") + "/bin/spark-submit",
             shutil.which("spark-submit") or "",
             *glob.glob("/usr/local/lib/python*/site-packages/pyspark/bin/spark-submit"),
             *glob.glob("/usr/local/lib/python*/dist-packages/pyspark/bin/spark-submit")]
    for c in cands:
        if c and Path(c).is_file():
            return c
    raise RuntimeError("spark-submit not found in fin-etl")


def spark_base_cmd(master: str = "local[2]", driver_memory: str = "1536m") -> list[str]:
    return [
        find_spark_submit(), "--master", master, "--driver-memory", driver_memory,
        "--conf", "spark.driver.extraJavaOptions=-Dderby.system.home=/warehouse_hdfs/_state/derby "
                  "-XX:MaxMetaspaceSize=256m -XX:ReservedCodeCacheSize=128m",
        "--conf", "spark.local.dir=/warehouse_hdfs/_state/spark-tmp",
        "--conf", "spark.sql.warehouse.dir=/warehouse_hdfs/_state/spark-warehouse",
        "--conf", "spark.ui.enabled=false",
        "--conf", "spark.driver.host=127.0.0.1",
        "--conf", "spark.driver.bindAddress=127.0.0.1",
    ]


def run_spark_job(script: Path, job_args: list[str], log_path: Path, master: str = "local[2]",
                  driver_memory: str = "1536m") -> tuple[int, float]:
    cwd = WAREHOUSE / "_state" / "_cwd"
    cwd.mkdir(parents=True, exist_ok=True)
    cmd = spark_base_cmd(master, driver_memory) + [str(script)] + job_args
    env = dict(os.environ)
    env.setdefault("PYSPARK_PYTHON", "python3")
    log("pipeline", "spark-submit start", script=str(script), log=str(log_path))
    t0 = time.time()
    with log_path.open("w", encoding="utf-8") as fh:
        fh.write("# " + " ".join(cmd) + "\n")
        fh.flush()
        rc = subprocess.run(cmd, cwd=str(cwd), env=env, stdout=fh, stderr=subprocess.STDOUT).returncode
    return rc, round(time.time() - t0, 2)


def run_python_job(script: Path, job_args: list[str], log_path: Path) -> tuple[int, float]:
    """Run a pure-Python job script in a fresh process (no Spark JVM), serial and logged."""
    cwd = WAREHOUSE / "_state" / "_cwd"
    cwd.mkdir(parents=True, exist_ok=True)
    cmd = [sys.executable, str(script)] + job_args
    env = dict(os.environ)
    env.setdefault("PYSPARK_PYTHON", "python3")
    log("pipeline", "python job start", script=str(script), log=str(log_path))
    t0 = time.time()
    with log_path.open("w", encoding="utf-8") as fh:
        fh.write("# " + " ".join(cmd) + "\n")
        fh.flush()
        rc = subprocess.run(cmd, cwd=str(cwd), env=env, stdout=fh, stderr=subprocess.STDOUT).returncode
    return rc, round(time.time() - t0, 2)


def apply_staging_ddl(conn: psycopg.Connection, ddl_path: Path) -> int:
    raw_lines = ddl_path.read_text(encoding="utf-8").splitlines()
    body = "\n".join(ln for ln in raw_lines if not ln.strip().startswith("--"))
    stmts = [s.strip() for s in body.split(";") if s.strip()]
    with conn.cursor() as cur:
        for st in stmts:
            cur.execute(st)
    conn.commit()
    return len(stmts)


def _read_parquet_rows(dir_path: Path) -> list[dict]:
    rows: list[dict] = []
    for f in sorted(dir_path.glob("*.parquet")):
        rows.extend(pq.ParquetFile(f).read().to_pylist())
    return rows


def load_staging(conn: psycopg.Connection, ads_result: dict, staging_run_id: str,
                 batch_id: str, stat_date: str) -> dict:
    stats: dict = {"staging_run_id": staging_run_id, "tables": {}}
    with conn.cursor() as cur:
        for table, spec in STAGING_TABLES.items():
            target = Path(ads_result["outputs"][table]["target"])
            rows = _read_parquet_rows(target)
            cur.execute(f"DELETE FROM {spec['pg']} WHERE batch_id = %s AND stat_date = %s", (batch_id, stat_date))
            deleted = cur.rowcount
            cols = spec["cols"]
            col_sql = ", ".join(["run_id", "batch_id"] + cols + ["staged_at"])
            placeholders = ", ".join(["%s"] * (2 + len(cols)) + ["now()"])
            insert_sql = f"INSERT INTO {spec['pg']} ({col_sql}) VALUES ({placeholders})"
            values = []
            for r in rows:
                vals = [staging_run_id, batch_id]
                for c in cols:
                    v = r[c]
                    if c == "as_of_ts" and isinstance(v, dt.datetime) and v.tzinfo is None:
                        v = v.replace(tzinfo=dt.timezone.utc)
                    vals.append(v)
                values.append(tuple(vals))
            if values:
                cur.executemany(insert_sql, values)
            cur.execute(f"SELECT count(*), COALESCE(min(apply_cnt), 0) FROM {spec['pg']} "
                        f"WHERE batch_id = %s AND stat_date = %s" if "apply_cnt" in cols else
                        f"SELECT count(*), NULL FROM {spec['pg']} WHERE batch_id = %s AND stat_date = %s",
                        (batch_id, stat_date))
            cnt, min_apply = cur.fetchone()
            stats["tables"][table] = {"staging_table": spec["pg"], "rows_deleted_same_batch": deleted,
                                      "rows_inserted": len(rows), "rows_in_staging": int(cnt),
                                      "min_apply_cnt": int(min_apply) if min_apply is not None else None,
                                      "source_parquet": str(target)}
    conn.commit()
    return stats


def insert_ledger(conn: psycopg.Connection, batch_id: str, job_name: str, status: str, exit_code: int,
                  rows_read: int | None, rows_written: int | None, started_at: dt.datetime,
                  finished_at: dt.datetime, config_hash: str, error_summary: str | None = None) -> str:
    run_id = str(uuid.uuid4())
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO public.gov_etl_runs "
            "(run_id, batch_id, job_name, data_origin, evidence_label, status, exit_code, rows_read, rows_written, "
            " source_watermark, target_watermark, image_digest, config_hash, started_at, finished_at, "
            " last_heartbeat_at, quality_status, error_summary) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NULL, %s)",
            (run_id, batch_id, job_name, ORIGIN, LABEL, status, exit_code, rows_read, rows_written,
             batch_id, finished_at, IMAGE_DIGEST, config_hash, started_at, finished_at, finished_at,
             (error_summary or None) if status != "SUCCEEDED" else None),
        )
    conn.commit()
    return run_id


def main() -> int:
    ap = argparse.ArgumentParser(description="T4 warehouse pipeline (run inside fin-etl)")
    ap.add_argument("--batch-id", default="T2-20261228-SEED42")
    ap.add_argument("--stat-date", default="2026-12-28")
    ap.add_argument("--run-tag", default="RUN1")
    ap.add_argument("--logs-dir", default="/logs")
    ap.add_argument("--jobs-dir", default="/spark-jobs")
    ap.add_argument("--scripts-dir", default="/scripts")
    ap.add_argument("--skip-hbase", action="store_true")
    ap.add_argument("--core-only", action="store_true",
                    help="real source has no channel_events: run DWD/preagg/wide without channel tables")
    ap.add_argument("--out", default=None)
    args = ap.parse_args()
    global ORIGIN, LABEL
    landing_manifest = WAREHOUSE / "landing" / "home_credit" / args.batch_id / "manifest.json"
    if landing_manifest.is_file():
        lm = json.loads(landing_manifest.read_text(encoding="utf-8"))
        ORIGIN = lm.get("data_origin") or os.environ.get("FIN_DATA_ORIGIN", ORIGIN)
        LABEL = lm.get("evidence_label") or os.environ.get("FIN_EVIDENCE_LABEL", LABEL)
        if lm.get("core_only") is True:
            args.core_only = True
    else:
        ORIGIN = os.environ.get("FIN_DATA_ORIGIN", ORIGIN)
        LABEL = os.environ.get("FIN_EVIDENCE_LABEL", LABEL)
    os.environ["FIN_DATA_ORIGIN"] = ORIGIN
    os.environ["FIN_EVIDENCE_LABEL"] = LABEL
    if args.core_only:
        os.environ["FIN_CORE_ONLY"] = "1"
    else:
        os.environ.pop("FIN_CORE_ONLY", None)
    logs_dir = Path(args.logs_dir)
    logs_dir.mkdir(parents=True, exist_ok=True)
    jobs_dir, scripts_dir = Path(args.jobs_dir), Path(args.scripts_dir)
    out_path = Path(args.out) if args.out else logs_dir / f"t4_pipeline_{args.run_tag}.json"
    t_start = time.time()
    pipeline: dict = {
        "pipeline": "t4_warehouse", "run_tag": args.run_tag, "batch_id": args.batch_id,
        "stat_date": args.stat_date, "data_origin": ORIGIN, "evidence_label": LABEL,
        "started_at": now().isoformat(), "steps": [], "errors": [],
    }
    cfg = pg_cfg()
    staging_run_id = str(uuid.uuid4())
    pipeline["staging_run_id"] = staging_run_id
    conn = psycopg.connect(**cfg)
    try:
        # ---------- 1. DWD (two processes: Spark JVM staging, then pure-Python publish) ----------
        started = now()
        dwd_out = logs_dir / f"t4_dwd_{args.run_tag}.json"
        dwd_stage_out = logs_dir / f"t4_dwd_{args.run_tag}_spark.json"
        rc1, dur1 = run_spark_job(jobs_dir / "job_dwd.py",
                                  ["--batch-id", args.batch_id, "--run-tag", args.run_tag,
                                   "--phase", "spark", "--out", str(dwd_stage_out)],
                                  logs_dir / f"t4_dwd_{args.run_tag}.log")
        stage_res = json.loads(dwd_stage_out.read_text(encoding="utf-8")) if dwd_stage_out.exists() else {}
        rc2, dur2 = 1, 0.0
        if rc1 == 0 and stage_res.get("stage_spec"):
            # fresh process, no JVM: fingerprint + atomic publish of the 10 staged DWD partitions
            rc2, dur2 = run_python_job(jobs_dir / "job_dwd.py",
                                       ["--phase", "publish", "--stage-spec", stage_res["stage_spec"],
                                        "--out", str(dwd_out)],
                                       logs_dir / f"t4_dwd_publish_{args.run_tag}.log")
        rc, dur = (rc2 if rc2 == 0 else rc1), round(dur1 + dur2, 2)
        dwd_res = json.loads(dwd_out.read_text(encoding="utf-8")) if dwd_out.exists() else {}
        finished = now()
        ok = rc == 0 and dwd_res.get("status") == "SUCCEEDED"
        cfg_hash = hashlib.sha256(json.dumps({"job": "spark_dwd", "batch": args.batch_id, "run_tag": args.run_tag}).encode()).hexdigest()
        dwd_run_id = insert_ledger(conn, args.batch_id, "spark_dwd", "SUCCEEDED" if ok else "FAILED", rc,
                                   dwd_res.get("rows_read_ods_total"), dwd_res.get("rows_written_dwd_total"),
                                   started, finished, cfg_hash,
                                   "; ".join(dwd_res.get("errors", [])) or f"spark-submit rc={rc}")
        pipeline["spark_dwd"] = {**dwd_res, "gov_etl_run_id": dwd_run_id, "spark_submit_rc": rc,
                                 "spark_submit_sec": dur}
        pipeline["steps"].append({"step": "spark_dwd", "status": "SUCCEEDED" if ok else "FAILED",
                                  "run_id": dwd_run_id, "duration_sec": dur})
        if not ok:
            pipeline["errors"].append(f"spark_dwd failed rc={rc} errors={dwd_res.get('errors')}")
            raise RuntimeError("spark_dwd failed")

        # ---------- 2. ADS / DWS Parquet + 3. PG staging ----------
        started = now()
        ads_out = logs_dir / f"t4_ads_{args.run_tag}.json"
        rc, dur = run_spark_job(jobs_dir / "job_ads.py",
                                ["--batch-id", args.batch_id, "--stat-date", args.stat_date,
                                 "--run-tag", args.run_tag, "--out", str(ads_out)],
                                logs_dir / f"t4_ads_{args.run_tag}.log")
        ads_res = json.loads(ads_out.read_text(encoding="utf-8")) if ads_out.exists() else {}
        ok = rc == 0 and ads_res.get("status") == "SUCCEEDED"
        pipeline["spark_ads"] = {**ads_res, "spark_submit_rc": rc, "spark_submit_sec": dur}
        pipeline["steps"].append({"step": "spark_ads", "status": "SUCCEEDED" if ok else "FAILED",
                                  "duration_sec": dur})
        if not ok:
            finished = now()
            cfg_hash = hashlib.sha256(json.dumps({"job": "spark_ads", "batch": args.batch_id, "run_tag": args.run_tag}).encode()).hexdigest()
            rid = insert_ledger(conn, args.batch_id, "spark_ads", "FAILED", rc, 100000, None, started, finished,
                                cfg_hash, "; ".join(ads_res.get("errors", [])) or f"spark-submit rc={rc}")
            pipeline["spark_ads"]["gov_etl_run_id"] = rid
            pipeline["errors"].append(f"spark_ads failed rc={rc} errors={ads_res.get('errors')}")
            raise RuntimeError("spark_ads failed")
        n_ddl = apply_staging_ddl(conn, scripts_dir / "sql" / "t4_risk_staging_ddl.sql")
        staging_stats = load_staging(conn, ads_res, staging_run_id, args.batch_id, args.stat_date)
        staging_stats["ddl_statements_executed"] = n_ddl
        pipeline["staging"] = staging_stats
        ads_rows_written = sum(t["rows_inserted"] for t in staging_stats["tables"].values())
        finished = now()
        cfg_hash = hashlib.sha256(json.dumps({"job": "spark_ads", "batch": args.batch_id, "stat_date": args.stat_date,
                                              "run_tag": args.run_tag}).encode()).hexdigest()
        ads_rows_read = int((pipeline.get("spark_dwd", {}).get("fanout_guard", {}) or {}).get(
            "application_scope_a_rows", 100000) or 100000)
        ads_run_id = insert_ledger(conn, args.batch_id, "spark_ads", "SUCCEEDED", rc, ads_rows_read, ads_rows_written,
                                   started, finished, cfg_hash)
        pipeline["spark_ads"]["gov_etl_run_id"] = ads_run_id
        pipeline["steps"].append({"step": "load_staging", "status": "SUCCEEDED",
                                  "rows_inserted": ads_rows_written, "staging_run_id": staging_run_id})

        # ---------- 4. HBase profile snapshot ----------
        started = now()
        hb_out = logs_dir / f"t4_hbase_{args.run_tag}.json"
        hb_args = ["--batch-id", args.batch_id, "--stat-date", args.stat_date,
                   "--run-tag", args.run_tag, "--out", str(hb_out)]
        if args.skip_hbase:
            hb_args.append("--skip-upload")
        rc, dur = run_spark_job(jobs_dir / "job_hbase_profile.py", hb_args,
                                logs_dir / f"t4_hbase_{args.run_tag}.log")
        hb_res = json.loads(hb_out.read_text(encoding="utf-8")) if hb_out.exists() else {}
        ok = rc == 0 and hb_res.get("status") == "SUCCEEDED"
        finished = now()
        cfg_hash = hashlib.sha256(json.dumps({"job": "spark_hbase_profile", "batch": args.batch_id, "run_tag": args.run_tag}).encode()).hexdigest()
        hb_run_id = insert_ledger(conn, args.batch_id, "spark_hbase_profile", "SUCCEEDED" if ok else "FAILED", rc,
                                  hb_res.get("rows"), (hb_res.get("upload") or {}).get("ok"), started, finished,
                                  cfg_hash, "; ".join(hb_res.get("errors", [])) or f"spark-submit rc={rc}")
        pipeline["spark_hbase_profile"] = {**hb_res, "gov_etl_run_id": hb_run_id, "spark_submit_rc": rc,
                                           "spark_submit_sec": dur}
        pipeline["steps"].append({"step": "spark_hbase_profile", "status": "SUCCEEDED" if ok else "FAILED",
                                  "run_id": hb_run_id, "duration_sec": dur})
        if not ok:
            pipeline["errors"].append(f"spark_hbase_profile failed rc={rc} errors={hb_res.get('errors')}")
            raise RuntimeError("spark_hbase_profile failed")
        pipeline["status"] = "SUCCEEDED"
    except Exception as exc:  # noqa: BLE001
        pipeline["errors"].append(f"{type(exc).__name__}: {exc}")
        pipeline["status"] = pipeline.get("status", "FAILED")
        if pipeline["status"] != "SUCCEEDED":
            pipeline["status"] = "FAILED"
    finally:
        try:
            conn.close()
        except Exception:  # noqa: BLE001
            pass
    pipeline["finished_at"] = now().isoformat()
    pipeline["duration_sec"] = round(time.time() - t_start, 2)
    out_path.write_text(json.dumps(pipeline, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    log("pipeline", "finished", status=pipeline.get("status"), duration_sec=pipeline["duration_sec"],
        errors=pipeline["errors"])
    return 0 if pipeline.get("status") == "SUCCEEDED" else 1


if __name__ == "__main__":
    raise SystemExit(main())