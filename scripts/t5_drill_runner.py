#!/usr/bin/env python3
"""T5 sandbox fault-injection drill runner (runs inside fin-etl).

Every drill copies the minimal warehouse tree into
/warehouse_hdfs/drill_sandbox/t5_drills/<name>/warehouse via hardlinks, mutates
only sandbox files or a dedicated PG schema risk_staging_drill_<name>, then drives
run_pipeline.sh in --drill mode. Main warehouse and risk_mart are verified unchanged.
"""
from __future__ import annotations

import argparse
import copy
import datetime as dt
import gc
import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
import uuid
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from governance.model import ORIGIN, LABEL  # noqa: E402
from governance.model import STAGING_TABLES  # noqa: E402

MAIN_ROOT = Path("/warehouse_hdfs")
DRILL_BASE = MAIN_ROOT / "drill_sandbox" / "t5_drills"
LOGS = Path("/logs")
CORE_TABLES = ("application", "bureau", "previous_application", "installments_payments")
DWD_TABLES = ("dwd_application", "dwd_bureau", "dwd_previous_application", "dwd_installments_payments")
MART_TABLES = ("ads_portfolio_risk_d", "dws_risk_segment_d", "ads_recon_check_d")


def pg_connect():
    import psycopg
    return psycopg.connect(
        host=os.environ.get("FIN_DB_HOST", "fin-pg"),
        port=int(os.environ.get("FIN_DB_PORT", "5432")),
        dbname=os.environ.get("FIN_DB_NAME", os.environ.get("POSTGRES_DB", "fin_gov")),
        user=os.environ.get("POSTGRES_USER", "fin_admin"),
        password=os.environ["POSTGRES_PASSWORD"],
        autocommit=True, connect_timeout=5)


def mart_snapshot(conn, stat_date: str) -> dict:
    out = {}
    for t in MART_TABLES:
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT count(*), COALESCE(md5(string_agg(row_to_json(x)::text, '|' ORDER BY row_to_json(x)::text)), '') "
                f"FROM risk_mart.{t} x WHERE stat_date=%s", (stat_date,))
            cnt, digest = cur.fetchone()
            cur.execute(f"SELECT max(as_of_ts) FROM risk_mart.{t} WHERE stat_date=%s", (stat_date,))
            as_of = cur.fetchone()[0]
        out[t] = {"rows": int(cnt), "md5_including_as_of_ts": digest,
                  "as_of_ts": as_of.isoformat() if as_of else None}
    combined = hashlib.sha256(json.dumps(out, sort_keys=True, default=str).encode()).hexdigest()
    return {"tables": out, "combined_sha256": combined}


def link_tree(src: Path, dst: Path) -> int:
    count = 0
    if not src.exists():
        return 0
    for root, _dirs, files in os.walk(src):
        rel = os.path.relpath(root, src)
        target_dir = dst / rel if rel != "." else dst
        target_dir.mkdir(parents=True, exist_ok=True)
        for f in files:
            os.link(Path(root) / f, target_dir / f)
            count += 1
    return count


def build_sandbox_warehouse(sandbox_wh: Path, batch: str, stat_date: str) -> int:
    if sandbox_wh.parent.exists():
        shutil.rmtree(sandbox_wh.parent)
    n = 0
    n += link_tree(MAIN_ROOT / "landing" / "home_credit" / batch, sandbox_wh / "landing" / "home_credit" / batch)
    for t in CORE_TABLES:
        n += link_tree(MAIN_ROOT / "ods" / t / f"batch_id={batch}", sandbox_wh / "ods" / t / f"batch_id={batch}")
    for t in DWD_TABLES:
        n += link_tree(MAIN_ROOT / "dwd" / t / f"batch_id={batch}", sandbox_wh / "dwd" / t / f"batch_id={batch}")
    n += link_tree(MAIN_ROOT / "dws" / "dws_risk_segment_d" / f"stat_date={stat_date}" / f"batch_id={batch}",
                   sandbox_wh / "dws" / "dws_risk_segment_d" / f"stat_date={stat_date}" / f"batch_id={batch}")
    n += link_tree(MAIN_ROOT / "dws" / "_audit" / "dws_segment_suppression_audit" / f"stat_date={stat_date}" / f"batch_id={batch}",
                   sandbox_wh / "dws" / "_audit" / "dws_segment_suppression_audit" / f"stat_date={stat_date}" / f"batch_id={batch}")
    for t in MART_TABLES:
        n += link_tree(MAIN_ROOT / "ads" / t / f"stat_date={stat_date}" / f"batch_id={batch}",
                       sandbox_wh / "ads" / t / f"stat_date={stat_date}" / f"batch_id={batch}")
    return n


def create_drill_schema(conn, schema: str) -> None:
    with conn.cursor() as cur:
        cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        cur.execute(f"CREATE SCHEMA {schema}")
        for stg in STAGING_TABLES.values():
            cur.execute(f"CREATE TABLE {schema}.{stg} (LIKE risk_staging.{stg} INCLUDING DEFAULTS)")
            cur.execute(f"INSERT INTO {schema}.{stg} SELECT * FROM risk_staging.{stg}")


def rewrite_dwd_table(sandbox_wh: Path, batch: str, table: str, transform) -> str:
    import pyarrow.parquet as pq
    directory = sandbox_wh / "dwd" / table / f"batch_id={batch}"
    files = sorted(directory.glob("*.parquet"))
    if len(files) != 1:
        raise RuntimeError(f"expected single parquet in {directory}, found {len(files)}")
    path = files[0]
    table_obj = pq.ParquetFile(str(path)).read()
    new_table = transform(table_obj)
    tmp = directory / f"part-drill-{uuid.uuid4().hex}.parquet"
    pq.write_table(new_table, tmp, compression="snappy")
    os.replace(tmp, path)  # replaces sandbox dir entry; original hardlink inode untouched
    rows = new_table.num_rows
    del table_obj, new_table
    gc.collect()
    return f"rewrote sandbox {table}: rows={rows}, file={path.name}"


def _replace_col(table, col_name: str, new_values):
    import pyarrow as pa
    idx = table.schema.get_field_index(col_name)
    field = table.schema.field(col_name)
    if pa.types.is_dictionary(field.type):
        arr = pa.array(new_values).dictionary_encode()
    else:
        arr = pa.array(new_values, type=field.type)
    return table.set_column(idx, col_name, arr)


# ---------------- mutation functions ----------------
def mutate_dup_pk(table):
    import pyarrow as pa
    return pa.concat_tables([table, table.slice(0, 1)])


def mutate_orphan(table):
    vals = table["sk_id_curr"].to_pylist()
    vals[0] = "0" * 64
    return _replace_col(table, "sk_id_curr", vals)


def mutate_sentinel_leak(table):
    emp = table["days_employed"].to_pylist()
    clean = table["clean_days_employed"].to_pylist()
    idx = next(i for i, v in enumerate(emp) if v == 365243)
    clean[idx] = 365243
    return _replace_col(table, "clean_days_employed", clean)


def mutate_dpd_sign(table):
    dpd = table["dpd_days"].to_pylist()
    flags = table["is_due"].to_pylist()
    pos = table["dpd_pos_flag"].to_pylist()
    changed = 0
    for i in range(len(dpd)):
        if flags[i] == 1 and pos[i] == 1:
            dpd[i] = -Decimal(dpd[i])
            changed += 1
            if changed >= 25:
                break
    if changed == 0:
        raise RuntimeError("no due positive rows found for DPD sign drill")
    return _replace_col(table, "dpd_days", dpd)


def stg_schema_name(name: str) -> str:
    return "risk_staging_drill_" + name.lower().replace("-", "_")


def drill_id_for(name: str) -> str:
    return f"DRILL-{name}-20261228"


def _pg_update(conn, schema: str, table: str, set_clause: str, where_clause: str, params: tuple) -> int:
    with conn.cursor() as cur:
        cur.execute(f"UPDATE {schema}.{table} SET {set_clause} WHERE {where_clause}", params)
        return cur.rowcount


def prepare_drill(drill: dict, conn, sandbox_wh: Path, schema: str, batch: str, stat_date: str) -> dict:
    name = drill["name"]
    info = {}
    kind = drill["kind"]
    if kind == "dup_pk":
        info["mutation"] = rewrite_dwd_table(sandbox_wh, batch, "dwd_application", mutate_dup_pk)
    elif kind == "orphan":
        info["mutation"] = rewrite_dwd_table(sandbox_wh, batch, "dwd_bureau", mutate_orphan)
    elif kind == "sentinel_leak":
        info["mutation"] = rewrite_dwd_table(sandbox_wh, batch, "dwd_application", mutate_sentinel_leak)
    elif kind == "dpd_sign":
        info["mutation"] = rewrite_dwd_table(sandbox_wh, batch, "dwd_installments_payments", mutate_dpd_sign)
    elif kind == "amt_tamper":
        rc = _pg_update(
            conn, schema, "ads_recon_check_d_stg",
            "target_amt = target_amt - 1000.00, amt_diff = source_amt - (target_amt - 1000.00)",
            "source_system='DWD_TO_ADS' AND recon_rule_code='RECON-AMT-CREDIT' AND batch_id=%s AND stat_date=%s",
            (batch, stat_date))
        info["mutation"] = f"recon stg tampered target_amt by -1000.00 on {rc} row(s)"
        if rc != 1:
            raise RuntimeError(f"amt_tamper expected 1 row updated, got {rc}")
    elif kind == "small_bucket":
        rc = _pg_update(
            conn, schema, "dws_risk_segment_d_stg",
            "apply_cnt = 49, default_cnt = 0, default_rate = 0",
            "segment_type='EDUCATION' AND segment_value='Academic degree' AND batch_id=%s AND stat_date=%s",
            (batch, stat_date))
        info["mutation"] = f"dws stg EDUCATION/Academic degree set apply_cnt=49 on {rc} row(s)"
        if rc != 1:
            raise RuntimeError(f"small_bucket expected 1 row, got {rc}")
    elif kind == "pii_leak":
        rc = _pg_update(
            conn, schema, "dws_risk_segment_d_stg",
            "segment_value = '13800138000'",
            "segment_type='EDUCATION' AND segment_value='Academic degree' AND batch_id=%s AND stat_date=%s",
            (batch, stat_date))
        info["mutation"] = f"dws stg segment_value replaced with phone-like 13800138000 on {rc} row(s)"
        if rc != 1:
            raise RuntimeError(f"pii_leak expected 1 row, got {rc}")
    elif kind == "label_forgery":
        rc = _pg_update(
            conn, schema, "ads_portfolio_risk_d_stg",
            "data_origin = 'KAGGLE_HOME_CREDIT', evidence_label = '模拟'",
            "batch_id=%s AND stat_date=%s", (batch, stat_date))
        info["mutation"] = f"portfolio stg label forged to KAGGLE_HOME_CREDIT/模拟 on {rc} row(s)"
        if rc != 1:
            raise RuntimeError(f"label_forgery expected 1 row, got {rc}")
    elif kind == "future_asof":
        rc = _pg_update(
            conn, schema, "ads_portfolio_risk_d_stg",
            "as_of_ts = now() + interval '2 hours'",
            "batch_id=%s AND stat_date=%s", (batch, stat_date))
        info["mutation"] = f"portfolio stg as_of_ts set to now()+2h on {rc} row(s)"
        if rc != 1:
            raise RuntimeError(f"future_asof expected 1 row, got {rc}")
    elif kind == "stale_watermark":
        info["mutation"] = "no data mutation; gate called with historical expected-cutoff-ts 2026-12-29T00:00:00Z"
    elif kind == "concurrent_writer":
        dummy_publish_id = str(uuid.uuid4())
        dummy_run_id = str(uuid.uuid4())
        drill_ledger = drill_id_for(name)
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO public.gov_publish_journal (publish_id, run_id, batch_id, stat_date, mode, status, "
                "started_at, message) VALUES (%s,%s,%s,%s,'DRILL','RUNNING',now(),%s)",
                (dummy_publish_id, dummy_run_id, drill_ledger, stat_date,
                 f"drill concurrent publisher simulation {name}"))
        info["dummy_publish_id"] = dummy_publish_id
        info["dummy_run_id"] = dummy_run_id
        info["mutation"] = "inserted RUNNING gov_publish_journal row simulating concurrent publisher"
    elif kind == "p1_sla_warn":
        info["mutation"] = "no data mutation; gate called with --sla-minutes 0.000001 to exercise P1 WARN branch"
    elif kind == "com_row_mismatch":
        manifest_path = sandbox_wh / "landing" / "home_credit" / batch / "manifest.json"
        doc = json.loads(manifest_path.read_text(encoding="utf-8"))
        old = int(doc["tables"]["application"]["rows"])
        doc["tables"]["application"]["rows"] = old + 1
        manifest_path.unlink()  # break hardlink before writing
        manifest_path.write_text(json.dumps(doc, ensure_ascii=False, indent=2), encoding="utf-8")
        info["mutation"] = f"sandbox landing manifest application rows {old} -> {old + 1}"
    elif kind == "clean":
        info["mutation"] = "no data mutation (clean sandbox copy)"
    else:
        raise ValueError(f"unknown drill kind: {kind}")
    return info


DRILLS = [
    {"name": "COM-ROW-MISMATCH", "kind": "com_row_mismatch", "expected_rule_id": "GOV-COM-001",
     "expected_exit_code": 2, "desc": "landing source manifest expected rows mismatch ODS physical rows"},
    {"name": "DUP-PK", "kind": "dup_pk", "expected_rule_id": "GOV-UNQ-001", "expected_exit_code": 2,
     "desc": "DWD application duplicate primary key row"},
    {"name": "ORPHAN", "kind": "orphan", "expected_rule_id": "GOV-CON-001", "expected_exit_code": 2,
     "desc": "DWD bureau orphan SK_ID_CURR not in application"},
    {"name": "AMT-TAMPER", "kind": "amt_tamper", "expected_rule_id": "GOV-CON-003", "expected_exit_code": 2,
     "desc": "staging recon target_amt tampered (reconciliation imbalance)"},
    {"name": "SENTINEL-LEAK", "kind": "sentinel_leak", "expected_rule_id": "GOV-ACC-003", "expected_exit_code": 2,
     "desc": "sentinel 365243 leaked into DWD clean_days_employed"},
    {"name": "DPD-SIGN", "kind": "dpd_sign", "expected_rule_id": "GOV-ACC-004", "expected_exit_code": 2,
     "desc": "DWD installment dpd_days sign flipped (DPD abnormal)"},
    {"name": "SMALL-BUCKET", "kind": "small_bucket", "expected_rule_id": "GOV-SEC-002", "expected_exit_code": 2,
     "desc": "segment apply_cnt=49 below minimum 50"},
    {"name": "PII-LEAK", "kind": "pii_leak", "expected_rule_id": "GOV-SEC-001", "expected_exit_code": 2,
     "desc": "phone-like plaintext leaked into staging segment_value"},
    {"name": "LABEL-FORGERY", "kind": "label_forgery", "expected_rule_id": "GOV-SEC-003", "expected_exit_code": 2,
     "desc": "data_origin/evidence_label forged inconsistent with manifest"},
    {"name": "STALE-WATERMARK", "kind": "stale_watermark", "expected_rule_id": "GOV-TIM-002", "expected_exit_code": 2,
     "extra_args": ["--expected-cutoff-ts", "2026-12-29T00:00:00+00:00"],
     "desc": "stale source watermark vs declared expected cutoff"},
    {"name": "FUTURE-ASOF", "kind": "future_asof", "expected_rule_id": "GOV-TIM-004", "expected_exit_code": 2,
     "desc": "as_of_ts in the future (>5min drift)"},
    {"name": "CONCURRENT-WRITER", "kind": "concurrent_writer", "expected_rule_id": "GOV-TIM-003",
     "expected_exit_code": 2, "desc": "concurrent RUNNING publisher simulated"},
    {"name": "P1-SLA-WARN", "kind": "p1_sla_warn", "expected_rule_id": "GOV-TIM-001", "expected_exit_code": 0,
     "extra_args": ["--sla-minutes", "0.000001"],
     "desc": "P1 batch SLA warning only: exit 0, WARN, DEGRADED, never blocks"},
    {"name": "INFRA-DB-PORT", "kind": "clean", "expected_rule_id": None, "expected_exit_code": 1,
     "extra_args": ["--gate-db-port", "1"], "expect_infra_failed": True,
     "desc": "gate DB endpoint unreachable (simulated source port down): exit 1 FAILED, no publish"},
]


def run_one(drill: dict, conn, batch: str, stat_date: str) -> dict:
    name = drill["name"]
    schema = stg_schema_name(name)
    drill_id = drill_id_for(name)
    run_tag = "DR_" + name.replace("-", "_")
    sandbox_parent = DRILL_BASE / name.replace("-", "_").lower()
    sandbox_wh = sandbox_parent / "warehouse"
    pipeline_out = LOGS / f"t5_pipeline_{run_tag}.json"
    gate_out = LOGS / f"t5_gate_{run_tag}.json"
    publish_out = LOGS / f"t5_publish_{run_tag}.json"
    for p in (pipeline_out, gate_out, publish_out):
        try:
            p.unlink()
        except FileNotFoundError:
            pass
    before = mart_snapshot(conn, stat_date)
    t0 = time.time()
    prep_info = {}
    try:
        linked = build_sandbox_warehouse(sandbox_wh, batch, stat_date)
        create_drill_schema(conn, schema)
        prep_info = prepare_drill(drill, conn, sandbox_wh, schema, batch, stat_date)
        prep_info["hardlinked_files"] = linked
        cmd = ["bash", "/scripts/run_pipeline.sh", "--batch-id", batch, "--stat-date", stat_date,
               "--staging-schema", schema, "--warehouse-root", str(sandbox_wh),
               "--drill", "--drill-id", drill_id, "--run-tag", run_tag,
               "--out", str(pipeline_out)]
        cmd += drill.get("extra_args", [])
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=900)
        exit_code = proc.returncode
        gate = json.loads(gate_out.read_text(encoding="utf-8")) if gate_out.is_file() else None
        pipeline = json.loads(pipeline_out.read_text(encoding="utf-8")) if pipeline_out.is_file() else None
        # Ledger rows for this drill
        with conn.cursor() as cur:
            cur.execute(
                "SELECT run_id::text, job_name, status, exit_code, quality_status, failed_rule_ids, error_summary "
                "FROM public.gov_etl_runs WHERE batch_id=%s ORDER BY started_at", (drill_id,))
            cols = [d.name for d in cur.description]
            ledger_rows = [dict(zip(cols, row)) for row in cur.fetchall()]
        gate_run_id = (pipeline or {}).get("gate", {}).get("run_id") if pipeline else None
        quality_rows = 0
        if gate_run_id:
            with conn.cursor() as cur:
                cur.execute("SELECT count(*) FROM public.gov_quality_results WHERE run_id=%s", (gate_run_id,))
                quality_rows = int(cur.fetchone()[0])
        with conn.cursor() as cur:
            if prep_info.get("dummy_publish_id"):
                # The simulated concurrent publisher row is the injected fault itself, not a drill publish.
                cur.execute("SELECT count(*) FROM public.gov_publish_journal WHERE batch_id=%s AND publish_id::text <> %s",
                            (drill_id, prep_info["dummy_publish_id"]))
            else:
                cur.execute("SELECT count(*) FROM public.gov_publish_journal WHERE batch_id=%s", (drill_id,))
            publish_journal_rows = int(cur.fetchone()[0])
            cur.execute("SELECT count(*) FROM public.gov_etl_runs WHERE batch_id=%s AND job_name='publish_pg'",
                        (drill_id,))
            publish_ledger_rows = int(cur.fetchone()[0])
        after = mart_snapshot(conn, stat_date)
        mart_unchanged = before == after
        failed_ids = (gate or {}).get("failed_rule_ids") or (pipeline or {}).get("failed_rule_ids") or []
        expected_rule = drill.get("expected_rule_id")
        matched = (expected_rule in failed_ids) if expected_rule else True
        expected_observed = None
        if gate and expected_rule:
            for r in gate.get("rules", []):
                if r["rule_id"] == expected_rule:
                    expected_observed = {"passed": r["passed"], "observed_value": r["observed_value"],
                                         "threshold": r["threshold"], "sample_evidence_hash": r["sample_evidence_hash"]}
                    break
        pipeline_row = [r for r in ledger_rows if r["job_name"] == "run_pipeline_drill"]
        quality_row = [r for r in ledger_rows if r["job_name"] == "quality_gate_drill"]
        if drill.get("expect_infra_failed"):
            ok = (exit_code == 1 and pipeline_row and pipeline_row[-1]["status"] == "FAILED"
                  and pipeline_row[-1]["exit_code"] == 1 and publish_journal_rows == 0
                  and publish_ledger_rows == 0 and mart_unchanged)
        elif expected_rule == "GOV-TIM-001":
            ok = (exit_code == 0 and gate and gate.get("quality_status") == "WARN"
                  and gate.get("failed_p0_rule_ids") == [] and "GOV-TIM-001" in gate.get("failed_p1_rule_ids", [])
                  and pipeline_row and pipeline_row[-1]["status"] == "DEGRADED"
                  and pipeline_row[-1]["exit_code"] == 0 and publish_journal_rows == 0 and mart_unchanged)
        else:
            ok = (exit_code == 2 and matched and gate and gate.get("quality_status") == "BLOCKED"
                  and quality_rows == 24
                  and quality_row and quality_row[-1]["status"] == "QUALITY_BLOCKED"
                  and quality_row[-1]["exit_code"] == 2
                  and pipeline_row and pipeline_row[-1]["status"] == "QUALITY_BLOCKED"
                  and pipeline_row[-1]["exit_code"] == 2
                  and publish_journal_rows == 0 and publish_ledger_rows == 0 and mart_unchanged)
        result = {
            "name": name, "desc": drill["desc"], "kind": drill["kind"],
            "expected_rule_id": expected_rule, "expected_exit_code": drill["expected_exit_code"],
            "actual_exit_code": exit_code, "ok": bool(ok), "matched_expected_rule": bool(matched),
            "drill_ledger_batch_id": drill_id, "staging_schema": schema,
            "sandbox_warehouse_root": str(sandbox_wh), "run_tag": run_tag,
            "quality_status": (gate or {}).get("quality_status"),
            "failed_rule_ids": failed_ids,
            "failed_p0_rule_ids": (gate or {}).get("failed_p0_rule_ids"),
            "failed_p1_rule_ids": (gate or {}).get("failed_p1_rule_ids"),
            "expected_rule_observed": expected_observed,
            "pipeline_status": (pipeline or {}).get("status"),
            "ledger_rows": ledger_rows, "quality_results_rows": quality_rows,
            "publish_journal_rows_for_drill": publish_journal_rows,
            "publish_ledger_rows_for_drill": publish_ledger_rows,
            "mart_before": before, "mart_after": after, "mart_unchanged": mart_unchanged,
            "prepare": prep_info,
            "stderr_tail": (proc.stderr or "").strip().splitlines()[-5:],
            "duration_sec": round(time.time() - t0, 3),
        }
        return result
    finally:
        # Cleanup sandbox schema + dummy journal row; keep sandbox files (hardlinks) out of the way.
        try:
            if drill["kind"] == "concurrent_writer":
                with conn.cursor() as cur:
                    cur.execute(
                        "UPDATE public.gov_publish_journal SET status='FAILED', finished_at=now(), "
                        "message=COALESCE(message,'') || ' [drill cleanup]' "
                        "WHERE batch_id=%s AND status='RUNNING'", (drill_id,))
            with conn.cursor() as cur:
                cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        except Exception:
            pass
        try:
            if sandbox_parent.exists():
                shutil.rmtree(sandbox_parent)
        except Exception:
            pass


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--batch-id", default="T2-20261228-SEED42")
    ap.add_argument("--stat-date", default="2026-12-28")
    ap.add_argument("--out", default="/logs/t5_drills.json")
    ap.add_argument("--only", default=None, help="comma separated drill names subset")
    args = ap.parse_args()
    selected = DRILLS
    if args.only:
        wanted = set(args.only.split(","))
        selected = [d for d in DRILLS if d["name"] in wanted]
    results = []
    t0 = time.time()
    conn = pg_connect()
    for drill in selected:
        print(f"[DRILL] start {drill['name']} ({drill['kind']})", flush=True)
        res = run_one(drill, conn, args.batch_id, args.stat_date)
        results.append(res)
        print(f"[DRILL] done {drill['name']} exit={res['actual_exit_code']} "
              f"failed={res['failed_rule_ids']} ok={res['ok']} dur={res['duration_sec']}s "
              f"mart_unchanged={res['mart_unchanged']}", flush=True)
    conn.close()
    payload = {
        "result_version": "t5-drills-v1",
        "batch_id": args.batch_id, "stat_date": args.stat_date,
        "drill_count": len(results),
        "all_ok": all(r["ok"] for r in results),
        "data_origin": ORIGIN, "evidence_label": LABEL,
        "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(),
        "duration_sec": round(time.time() - t0, 3),
        "drills": results,
    }
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.out).write_text(json.dumps(payload, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    print(json.dumps({"all_ok": payload["all_ok"], "drill_count": len(results),
                      "ok_count": sum(1 for r in results if r["ok"]), "out": args.out}, ensure_ascii=False))
    return 0 if payload["all_ok"] else 1


if __name__ == "__main__":
    sys.exit(main())