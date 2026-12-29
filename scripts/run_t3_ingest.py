#!/usr/bin/env python3
"""FinRisk-BigData-Platform | T3 SeaTunnel Zeta ODS ingest orchestrator (runs inside fin-etl).

Pipeline (one labelled batch, e.g. batch_id=T2-20261228-SEED42):
  1. Render the 5 committed SeaTunnel Zeta job templates from /seatunnel-jobs/jobs/
     with batch filter, private staging path, and credentials from container env only.
  2. Run Apache SeaTunnel 3.1.0 in Zeta local mode (seatunnel.sh -e local) for:
       MSSQL fin_core.core.application / bureau / previous_application / installments_payments
       Mongo fin_channel.channel_events
     Each job writes Parquet to its own staging directory. Calcite transforms mask
     identifier fields inside the SeaTunnel link with SHA-256 (salt version finrisk-hash-v1).
  3. Validate every staging table: row count, Parquet schema (contract columns), masked
     field format, metadata labels, exact Decimal(38,2) amount sums, order-independent
     row-level logical hash, per-file SHA-256.
  4. Atomically publish staging -> warehouse_hdfs/ods/<table>/batch_id=<batch_id>/ by
     rename (old target is moved aside and removed only after the new partition is in
     place), write _SUCCESS and manifest.json inside the partition.
  5. Reconcile published ODS vs source DB (MSSQL/Mongo) vs T2 evidence (rows + fixed
     point amount sums), verify hashed join-key consistency (zero orphans) and no
     plaintext identifiers remain in ODS Parquet.
  6. Write PG public.gov_etl_runs (job_name='seatunnel_ingest') status SUCCEEDED/FAILED
     preserving data_origin / evidence_label; only approved ODS/gov tables are touched.

Secrets are read from environment variables only, never printed or written to result JSON.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
import urllib.parse
import uuid
from decimal import Decimal, getcontext
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
from home_credit_common import (  # noqa: E402
    TABLE_ORDER,
    canonical_json,
    load_schema,
    sha256_file,
)

getcontext().prec = 38
D = Decimal
ZERO = D("0.00")
CENT = D("0.01")
HASH_SALT = "finrisk-hash-v1:"
HEX64 = re.compile(r"^[0-9a-f]{64}$")

JOB_ORDER = list(TABLE_ORDER) + ["channel_events"]
MASKED_FIELDS = {
    "application": ["SK_ID_CURR"],
    "bureau": ["SK_ID_CURR", "SK_ID_BUREAU"],
    "previous_application": ["SK_ID_PREV", "SK_ID_CURR"],
    "installments_payments": ["SK_ID_PREV", "SK_ID_CURR"],
    "channel_events": ["event_id", "SK_ID_CURR"],
}
CHANNEL_FIELDS = [
    "event_id", "SK_ID_CURR", "batch_id", "channel", "event_type", "status",
    "event_day_offset", "event_ts", "device_type", "prelim_score", "data_origin",
    "evidence_label",
]
METADATA_COLUMNS = ["batch_id", "data_origin", "evidence_label"]
META_ORIGIN = "SYNTHETIC_HOME_CREDIT_SEED42"
META_LABEL = "模拟"


def now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def q2(v: Any) -> Decimal:
    if v is None or v == "":
        return ZERO
    return D(str(v)).quantize(CENT)


def log(stage: str, msg: str, **fields: Any) -> None:
    rec = {"ts": now_iso(), "stage": stage, "msg": msg}
    rec.update(fields)
    print(json.dumps(rec, ensure_ascii=False), flush=True)


def parse_pg(env: dict) -> dict:
    return {
        "host": env.get("FIN_DB_HOST", "fin-pg"),
        "port": int(env.get("FIN_DB_PORT", "5432")),
        "dbname": env.get("POSTGRES_DB", "fin_gov"),
        "user": env.get("POSTGRES_USER", "fin_admin"),
        "password": env["POSTGRES_PASSWORD"],
    }


def parse_mssql(env: dict) -> dict:
    return {
        "server": env.get("MSSQL_HOST", "fin-mssql"),
        "port": int(env.get("MSSQL_PORT", "1433")),
        "user": env.get("MSSQL_USER", "sa"),
        "password": env["MSSQL_SA_PASSWORD"],
    }


def parse_mongo(env: dict) -> dict:
    return {
        "host": env.get("MONGO_HOST", "fin-mongo"),
        "port": int(env.get("MONGO_PORT", "27017")),
        "username": env.get("MONGO_INITDB_ROOT_USERNAME", "root"),
        "password": env["MONGO_INITDB_ROOT_PASSWORD"],
    }


def mongo_uri(env: dict) -> str:
    cfg = parse_mongo(env)
    user = urllib.parse.quote_plus(cfg["username"])
    pw = urllib.parse.quote_plus(cfg["password"])
    return f"mongodb://{user}:{pw}@{cfg['host']}:{cfg['port']}/?authSource=admin"


def sanitize_text(text: str, env: dict) -> str:
    out = text or ""
    secrets = [
        env.get("MSSQL_SA_PASSWORD", ""),
        env.get("MONGO_INITDB_ROOT_PASSWORD", ""),
        env.get("POSTGRES_PASSWORD", ""),
    ]
    for s in secrets:
        if s:
            out = out.replace(s, "***")
            q = urllib.parse.quote_plus(s)
            if q and q != s:
                out = out.replace(q, "***")
    out = re.sub(r"(mongodb://[^:/@\s]+:)[^@\s]+@", r"\1***@", out)
    out = re.sub(r"(?i)(password\s*=\s*\"?)[^\s\"]+", r"\1***", out)
    return out


def resolve_jobs_dir() -> Path:
    cand = Path("/seatunnel-jobs/jobs")
    if cand.is_dir():
        return cand
    return Path(__file__).resolve().parents[1] / "seatunnel" / "jobs"


def resolve_logs_dir() -> Path:
    if Path("/logs").is_dir():
        return Path("/logs")
    return Path(__file__).resolve().parents[1] / "logs"


def resolve_ods_root() -> Path:
    if os.environ.get("T3_ODS_ROOT"):
        return Path(os.environ["T3_ODS_ROOT"])
    if Path("/warehouse_hdfs").is_dir():
        return Path("/warehouse_hdfs/ods")
    return Path(__file__).resolve().parents[1] / "warehouse_hdfs" / "ods"


def table_columns(schema: dict, table: str) -> list[dict]:
    if table == "channel_events":
        return [{"name": f} for f in CHANNEL_FIELDS]
    return schema["tables"][table]["columns"]


def amount_fields(schema: dict, table: str) -> list[str]:
    if table == "channel_events":
        return []
    return list(schema["tables"][table].get("amount_fields", []))


def expected_physical_columns(schema: dict, table: str) -> list[str]:
    if table == "channel_events":
        return [f.lower() for f in CHANNEL_FIELDS]
    return [c["name"].lower() for c in schema["tables"][table]["columns"]] + METADATA_COLUMNS


def masked_physical_columns(table: str) -> list[str]:
    return [c.lower() for c in MASKED_FIELDS[table]]


def hocon_escape(s: str) -> str:
    return s.replace("\\", "\\\\").replace('"', '\\"')


def render_config(template: str, batch_id: str, staging_table: Path, tmp_path: Path, env: dict) -> str:
    text = template.replace("__BATCH_ID__", batch_id)
    text = text.replace("__STAGING_PATH__", str(staging_table))
    text = text.replace("__TMP_PATH__", str(tmp_path))
    if "__MSSQL_SA_PASSWORD__" in text:
        if not env.get("MSSQL_SA_PASSWORD"):
            raise RuntimeError("MSSQL_SA_PASSWORD missing from environment")
        text = text.replace("__MSSQL_SA_PASSWORD__", hocon_escape(env["MSSQL_SA_PASSWORD"]))
    if "__MONGO_URI__" in text:
        if not env.get("MONGO_INITDB_ROOT_PASSWORD"):
            raise RuntimeError("MONGO_INITDB_ROOT_PASSWORD missing from environment")
        text = text.replace("__MONGO_URI__", hocon_escape(mongo_uri(env)))
    if "__" in text:
        # any unresolved placeholder must fail fast (except values that may legitimately contain __ rarely)
        leftovers = sorted(set(re.findall(r"__[A-Z0-9_]+__", text)))
        if leftovers:
            raise RuntimeError(f"unresolved config placeholders: {leftovers}")
    return text


def config_hash(templates: dict[str, str], batch_id: str, schema_hash: str) -> str:
    payload = {
        "version": "t3_seatunnel_ingest_v1",
        "batch_id": batch_id,
        "schema_hash": schema_hash,
        "templates": templates,
    }
    return hashlib.sha256(canonical_json(payload).encode("utf-8")).hexdigest()


def parse_job_log(stdout: str, stderr: str, returncode: int, elapsed: float, env: dict) -> dict:
    combined = (stdout or "") + ("\n" + stderr if stderr else "")
    ids = re.findall(r"job id:\s*(\d+)", combined)
    job_id = ids[0] if ids else None
    states = re.findall(r"JobStateEvent\(jobId=(\d+),\s*jobName=[^,]+,\s*jobStatus=([A-Z_]+)", combined)
    end_states = re.findall(r"Job \((\d+)\) end with state ([A-Z_]+)", combined)

    def grab(pattern: str) -> int | None:
        m = re.findall(pattern, combined)
        return int(m[-1]) if m else None

    stats = {
        "total_read_count": grab(r"Total Read Count\s*:\s*(\d+)"),
        "total_write_count": grab(r"Total Write Count\s*:\s*(\d+)"),
        "total_failed_count": grab(r"Total Failed Count\s*:\s*(\d+)"),
    }
    stat_lines: list[str] = []
    lines = combined.splitlines()
    for i, ln in enumerate(lines):
        if "Job Statistic Information" in ln:
            stat_lines = [sanitize_text(x.rstrip(), env) for x in lines[i:i + 8]]
            break
    final_state = None
    if states:
        final_state = states[-1][1]
    elif end_states:
        final_state = end_states[-1][1]
    elif returncode == 0:
        final_state = "UNKNOWN_BUT_EXIT0"
    return {
        "job_id": job_id,
        "final_state": final_state,
        "exit_code": returncode,
        "elapsed_sec": round(elapsed, 2),
        "stdout_lines": len(lines),
        "stderr_lines": len((stderr or "").splitlines()),
        "statistics": stats,
        "statistics_log_excerpt": stat_lines,
        "error_tail": sanitize_text("\n".join(lines[-25:]), env) if returncode != 0 else "",
    }


def normalize_cell(v: Any) -> Any:
    if v is None or isinstance(v, (str, int, bool)):
        return v
    if isinstance(v, Decimal):
        return str(v)
    if isinstance(v, float):
        return repr(v)
    if isinstance(v, (bytes, bytearray)):
        return bytes(v).hex()
    return str(v)


def json_safe(obj: Any) -> Any:
    if isinstance(obj, Decimal):
        return str(obj)
    if isinstance(obj, (dt.datetime, dt.date)):
        return obj.isoformat()
    if isinstance(obj, dict):
        return {str(k): json_safe(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [json_safe(v) for v in obj]
    return obj


def rows_and_amounts(parquet_files: list[Path], amount_cols: list[str], metadata_check: dict | None = None):
    """Read parquet files once: count rows, exact Decimal sums, metadata mismatch, CSV rows."""
    import pyarrow.parquet as pq

    sums = {f: ZERO for f in amount_cols}
    rows = 0
    label_mismatch = 0
    batch_mismatch = 0
    null_meta = 0
    for path in parquet_files:
        pf = pq.ParquetFile(path)
        names = pf.schema_arrow.names
        idx = {n: i for i, n in enumerate(names)}
        for batch in pf.iter_batches(batch_size=8192):
            rows += batch.num_rows
            cols = [batch.column(i).to_pylist() for i in range(batch.num_columns)]
            for f in amount_cols:
                i = idx[f]
                for v in cols[i]:
                    if v is not None:
                        sums[f] += D(str(v))
            if metadata_check:
                b_i, o_i, l_i = idx["batch_id"], idx["data_origin"], idx["evidence_label"]
                want_b, want_o, want_l = metadata_check["batch_id"], metadata_check["data_origin"], metadata_check["evidence_label"]
                for bv, ov, lv in zip(cols[b_i], cols[o_i], cols[l_i]):
                    if bv is None or ov is None or lv is None:
                        null_meta += 1
                        batch_mismatch += 1
                        label_mismatch += 1
                    else:
                        if bv != want_b:
                            batch_mismatch += 1
                        if ov != want_o or lv != want_l:
                            label_mismatch += 1
    return {
        "rows": rows,
        "amount_sums": {f: f"{q2(sums[f]):.2f}" for f in amount_cols},
        "metadata_null_rows": null_meta,
        "batch_mismatch_rows": batch_mismatch,
        "label_mismatch_rows": label_mismatch,
    }


def analyze_staging(staging_table: Path, table: str, schema: dict, batch_id: str, origin: str,
                    label: str) -> dict:
    """Full single-pass validation of a staged ODS table + row-level logical hash."""
    import pyarrow.parquet as pq

    files = sorted(p for p in staging_table.rglob("*.parquet") if p.is_file())
    if not files:
        raise RuntimeError(f"{table}: no parquet files in staging {staging_table}")
    expected_cols = expected_physical_columns(schema, table)
    expected_set = set(expected_cols)
    actual_names = None
    total_rows = 0
    sums = {f: ZERO for f in amount_fields(schema, table)}
    amount_types: dict[str, str] = {}
    row_digests: list[bytes] = []
    null_meta = 0
    batch_mismatch = 0
    label_mismatch = 0
    mask_bad = 0
    null_masked = 0
    masked_lower = masked_physical_columns(table)
    amount_lower = {f.lower(): f for f in amount_fields(schema, table)}
    file_entries: list[dict] = []
    mask_value_samples: dict[str, str] = {}

    for path in files:
        pf = pq.ParquetFile(path)
        names = pf.schema_arrow.names
        if actual_names is None:
            actual_names = names
        elif names != actual_names:
            raise RuntimeError(f"{table}: parquet files have inconsistent schemas")
        missing = sorted(expected_set - set(names))
        if missing:
            raise RuntimeError(f"{table}: missing expected columns in parquet: {missing}")
        extra = sorted(set(names) - expected_set)
        if extra:
            raise RuntimeError(f"{table}: unexpected columns in parquet: {extra}")
        idx = {n: i for i, n in enumerate(names)}
        for f, orig in amount_lower.items():
            at = pf.schema_arrow.field(f).type
            amount_types[orig] = str(at)
            if not (str(at).startswith("decimal") and getattr(at, "scale", None) == 2):
                raise RuntimeError(f"{table}.{orig}: expected decimal scale 2, got {at}")
        frows = 0
        for batch in pf.iter_batches(batch_size=4096):
            bn = batch.num_rows
            frows += bn
            cols = [batch.column(i).to_pylist() for i in range(batch.num_columns)]
            for f, orig in amount_lower.items():
                for v in cols[idx[f]]:
                    if v is not None:
                        sums[orig] += D(str(v))
            b_i, o_i, l_i = idx["batch_id"], idx["data_origin"], idx["evidence_label"]
            for bv, ov, lv in zip(cols[b_i], cols[o_i], cols[l_i]):
                if bv is None or ov is None or lv is None:
                    null_meta += 1
                    batch_mismatch += 1
                    label_mismatch += 1
                else:
                    if bv != batch_id:
                        batch_mismatch += 1
                    if ov != origin or lv != label:
                        label_mismatch += 1
            for mc in masked_lower:
                m_i = idx[mc]
                for v in cols[m_i]:
                    if v is None:
                        null_masked += 1
                        mask_bad += 1
                    elif not isinstance(v, str) or not HEX64.match(v):
                        mask_bad += 1
                    elif mc not in mask_value_samples:
                        mask_value_samples[mc] = v
            # canonical row hashing (order-independent)
            col_lists = cols
            for i_row in range(bn):
                norm_row = [normalize_cell(col_lists[j][i_row]) for j in range(len(names))]
                line = json.dumps(norm_row, ensure_ascii=False, separators=(",", ":"), default=str)
                row_digests.append(hashlib.sha256(line.encode("utf-8")).digest())
        total_rows += frows
        file_entries.append({
            "file": str(path.relative_to(staging_table)),
            "bytes": path.stat().st_size,
            "rows": frows,
            "sha256": sha256_file(path),
        })

    row_digests.sort()
    h = hashlib.sha256()
    for d in row_digests:
        h.update(d)
    logical_hash = h.hexdigest()
    del row_digests
    file_sha_sorted = sorted(e["sha256"] for e in file_entries)
    parquet_set_sha = hashlib.sha256("\n".join(file_sha_sorted).encode("utf-8")).hexdigest()
    return {
        "files": file_entries,
        "file_count": len(file_entries),
        "rows": total_rows,
        "physical_columns": actual_names,
        "missing_contract_columns": [],
        "masked_fields": MASKED_FIELDS[table],
        "masked_fields_physical": masked_lower,
        "mask_format_bad_rows": mask_bad,
        "mask_null_rows": null_masked,
        "mask_value_sample": mask_value_samples,
        "metadata_null_rows": null_meta,
        "batch_mismatch_rows": batch_mismatch,
        "label_mismatch_rows": label_mismatch,
        "amount_types": amount_types,
        "amount_sums": {f: f"{q2(sums[f]):.2f}" for f in sums},
        "logical_content_sha256": logical_hash,
        "parquet_file_sha256_sorted": file_sha_sorted,
        "parquet_set_sha256": parquet_set_sha,
    }


def atomic_publish(staging_table: Path, target: Path, trash_root: Path, run_tag: str) -> dict:
    target.parent.mkdir(parents=True, exist_ok=True)
    trash = trash_root / f"{target.parent.name}__{target.name.replace('=', '-')}__{run_tag}__{uuid.uuid4().hex[:8]}"
    replaced_old = target.exists()
    moved_old = False
    if replaced_old:
        trash.parent.mkdir(parents=True, exist_ok=True)
        os.rename(target, trash)
        moved_old = True
    try:
        os.rename(staging_table, target)
    except Exception:
        if moved_old and trash.exists() and not target.exists():
            os.rename(trash, target)
        raise
    if moved_old and trash.exists():
        shutil.rmtree(trash, ignore_errors=True)
    return {
        "mechanism": "staging_rename_atomic_replace",
        "staging_path": str(staging_table),
        "target_path": str(target),
        "replaced_existing_partition": replaced_old,
        "staging_visible_to_consumers": False,
        "published_at": now_iso(),
    }


def pg_start(pg_cfg: dict, batch_id: str, origin: str, label: str, rows_read: int,
             config_h: str, watermark: str) -> str:
    import psycopg

    with psycopg.connect(**pg_cfg) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO public.gov_etl_runs "
                "(batch_id, job_name, data_origin, evidence_label, status, rows_read, source_watermark, "
                " config_hash, image_digest, started_at, last_heartbeat_at) "
                "VALUES (%s, 'seatunnel_ingest', %s, %s, 'RUNNING', %s, %s, %s, %s, now(), now()) "
                "RETURNING run_id",
                (batch_id, origin, label, rows_read, watermark, config_h, "finrisk/fin-etl:1.0.0"),
            )
            run_id = str(cur.fetchone()[0])
        conn.commit()
    return run_id


def pg_finish(pg_cfg: dict, run_id: str, status: str, exit_code: int,
              rows_written: int | None = None, error_summary: str | None = None) -> None:
    import psycopg

    with psycopg.connect(**pg_cfg) as conn:
        with conn.cursor() as cur:
            if status in ("SUCCEEDED", "DEGRADED"):
                qstatus = "PASS" if status == "SUCCEEDED" else "WARN"
                cur.execute(
                    "UPDATE public.gov_etl_runs SET status=%s, exit_code=%s, rows_written=%s, "
                    "quality_status=%s, finished_at=now(), last_heartbeat_at=now(), "
                    "target_watermark=now(), error_summary=%s WHERE run_id=%s",
                    (status, exit_code, rows_written, qstatus, error_summary, run_id),
                )
            else:
                cur.execute(
                    "UPDATE public.gov_etl_runs SET status=%s, exit_code=%s, finished_at=now(), "
                    "last_heartbeat_at=now(), quality_status='BLOCKED', error_summary=%s WHERE run_id=%s",
                    (status, exit_code, (error_summary or "")[:800], run_id),
                )
        conn.commit()


def pg_fetch_row(pg_cfg: dict, run_id: str) -> dict:
    import psycopg

    with psycopg.connect(**pg_cfg) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT run_id::text, batch_id, job_name, data_origin, evidence_label, status, exit_code, "
                "rows_read, rows_written, source_watermark, quality_status, failed_rule_ids::text, "
                "image_digest, config_hash, started_at, finished_at, last_heartbeat_at, target_watermark, "
                "error_summary FROM public.gov_etl_runs WHERE run_id=%s",
                (run_id,),
            )
            row = cur.fetchone()
            cols = [d.name for d in cur.description]
    if not row:
        return {}
    out = {}
    for k, v in zip(cols, row):
        if isinstance(v, (dt.datetime,)):
            out[k] = v.isoformat()
        else:
            out[k] = v
    return out


def source_facts(env: dict, schema: dict, batch_id: str, origin: str, label: str,
                 core_only: bool = False) -> dict:
    """Direct source DB facts: row counts, exact Decimal sums, distinct masked keys, sample IDs."""
    import pymssql
    from pymongo import MongoClient

    out: dict[str, Any] = {}
    mcfg = parse_mssql(env)
    conn = pymssql.connect(server=mcfg["server"], port=mcfg["port"], user=mcfg["user"],
                           password=mcfg["password"], database="fin_core", autocommit=True,
                           login_timeout=15, timeout=600, charset="UTF-8")
    try:
        cur = conn.cursor(as_dict=True)
        for table in TABLE_ORDER:
            cols = [c["name"] for c in schema["tables"][table]["columns"]]
            amounts = amount_fields(schema, table)
            masked = MASKED_FIELDS[table]
            where = "WHERE batch_id=%s AND data_origin=%s AND evidence_label=%s"
            params = (batch_id, origin, label)
            cur.execute(f"SELECT COUNT(*) AS cnt FROM core.[{table}] {where}", params)
            cnt = int(cur.fetchone()["cnt"])
            sum_sql = ", ".join(
                f"COALESCE(SUM(CAST([{f}] AS DECIMAL(38,2))), 0) AS [{f}]" for f in amounts
            ) or "0 AS noop"
            cur.execute(f"SELECT {sum_sql} FROM core.[{table}] {where}", params)
            r = cur.fetchone()
            sums = {f: f"{q2(r[f]):.2f}" for f in amounts}
            distinct = {}
            for k in masked:
                cur.execute(f"SELECT COUNT(DISTINCT [{k}]) AS c FROM core.[{table}] {where}", params)
                distinct[k] = int(cur.fetchone()["c"])
            pk = schema["tables"][table]["primary_key"]
            sample_cols = []
            for k in list(pk) + list(masked):
                if k not in sample_cols:
                    sample_cols.append(k)
            order_sql = ", ".join(f"[{k}]" for k in pk)
            sample_sql = ", ".join(f"[{k}]" for k in sample_cols)
            cur.execute(
                f"SELECT TOP 3 {sample_sql} FROM core.[{table}] {where} ORDER BY {order_sql}", params
            )
            samples = [{k: json_safe(r0[k]) for k in sample_cols} for r0 in cur.fetchall()]
            out[table] = {
                "source": "fin-mssql:fin_core.core." + table,
                "rows": cnt,
                "amount_sums": sums,
                "distinct_counts": distinct,
                "sample_original_keys": samples,
            }
        cur.close()
    finally:
        conn.close()

    if core_only:
        return out

    mongo_cfg = parse_mongo(env)
    client = MongoClient(mongo_cfg["host"], mongo_cfg["port"], username=mongo_cfg["username"],
                         password=mongo_cfg["password"], authSource="admin",
                         serverSelectionTimeoutMS=8000)
    try:
        coll = client["fin_channel"]["channel_events"]
        q = {"batch_id": batch_id, "data_origin": origin, "evidence_label": label}
        cnt = coll.count_documents(q)
        event_distinct = len(coll.distinct("event_id", q))
        curr_distinct = len(coll.distinct("SK_ID_CURR", q))
        docs = list(coll.find(q, {"_id": 0, "event_id": 1, "SK_ID_CURR": 1}).sort("event_id", 1).limit(3))
        out["channel_events"] = {
            "source": "fin-mongo:fin_channel.channel_events",
            "rows": cnt,
            "amount_sums": {},
            "distinct_counts": {"event_id": event_distinct, "SK_ID_CURR": curr_distinct},
            "sample_original_keys": [
                {"event_id": d["event_id"], "SK_ID_CURR": int(d["SK_ID_CURR"])} for d in docs
            ],
        }
    finally:
        client.close()
    return out


def verify_target_aggregates(target: Path, table: str, schema: dict, batch_id: str,
                             origin: str, label: str) -> dict:
    """Read published target Parquet: rows, Decimal sums, metadata mismatch, file SHA check."""
    files = sorted(p for p in target.rglob("*.parquet") if p.is_file())
    if not files:
        raise RuntimeError(f"{table}: published target has no parquet files: {target}")
    orig_fields = amount_fields(schema, table)
    res = rows_and_amounts(
        files, [f.lower() for f in orig_fields],
        {"batch_id": batch_id, "data_origin": origin, "evidence_label": label},
    )
    res["amount_sums"] = {orig: res["amount_sums"].get(orig.lower(), "0.00") for orig in orig_fields}
    res["files"] = [str(p.relative_to(target)) for p in files]
    return res


def expected_hash_for_key(table: str, key: str, value: Any) -> str:
    if key == "event_id":
        payload = f"{HASH_SALT}{value}"
    else:
        payload = f"{HASH_SALT}{int(value)}"
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def verify_ods_keys_and_masks(target_root: Path, schema: dict, batch_id: str, source: dict,
                              tables: list[str] | None = None) -> dict:
    """Stream ODS masked key columns: distinct counts, join orphan checks, sample masking proof."""
    import pyarrow.parquet as pq

    app_curr_set: set[str] = set()
    prev_prev_set: set[str] = set()
    result: dict[str, Any] = {"join_orphans": {}, "distinct_counts": {}, "masking": {}}
    # load in dependency order (core-only mode omits channel_events)
    order = tables if tables is not None else ["application", "bureau", "previous_application",
                                               "installments_payments", "channel_events"]
    for table in order:
        target = target_root / table / f"batch_id={batch_id}"
        files = sorted(p for p in target.rglob("*.parquet") if p.is_file())
        masked_lower = masked_physical_columns(table)
        sets: dict[str, set[str]] = {c: set() for c in masked_lower}
        nulls = {c: 0 for c in masked_lower}
        bad = {c: 0 for c in masked_lower}
        for path in files:
            pf = pq.ParquetFile(path)
            names = pf.schema_arrow.names
            for batch in pf.iter_batches(batch_size=16384, columns=masked_lower):
                b_idx = {n: i for i, n in enumerate(batch.schema.names)}
                for mc in masked_lower:
                    vals = batch.column(b_idx[mc]).to_pylist()
                    s = sets[mc]
                    for v in vals:
                        if v is None:
                            nulls[mc] += 1
                            bad[mc] += 1
                        elif not isinstance(v, str) or not HEX64.match(v):
                            bad[mc] += 1
                        else:
                            s.add(v)
        result["distinct_counts"][table] = {mc: len(sets[mc]) for mc in masked_lower}
        # orphans against parent sets
        if table == "application":
            app_curr_set = sets["sk_id_curr"]
            result["join_orphans"][table] = {}
        elif table == "bureau":
            result["join_orphans"][table] = {
                "sk_id_curr_not_in_application": sum(1 for v in sets["sk_id_curr"] if v not in app_curr_set)
            }
        elif table == "previous_application":
            prev_prev_set = sets["sk_id_prev"]
            result["join_orphans"][table] = {
                "sk_id_curr_not_in_application": sum(1 for v in sets["sk_id_curr"] if v not in app_curr_set)
            }
        elif table == "installments_payments":
            result["join_orphans"][table] = {
                "sk_id_curr_not_in_application": sum(1 for v in sets["sk_id_curr"] if v not in app_curr_set),
                "sk_id_prev_not_in_previous_application": sum(1 for v in sets["sk_id_prev"] if v not in prev_prev_set),
            }
        elif table == "channel_events":
            result["join_orphans"][table] = {
                "sk_id_curr_not_in_application": sum(1 for v in sets["sk_id_curr"] if v not in app_curr_set)
            }
        # masking sample proof against source original keys
        samples = []
        for orig in source[table]["sample_original_keys"]:
            for key in MASKED_FIELDS[table]:
                orig_val = orig[key]
                phys = key.lower()
                exp = expected_hash_for_key(table, key, orig_val)
                present = exp in sets[phys]
                samples.append({
                    "field": key,
                    "before": str(orig_val),
                    "after_sha256": exp,
                    "salt_version": HASH_SALT.rstrip(":"),
                    "present_in_ods": present,
                    "plaintext_value_in_ods": str(orig_val) in sets[phys],
                })
        result["masking"][table] = {
            "masked_fields": MASKED_FIELDS[table],
            "masked_fields_physical": masked_lower,
            "mask_format_bad_rows": sum(bad.values()),
            "mask_null_rows": sum(nulls.values()),
            "mask_format_bad_by_field": bad,
            "mask_null_by_field": nulls,
            "samples": samples,
            "all_samples_match": all(s["present_in_ods"] for s in samples),
            "plaintext_sample_leak_count": sum(1 for s in samples if s["plaintext_value_in_ods"]),
        }
        # compare distinct hash counts vs source distinct counts
        result["distinct_match_source"] = result.get("distinct_match_source", {})
        result["distinct_match_source"][table] = {
            k: result["distinct_counts"][table].get(k.lower()) == source[table]["distinct_counts"].get(k)
            for k in MASKED_FIELDS[table]
        }
        # release sets not needed later (keep app set and prev prev set for join checks)
        if table == "application":
            pass
        elif table == "previous_application":
            pass
        else:
            del sets
    return result


def main() -> int:
    ap = argparse.ArgumentParser(description="T3 SeaTunnel Zeta ODS ingest orchestrator (runs in fin-etl)")
    ap.add_argument("--batch-id", default="T2-20261228-SEED42")
    ap.add_argument("--run-tag", default="RUN1")
    ap.add_argument("--result-out", required=True)
    ap.add_argument("--baseline", default=None,
                    help="T2 load result JSON baseline (default: /logs/t2_load_result_RUN1.json)")
    ap.add_argument("--schema", default=None)
    ap.add_argument("--core-only", action="store_true",
                    help="Mongo channel_events unavailable: skip Mongo enrich, ingest core 4 tables only, "
                         "mark ledger DEGRADED exit 0; last-good channel_events partition is untouched")
    args = ap.parse_args()

    env = dict(os.environ)
    schema = load_schema(args.schema)
    ods_root = resolve_ods_root()
    jobs_dir = resolve_jobs_dir()
    logs_dir = resolve_logs_dir()
    baseline_path = Path(args.baseline) if args.baseline else (logs_dir / "t2_load_result_RUN1.json")
    started_at = now_iso()
    t_all = time.time()
    run_id: str | None = None
    pg_cfg = parse_pg(env)

    result: dict[str, Any] = {
        "result_version": "t3_ingest_result.v1",
        "run_tag": args.run_tag,
        "batch_id": args.batch_id,
        "core_only": bool(args.core_only),
        "started_at": started_at,
        "ods_root": str(ods_root),
        "jobs_dir": str(jobs_dir),
        "data_origin": None,
        "evidence_label": None,
        "errors": [],
        "passed": False,
        "jobs": {},
    }

    staging_root = ods_root / "_staging" / f"{args.run_tag}_{uuid.uuid4().hex[:10]}"
    runtime_dir = Path(f"/tmp/t3_runtime_{args.run_tag}_{uuid.uuid4().hex[:8]}")
    work_root = Path(f"/tmp/t3_work_{args.run_tag}_{uuid.uuid4().hex[:8]}")
    try:
        # ---- labels from T2 input manifest / baseline + schema mapping enforcement ----
        landing_manifest = Path("/warehouse_hdfs/landing/home_credit") / args.batch_id / "manifest.json"
        if not landing_manifest.is_file():
            landing_manifest = Path(__file__).resolve().parents[1] / "warehouse_hdfs" / "landing" / "home_credit" / args.batch_id / "manifest.json"
        input_manifest = json.loads(landing_manifest.read_text(encoding="utf-8")) if landing_manifest.is_file() else {}
        baseline = json.loads(baseline_path.read_text(encoding="utf-8")) if baseline_path.is_file() else {}
        origin = input_manifest.get("data_origin") or baseline.get("data_origin") or META_ORIGIN
        label = input_manifest.get("evidence_label") or baseline.get("evidence_label") or META_LABEL
        expected_label = schema.get("data_origins", {}).get(origin, {}).get("evidence_label")
        if expected_label != label:
            raise RuntimeError(f"illegal data_origin/evidence_label pairing: {origin}/{label}")
        result["data_origin"] = origin
        result["evidence_label"] = label
        result["schema_hash"] = input_manifest.get("schema_hash") or baseline.get("schema_hash")
        result["input_manifest_hash"] = input_manifest.get("input_manifest_hash") or baseline.get("input_manifest_hash")
        result["seed"] = input_manifest.get("seed") if origin != META_ORIGIN else input_manifest.get("seed", baseline.get("seed", 42))
        result["real_core_only"] = bool(args.core_only and origin != META_ORIGIN)
        result["channel_events_included"] = not bool(args.core_only)
        result["input_manifest_path"] = str(landing_manifest)
        result["baseline_path"] = str(baseline_path)

        # expected rows/sums from T2 baseline (and manifest)
        expected: dict[str, dict] = {}
        for table in TABLE_ORDER:
            tb = baseline.get("input", {}).get("tables", {}).get(table, {})
            mr = baseline.get("mssql_reconciliation", {}).get(table, {})
            rows = tb.get("rows", mr.get("input_rows"))
            amounts = tb.get("amount_sums", {f: (mr.get("amounts", {}).get(f, {}).get("input_sum")) for f in amount_fields(schema, table)})
            expected[table] = {"rows": int(rows), "amount_sums": {k: f"{q2(v):.2f}" for k, v in amounts.items()}}
        mongo_in = baseline.get("input", {}).get("channel_events", {}) or {}
        mongo_recon = baseline.get("mongo_reconciliation", {}) or {}
        mongo_rows_raw = mongo_in.get("rows", mongo_recon.get("input_docs"))
        expected["channel_events"] = {
            "rows": int(mongo_rows_raw) if mongo_rows_raw is not None else 0,
            "amount_sums": {},
        }
        result["t2_expected"] = expected
        active_tables = [t for t in JOB_ORDER if not (args.core_only and t == "channel_events")]
        result["active_tables"] = active_tables
        expected_total_all = sum(v["rows"] for v in expected.values())
        expected_total = sum(expected[t]["rows"] for t in active_tables)
        result["expected_total_rows"] = expected_total
        result["expected_total_rows_all_five"] = expected_total_all
        if expected_total <= 0:
            raise RuntimeError("T2 baseline expected rows invalid")

        # ---- config templates + hash ----
        templates: dict[str, str] = {}
        for table in JOB_ORDER:
            p = jobs_dir / f"ods_{table}.conf"
            if not p.is_file():
                raise RuntimeError(f"missing SeaTunnel job template: {p}")
            templates[table] = p.read_text(encoding="utf-8")
        chash = config_hash(templates, args.batch_id, str(result["schema_hash"] or ""))
        result["config_hash"] = chash
        result["templates_sha256"] = {t: hashlib.sha256(txt.encode("utf-8")).hexdigest() for t, txt in templates.items()}

        watermark = f"batch:{args.batch_id}:manifest:{str(result['input_manifest_hash'] or '')[:16]}"
        run_id = pg_start(pg_cfg, args.batch_id, origin, label, expected_total, chash, watermark)
        result["pg_run_id"] = run_id
        log("t3_ingest_start", "T3 SeaTunnel Zeta ODS ingest started", run_tag=args.run_tag,
            batch_id=args.batch_id, data_origin=origin, evidence_label=label,
            expected_total_rows=expected_total, run_id=run_id)

        staging_root.mkdir(parents=True, exist_ok=True)
        runtime_dir.mkdir(parents=True, exist_ok=True)
        os.chmod(runtime_dir, 0o700)
        work_root.mkdir(parents=True, exist_ok=True)
        staged: dict[str, dict] = {}

        # ---- Phase 1: run SeaTunnel Zeta jobs sequentially into per-run staging ----
        for table in active_tables:
            staging_table = staging_root / table
            tmp_path = staging_root / "_seatunnel_tmp"
            if table != "channel_events":
                tmp_path.mkdir(parents=True, exist_ok=True)
            runtime_conf_text = render_config(templates[table], args.batch_id, staging_table, tmp_path, env)
            runtime_conf = runtime_dir / f"ods_{table}.conf"
            runtime_conf.write_text(runtime_conf_text, encoding="utf-8")
            os.chmod(runtime_conf, 0o600)
            work_dir = work_root / table
            work_dir.mkdir(parents=True, exist_ok=True)
            cmd = ["/opt/seatunnel/bin/seatunnel.sh", "--config", str(runtime_conf), "-e", "local"]
            t0 = time.time()
            try:
                proc = subprocess.run(cmd, cwd=str(work_dir), env=env, capture_output=True, text=True,
                                      encoding="utf-8", errors="replace", timeout=1800)
                rc, out, err = proc.returncode, proc.stdout or "", proc.stderr or ""
            except subprocess.TimeoutExpired as exc:
                rc, out, err = 124, exc.stdout or "", (exc.stderr or "") + "\nTIMEOUT 1800s"
            elapsed = time.time() - t0
            try:
                os.remove(runtime_conf)
            except FileNotFoundError:
                pass
            jinfo = parse_job_log(out, err, rc, elapsed, env)
            jinfo["table"] = table
            jinfo["config_template"] = f"seatunnel/jobs/ods_{table}.conf"
            jinfo["engine"] = "Apache SeaTunnel 3.1.0 Zeta (seatunnel.sh -e local)"
            jinfo["masks"] = MASKED_FIELDS[table]
            result["jobs"][table] = jinfo
            log("seatunnel_job", f"SeaTunnel job finished for {table}", table=table,
                job_id=jinfo.get("job_id"), exit_code=rc, final_state=jinfo.get("final_state"),
                elapsed_sec=round(elapsed, 2), run_tag=args.run_tag,
                data_origin=origin, evidence_label=label)
            if rc != 0:
                raise RuntimeError(f"{table}: seatunnel exit_code={rc}: {jinfo.get('error_tail', '')[-500:]}")
            if jinfo.get("final_state") not in ("FINISHED", "UNKNOWN_BUT_EXIT0"):
                raise RuntimeError(f"{table}: seatunnel final state {jinfo.get('final_state')} job_id={jinfo.get('job_id')}")
            if jinfo["statistics"]["total_write_count"] is None:
                raise RuntimeError(f"{table}: missing SeaTunnel write statistics")
            if jinfo["statistics"]["total_failed_count"] not in (0, None):
                raise RuntimeError(f"{table}: SeaTunnel failed count {jinfo['statistics']['total_failed_count']}")
            if (jinfo["statistics"]["total_read_count"] or 0) != expected[table]["rows"] or \
                    (jinfo["statistics"]["total_write_count"] or 0) != expected[table]["rows"]:
                raise RuntimeError(
                    f"{table}: SeaTunnel rows read/write {jinfo['statistics']['total_read_count']}/"
                    f"{jinfo['statistics']['total_write_count']} != expected {expected[table]['rows']}"
                )
            # full staging validation (schema, masking, labels, decimals, logical hash)
            st = analyze_staging(staging_table, table, schema, args.batch_id, origin, label)
            if st["rows"] != expected[table]["rows"]:
                raise RuntimeError(f"{table}: staging parquet rows {st['rows']} != expected {expected[table]['rows']}")
            if st["mask_format_bad_rows"] != 0 or st["mask_null_rows"] != 0:
                raise RuntimeError(f"{table}: masking format/null violation rows={st['mask_format_bad_rows']}/{st['mask_null_rows']}")
            if st["metadata_null_rows"] != 0 or st["batch_mismatch_rows"] != 0 or st["label_mismatch_rows"] != 0:
                raise RuntimeError(f"{table}: label/batch mismatch rows={st['batch_mismatch_rows']}/{st['label_mismatch_rows']}/{st['metadata_null_rows']}")
            for f, want_sum in expected[table]["amount_sums"].items():
                got = st["amount_sums"].get(f)
                if got != want_sum:
                    raise RuntimeError(f"{table}.{f}: staging sum {got} != T2 baseline {want_sum}")
            manifest = {
                "manifest_version": "ods_partition_manifest.v1",
                "table": table,
                "batch_id": args.batch_id,
                "data_origin": origin,
                "evidence_label": label,
                "source_system": "fin-mongo" if table == "channel_events" else "fin-mssql",
                "source_object": "fin_channel.channel_events" if table == "channel_events" else f"fin_core.core.{table}",
                "seed": result["seed"],
                "schema_hash": result["schema_hash"],
                "input_manifest_hash": result["input_manifest_hash"],
                "core_only": bool(args.core_only),
                "run_tag": args.run_tag,
                "run_id": run_id,
                "seatunnel_job_id": jinfo.get("job_id"),
                "config_hash": chash,
                "published_at": now_iso(),
                "rows": st["rows"],
                "amount_sums": st["amount_sums"],
                "amount_types": st["amount_types"],
                "contract_columns": [c["name"] for c in table_columns(schema, table) if c["name"] not in METADATA_COLUMNS],
                "contract_columns_case_normalization": "ParquetWriteStrategy lowercases parquet field names; contract columns map to lowercase physical names",
                "physical_columns": st["physical_columns"],
                "masked_fields": st["masked_fields"],
                "masked_fields_physical": st["masked_fields_physical"],
                "mask_salt_version": HASH_SALT.rstrip(":"),
                "mask_algorithm": "SHA-256 hex (Calcite MASK_HASH) over 'finrisk-hash-v1:' + canonical identifier",
                "mask_value_sample": st["mask_value_sample"],
                "parquet_files": [
                    {"file": e["file"], "bytes": e["bytes"], "rows": e["rows"], "sha256": e["sha256"]}
                    for e in st["files"]
                ],
                "parquet_file_sha256_sorted": st["parquet_file_sha256_sorted"],
                "parquet_set_sha256": st["parquet_set_sha256"],
                "logical_content_sha256": st["logical_content_sha256"],
                "metadata_null_rows": st["metadata_null_rows"],
                "label_mismatch_rows": st["label_mismatch_rows"],
            }
            (staging_table / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            (staging_table / "_SUCCESS").write_text("", encoding="utf-8")
            staged[table] = manifest
            jinfo["staging"] = {
                "path": str(staging_table),
                "rows": st["rows"],
                "file_count": st["file_count"],
                "logical_content_sha256": st["logical_content_sha256"],
                "parquet_set_sha256": st["parquet_set_sha256"],
                "mask_format_bad_rows": st["mask_format_bad_rows"],
                "amount_sums": st["amount_sums"],
            }

        # ---- Phase 2: atomically replace all target partitions (4 core in --core-only mode) ----
        publish: dict[str, dict] = {}
        for table in active_tables:
            target = ods_root / table / f"batch_id={args.batch_id}"
            pub = atomic_publish(staging_root / table, target, ods_root / "_trash", args.run_tag)
            publish[table] = pub
            result["jobs"][table]["publish"] = pub
            log("ods_publish", f"ODS partition published atomically for {table}", table=table,
                target=str(target), replaced_existing=pub["replaced_existing_partition"],
                run_tag=args.run_tag, data_origin=origin, evidence_label=label)
        result["publish"] = publish

        # ---- Phase 3: verify published ODS vs source DB vs T2 baseline ----
        source = source_facts(env, schema, args.batch_id, origin, label, core_only=bool(args.core_only))
        result["source_facts"] = source
        ods_target: dict[str, dict] = {}
        reconciliation: dict[str, Any] = {"tables": {}, "amounts": [], "all_row_diff_zero": True,
                                          "all_amount_diff_zero": True}
        total_rows = 0
        for table in active_tables:
            target = ods_root / table / f"batch_id={args.batch_id}"
            man = staged[table]
            # verify published files match staged manifest (SHA-256 + _SUCCESS + manifest present)
            if not (target / "_SUCCESS").is_file():
                raise RuntimeError(f"{table}: published partition missing _SUCCESS")
            pub_files = sorted(p for p in target.rglob("*.parquet") if p.is_file())
            pub_sha = sorted(sha256_file(p) for p in pub_files)
            if pub_sha != man["parquet_file_sha256_sorted"]:
                raise RuntimeError(f"{table}: published parquet SHA-256 differs from manifest")
            agg = verify_target_aggregates(target, table, schema, args.batch_id, origin, label)
            if agg["rows"] != man["rows"]:
                raise RuntimeError(f"{table}: published rows {agg['rows']} != manifest {man['rows']}")
            if agg["metadata_null_rows"] != 0 or agg["batch_mismatch_rows"] != 0 or agg["label_mismatch_rows"] != 0:
                raise RuntimeError(f"{table}: published metadata mismatch rows")
            for f, want in man["amount_sums"].items():
                if agg["amount_sums"].get(f) != want:
                    raise RuntimeError(f"{table}.{f}: published sum {agg['amount_sums'].get(f)} != manifest {want}")
            ods_target[table] = {
                "path": str(target),
                "rows": agg["rows"],
                "amount_sums": agg["amount_sums"],
                "files": agg["files"],
                "manifest_sha_matches_published": True,
                "_SUCCESS": True,
            }
            total_rows += agg["rows"]
            # row count reconciliation: ODS vs source vs T2 baseline
            s_rows = int(source[table]["rows"])
            t2_rows = int(expected[table]["rows"])
            row_entry = {
                "source_rows": s_rows,
                "t2_expected_rows": t2_rows,
                "ods_rows": agg["rows"],
                "diff_ods_minus_source": agg["rows"] - s_rows,
                "diff_ods_minus_t2": agg["rows"] - t2_rows,
                "match": agg["rows"] == s_rows == t2_rows,
            }
            reconciliation["tables"][table] = row_entry
            if not row_entry["match"]:
                reconciliation["all_row_diff_zero"] = False
            # amount reconciliation for every amount field (fixed-point Decimal)
            for f in amount_fields(schema, table):
                src_sum = q2(source[table]["amount_sums"].get(f))
                t2_sum = q2(expected[table]["amount_sums"].get(f))
                ods_sum = q2(agg["amount_sums"].get(f))
                diff_src = q2(ods_sum - src_sum)
                diff_t2 = q2(ods_sum - t2_sum)
                match = diff_src == ZERO and diff_t2 == ZERO
                reconciliation["amounts"].append({
                    "table": table,
                    "field": f,
                    "source_sum": f"{src_sum:.2f}",
                    "t2_sum": f"{t2_sum:.2f}",
                    "ods_sum": f"{ods_sum:.2f}",
                    "diff_ods_minus_source": f"{diff_src:.2f}",
                    "diff_ods_minus_t2": f"{diff_t2:.2f}",
                    "abs_diff": f"{abs(diff_src):.2f}",
                    "match": match,
                })
                if not match:
                    reconciliation["all_amount_diff_zero"] = False
        reconciliation["total_rows"] = total_rows
        reconciliation["expected_total_rows"] = expected_total_all
        reconciliation["expected_total_rows_active"] = expected_total
        reconciliation["total_diff_ods_minus_t2"] = total_rows - expected_total
        result["ods_target"] = ods_target
        result["reconciliation"] = reconciliation
        if not reconciliation["all_row_diff_zero"]:
            raise RuntimeError("ODS row reconciliation failed")
        if not reconciliation["all_amount_diff_zero"]:
            raise RuntimeError("ODS fixed-point amount reconciliation failed")

        result["ods_manifests"] = {}
        for t in active_tables:
            mp = Path(result["ods_target"][t]["path"]) / "manifest.json"
            mdoc = json.loads(mp.read_text(encoding="utf-8"))
            result["ods_manifests"][t] = {
                "rows": mdoc.get("rows"),
                "logical_content_sha256": mdoc.get("logical_content_sha256"),
                "parquet_set_sha256": mdoc.get("parquet_set_sha256"),
                "amount_sums": mdoc.get("amount_sums"),
                "masked_fields": mdoc.get("masked_fields"),
                "metadata_null_rows": mdoc.get("metadata_null_rows"),
                "label_mismatch_rows": mdoc.get("label_mismatch_rows"),
            }

        # ---- Phase 4: masking & join-key consistency on published ODS ----
        key_verify = verify_ods_keys_and_masks(ods_root, schema, args.batch_id, source,
                                               tables=active_tables)
        result["masking_verification"] = key_verify
        # audit assertions
        for table, v in key_verify["masking"].items():
            if v["mask_format_bad_rows"] != 0 or v["mask_null_rows"] != 0:
                raise RuntimeError(f"{table}: masking audit failed: {v['mask_format_bad_rows']}/{v['mask_null_rows']}")
            if not v["all_samples_match"] or v["plaintext_sample_leak_count"] != 0:
                raise RuntimeError(f"{table}: masking sample proof failed")
        for table, dm in key_verify["distinct_match_source"].items():
            if not all(dm.values()):
                raise RuntimeError(f"{table}: hashed distinct count mismatch vs source {dm}")
        declared_orphan_distinct = 0
        if result.get("real_core_only"):
            rq = (input_manifest.get("real_data_quality") or {}).get("installments_orphan_sk_id_prev", {})
            declared_orphan_distinct = int(rq.get("distinct_sk_id_prev", 0) or 0)
        for table, orph in key_verify["join_orphans"].items():
            for k, v in orph.items():
                if int(v) == 0:
                    continue
                allowed_real_orphan = (
                    result.get("real_core_only") and table == "installments_payments"
                    and k == "sk_id_prev_not_in_previous_application"
                    and int(v) == declared_orphan_distinct
                )
                if not allowed_real_orphan:
                    raise RuntimeError(f"{table}: hashed join-key orphan check failed {orph}")
        result["join_consistency_zero_orphans"] = (
            all(int(v) == 0 for orph in key_verify["join_orphans"].values() for v in orph.values())
        )
        result["join_consistency_declared_real_orphans"] = {
            "observed_distinct_installments_sk_id_prev_not_in_previous": int(
                key_verify["join_orphans"]["installments_payments"].get(
                    "sk_id_prev_not_in_previous_application", 0)),
            "declared_in_landing_manifest": declared_orphan_distinct,
            "policy": "pre-existing real Home Credit orphan installments rows preserved and disclosed; "
                      "all other join-key orphans must be zero",
        }

        # ---- Phase 5: finish ledger ----
        if args.core_only and not result.get("real_core_only"):
            pg_finish(pg_cfg, run_id, "DEGRADED", 0, rows_written=total_rows,
                      error_summary="MONGO_UNAVAILABLE_CORE_ONLY: channel_events enrich skipped; last-good partition preserved")
            result["degraded"] = True
            result["degraded_reason"] = "MONGO_UNAVAILABLE_CORE_ONLY"
            result["degraded_label"] = "渠道事件未采集（降级）；核心四表照常校验"
            result["channel_events_partition_untouched"] = True
            ledger_status = "DEGRADED"
        else:
            pg_finish(pg_cfg, run_id, "SUCCEEDED", 0, rows_written=total_rows)
            result["degraded"] = False
            if result.get("real_core_only"):
                result["core_only_mode"] = "REAL_SOURCE_CORE_ONLY_NO_CHANNEL_EVENTS"
                result["core_only_note"] = (
                    "KAGGLE_HOME_CREDIT has no channel_events table; pure core 4-table ingest, "
                    "no synthetic events mixed in")
            ledger_status = "SUCCEEDED"
        result["pg"] = {
            "run_id": run_id,
            "job_name": "seatunnel_ingest",
            "status": ledger_status,
            "exit_code": 0,
            "rows_read": expected_total,
            "rows_written": total_rows,
            "data_origin": origin,
            "evidence_label": label,
            "ledger_row": pg_fetch_row(pg_cfg, run_id),
        }
        result["passed"] = True
        result["idempotent_partition_layout"] = {
            "target_pattern": "warehouse_hdfs/ods/<table>/batch_id=<batch_id>/",
            "same_batch_partition_replaced": all(p["replaced_existing_partition"] for p in publish.values()),
            "staging_dirs_visible_in_ods_root": False,
        }
        log("t3_ingest_done", "T3 SeaTunnel Zeta ODS ingest finished", run_tag=args.run_tag,
            batch_id=args.batch_id, total_rows=total_rows, run_id=run_id,
            status=result["pg"]["status"], degraded=bool(result.get("degraded", False)),
            data_origin=origin, evidence_label=label,
            elapsed_sec=round(time.time() - t_all, 2))
    except Exception as exc:  # noqa: BLE001
        msg = sanitize_text(f"{type(exc).__name__}: {exc}", env)
        result["errors"].append(msg)
        if run_id:
            try:
                pg_finish(pg_cfg, run_id, "FAILED", 1, error_summary=msg)
                result["pg"] = {"run_id": run_id, "job_name": "seatunnel_ingest", "status": "FAILED", "exit_code": 1,
                                "ledger_row": pg_fetch_row(pg_cfg, run_id)}
            except Exception as pg_exc:  # noqa: BLE001
                result["errors"].append(f"pg_finish_failed: {type(pg_exc).__name__}")
        log("t3_ingest_failed", msg, run_tag=args.run_tag, batch_id=args.batch_id)
    finally:
        # always remove runtime credential files and per-run work dirs
        shutil.rmtree(runtime_dir, ignore_errors=True)
        shutil.rmtree(work_root, ignore_errors=True)
        # if succeeded, staging dirs were renamed away; remove empty staging/tmp leftovers.
        # if failed, keep staging under _staging for safe inspection/reclaim (never in ODS/<table>).
    result["finished_at"] = now_iso()
    result["elapsed_sec"] = round(time.time() - t_all, 2)
    out = Path(args.result_out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(json_safe(result), ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    if result["passed"]:
        shutil.rmtree(staging_root, ignore_errors=True)
        for parent in (staging_root.parent, ods_root / "_trash"):
            try:
                parent.rmdir()  # only succeeds when empty; keeps ODS root free of empty temp dirs
            except OSError:
                pass
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())