#!/usr/bin/env python3
"""FinRisk-BigData-Platform | T2 three-source loader + reconciliation (runs inside fin-etl).

Loads a single labelled batch into the three repository-contract sources:
  fin-mssql: fin_core.core.{application,bureau,previous_application,installments_payments}
             (HLD 4.1 / 5.1 S0 recommendation: all 4 core tables in MSSQL, batch_id isolated)
  fin-mongo: fin_channel.channel_events with unique index ux_channel_events_event_id on event_id
  fin-pg   : public.gov_etl_runs ledger row job_name='seed_source'

Idempotency: same batch_id rerun deletes only that batch's rows (MSSQL DELETE + INSERT per table,
Mongo delete_many batch_id) and re-inserts, so row counts / amount sums stay identical without
duplication.

Reconciliation (fixed-point Decimal, diff must be 0.00):
  - per table: input CSV rows vs DB rows for the same batch_id + data_origin + evidence_label
  - per table & amount field: Decimal sum of input CSV vs SQL SUM(CAST(col AS DECIMAL(38,2)))
  - explicit credit amount: application.AMT_CREDIT
  - explicit repayment amount: installments_payments.AMT_PAYMENT (plus AMT_INSTALMENT)
  - Mongo: input docs vs loaded docs, distinct event_id, unique index, orphan FK, label mismatch
  - PG: gov_etl_runs row SUCCEEDED with rows_written equal to total loaded rows

Secrets are read from environment variables only and never printed.
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import json
import os
import sys
import time
from decimal import Decimal, ROUND_HALF_UP, getcontext
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
from home_credit_common import (  # noqa: E402
    TABLE_ORDER,
    canonical_json,
    column_names,
    load_schema,
    sha256_file,
)

getcontext().prec = 38
D = Decimal
ZERO = D("0.00")
CENT = D("0.01")


def q2(v: Any) -> Decimal:
    return D(str(v)).quantize(CENT)


def now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def log(stage: str, msg: str, **fields: Any) -> None:
    rec = {"ts": now_iso(), "stage": stage, "msg": msg}
    rec.update(fields)
    print(json.dumps(rec, ensure_ascii=False), flush=True)


def parse_val(raw: str, sql_type: str):
    if raw is None or raw == "":
        return None
    if sql_type in ("BIGINT", "INT", "TINYINT"):
        return int(raw)
    if sql_type.startswith("DECIMAL"):
        return D(raw).quantize(D("0.01"), rounding=ROUND_HALF_UP)
    if sql_type == "FLOAT":
        return float(raw)
    return raw


def parse_mssql_url(env: dict) -> dict:
    return {
        "server": env.get("MSSQL_HOST", "fin-mssql"),
        "port": int(env.get("MSSQL_PORT", "1433")),
        "user": env.get("MSSQL_USER", "sa"),
        "password": env["MSSQL_SA_PASSWORD"],
    }


def parse_pg(env: dict) -> dict:
    return {
        "host": env.get("FIN_DB_HOST", "fin-pg"),
        "port": int(env.get("FIN_DB_PORT", "5432")),
        "dbname": env.get("POSTGRES_DB", "fin_gov"),
        "user": env.get("POSTGRES_USER", "fin_admin"),
        "password": env["POSTGRES_PASSWORD"],
    }


def parse_mongo(env: dict) -> dict:
    return {
        "host": env.get("MONGO_HOST", "fin-mongo"),
        "port": int(env.get("MONGO_PORT", "27017")),
        "username": env.get("MONGO_INITDB_ROOT_USERNAME", "root"),
        "password": env["MONGO_INITDB_ROOT_PASSWORD"],
    }


def scan_input(input_dir: Path, schema: dict, manifest: dict) -> dict[str, dict]:
    """Validate CSV headers + file SHA-256 vs manifest; compute rows + exact Decimal sums."""
    out: dict[str, dict] = {}
    for table in TABLE_ORDER:
        tschema = schema["tables"][table]
        cols = [c["name"] for c in tschema["columns"]]
        amount_fields = tschema.get("amount_fields", [])
        idx = {c: i for i, c in enumerate(cols)}
        fname = tschema["csv_filename"]
        path = input_dir / fname
        if not path.is_file():
            raise FileNotFoundError(f"missing input file {fname}")
        file_sha = sha256_file(path)
        m_entry = manifest.get("tables", {}).get(table, {})
        if m_entry.get("file_sha256") and m_entry["file_sha256"] != file_sha:
            raise ValueError(f"{table}: file_sha256 mismatch vs manifest")
        sums = {f: ZERO for f in amount_fields}
        rows = 0
        with open(path, "r", encoding="utf-8", newline="") as fh:
            reader = csv.reader(fh)
            header = next(reader, [])
            if header != cols:
                raise ValueError(f"{table}: CSV header does not match schema contract")
            for rec in reader:
                if len(rec) != len(cols):
                    raise ValueError(f"{table}: bad column count at row {rows + 1}")
                rows += 1
                for f in amount_fields:
                    raw = rec[idx[f]]
                    if raw != "":
                        # canonical DECIMAL(18,2) per-row half-up quantization (real Kaggle has 3-dp amounts)
                        sums[f] += D(raw).quantize(CENT, rounding=ROUND_HALF_UP)
        if m_entry.get("rows") is not None and int(m_entry["rows"]) != rows:
            raise ValueError(f"{table}: row count mismatch vs manifest ({rows} != {m_entry['rows']})")
        manifest_sums = m_entry.get("amount_sums") or {}
        for f, v in sums.items():
            if f in manifest_sums:
                mval = D(str(manifest_sums[f])).quantize(CENT)
                if v.quantize(CENT) != mval:
                    raise ValueError(f"{table}.{f}: amount sum mismatch vs manifest ({v} != {mval})")
        out[table] = {
            "file": fname,
            "file_sha256": file_sha,
            "rows": rows,
            "amount_sums": {f: str(v.quantize(CENT)) for f, v in sums.items()},
        }
    return out


def scan_channel_events(input_dir: Path, schema: dict, manifest: dict, client_ids: set[int]) -> dict:
    fname = schema["channel_events"]["input_filename"]
    path = input_dir / fname
    m_entry = manifest.get("channel_events", {})
    file_sha = sha256_file(path)
    if m_entry.get("file_sha256") and m_entry["file_sha256"] != file_sha:
        raise ValueError("channel_events: file_sha256 mismatch vs manifest")
    rows = 0
    ids: set[str] = set()
    orphan = 0
    required = set(schema["channel_events"]["fields"])
    enums = schema["channel_events"]["enums"]
    with open(path, "r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            doc = json.loads(line)
            missing = required - set(doc)
            if missing:
                raise ValueError(f"channel_events doc missing fields: {sorted(missing)}")
            if doc["event_id"] in ids:
                raise ValueError(f"duplicate event_id in input: {doc['event_id']}")
            ids.add(doc["event_id"])
            if doc["channel"] not in enums["channel"] or doc["event_type"] not in enums["event_type"] \
                    or doc["status"] not in enums["status"]:
                raise ValueError(f"invalid enum in event {doc['event_id']}")
            if int(doc["SK_ID_CURR"]) not in client_ids:
                orphan += 1
            rows += 1
    if m_entry.get("rows") is not None and int(m_entry["rows"]) != rows:
        raise ValueError(f"channel_events: row count mismatch vs manifest ({rows} != {m_entry['rows']})")
    return {"file": fname, "file_sha256": file_sha, "rows": rows, "orphan_sk_id_curr": orphan}


def ensure_mssql_database(conn_cfg: dict) -> None:
    import pymssql

    conn = pymssql.connect(
        server=conn_cfg["server"], port=conn_cfg["port"], user=conn_cfg["user"],
        password=conn_cfg["password"], database="master", autocommit=True,
        login_timeout=15, timeout=300, charset="UTF-8",
    )
    try:
        cur = conn.cursor()
        cur.execute(
            "IF DB_ID('fin_core') IS NULL "
            "CREATE DATABASE fin_core COLLATE Latin1_General_100_CI_AS_SC_UTF8"
        )
        cur.execute("ALTER DATABASE fin_core SET RECOVERY SIMPLE")
        cur.execute(
            "IF NOT EXISTS (SELECT 1 FROM sys.databases WHERE name='fin_core' AND state_desc='ONLINE') "
            "BEGIN WAITFOR DELAY '00:00:01'; END"
        )
        cur.close()
    finally:
        conn.close()


def ensure_mssql_schema(conn, schema: dict, relax_installments_pk: bool = False) -> None:
    cur = conn.cursor()
    cur.execute("IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name='core') EXEC('CREATE SCHEMA core')")
    cur.execute("DROP TABLE IF EXISTS core._t2_dummy")
    conn.commit()
    for table in TABLE_ORDER:
        tschema = schema["tables"][table]
        cols = tschema["columns"]
        defs = [
            "[batch_id] VARCHAR(64) NOT NULL",
            "[data_origin] VARCHAR(64) NOT NULL",
            "[evidence_label] VARCHAR(16) NOT NULL",
        ]
        for c in cols:
            null_sql = "NULL" if c["nullable"] else "NOT NULL"
            defs.append(f"[{c['name']}] {c['sql_type']} {null_sql}")
        pk = ", ".join(["[batch_id]"] + [f"[{k}]" for k in tschema["primary_key"]])
        if not (relax_installments_pk and table == "installments_payments"):
            defs.append(f"CONSTRAINT [PK_{table}] PRIMARY KEY ({pk})")
        ddl = f"IF OBJECT_ID('core.[{table}]', 'U') IS NULL CREATE TABLE core.[{table}] ({', '.join(defs)})"
        cur.execute(ddl)
        if relax_installments_pk and table == "installments_payments":
            # Real Kaggle installments_payments contains 178,896 natural-key groups with conflicting
            # payment rows. Preserve every raw row verbatim in MSSQL/ODS (no silent row loss);
            # the DWD layer resolves collisions via deterministic xxhash64 dedupe and reports audits.
            cur.execute(
                "IF EXISTS (SELECT 1 FROM sys.key_constraints "
                "WHERE name='PK_installments_payments' "
                "AND parent_object_id=OBJECT_ID('core.[installments_payments]')) "
                "ALTER TABLE core.[installments_payments] DROP CONSTRAINT [PK_installments_payments]"
            )
    conn.commit()
    cur.close()


def load_mssql_table(conn, input_dir: Path, schema: dict, table: str,
                     batch_id: str, origin: str, label: str, chunk_size: int) -> dict:
    tschema = schema["tables"][table]
    cols = tschema["columns"]
    col_names = [c["name"] for c in cols]
    sql_types = [c["sql_type"] for c in cols]
    fname = tschema["csv_filename"]

    cur = conn.cursor()
    cur.execute(f"DELETE FROM core.[{table}] WHERE [batch_id] = %s", (batch_id,))
    conn.commit()
    cur.close()
    t0 = time.time()
    loaded = 0
    with open(input_dir / fname, "r", encoding="utf-8", newline="") as fh:
        reader = csv.reader(fh)
        next(reader)
        buf: list[tuple] = []
        for rec in reader:
            row = (batch_id, origin, label)
            row = row + tuple(parse_val(rec[i], sql_types[i]) for i in range(len(col_names)))
            buf.append(row)
            if len(buf) >= chunk_size:
                conn.bulk_copy(f"core.{table}", buf, batch_size=chunk_size, tablock=True)
                loaded += len(buf)
                buf.clear()
        if buf:
            conn.bulk_copy(f"core.{table}", buf, batch_size=chunk_size, tablock=True)
            loaded += len(buf)
    conn.commit()
    log("mssql_load", f"table {table} loaded", table=table, batch_id=batch_id,
        rows_written=loaded, elapsed_sec=round(time.time() - t0, 2))
    return {"rows_written": loaded, "elapsed_sec": round(time.time() - t0, 2)}


def reconcile_mssql(conn, schema: dict, batch_id: str, origin: str, label: str,
                    input_stats: dict[str, dict]) -> dict:
    out: dict[str, dict] = {}
    cur = conn.cursor(as_dict=True)
    for table in TABLE_ORDER:
        tschema = schema["tables"][table]
        amount_fields = tschema.get("amount_fields", [])
        pk_cols = tschema["primary_key"]
        cur.execute(
            f"SELECT COUNT(*) AS cnt FROM core.[{table}] "
            "WHERE batch_id=%s AND data_origin=%s AND evidence_label=%s",
            (batch_id, origin, label),
        )
        db_rows = int(cur.fetchone()["cnt"])
        # PK constraint guarantees uniqueness; still verify by grouping on business PK
        cur.execute(
            "SELECT COUNT(*) AS dup_groups FROM (SELECT " + ", ".join(f"[{k}]" for k in pk_cols) +
            f" FROM core.[{table}] WHERE batch_id=%s AND data_origin=%s AND evidence_label=%s "
            "GROUP BY " + ", ".join(f"[{k}]" for k in pk_cols) + " HAVING COUNT(*) > 1) q",
            (batch_id, origin, label),
        )
        dup_groups = int(cur.fetchone()["dup_groups"])
        distinct_cnt = db_rows - dup_groups
        sum_sql = ", ".join(
            f"COALESCE(SUM(CAST([{f}] AS DECIMAL(38,2))), 0) AS [{f}]" for f in amount_fields
        ) or "0 AS noop"
        cur.execute(
            f"SELECT {sum_sql} FROM core.[{table}] WHERE batch_id=%s AND data_origin=%s AND evidence_label=%s",
            (batch_id, origin, label),
        )
        rsum = cur.fetchone()
        amt_recon: dict[str, dict] = {}
        for f in amount_fields:
            in_sum = q2(input_stats[table]["amount_sums"][f])
            db_sum = q2(rsum[f] if rsum[f] is not None else 0)
            diff = q2(in_sum - db_sum)
            amt_recon[f] = {
                "input_sum": f"{in_sum:.2f}",
                "db_sum": f"{db_sum:.2f}",
                "diff": f"{diff:.2f}",
                "abs_diff": f"{abs(diff):.2f}",
                "match": diff == ZERO,
            }
        cur.execute(
            f"SELECT COUNT(*) AS cnt FROM core.[{table}] WHERE batch_id=%s AND "
            f"(data_origin <> %s OR evidence_label <> %s)",
            (batch_id, origin, label),
        )
        label_mismatch = int(cur.fetchone()["cnt"])
        extra: dict[str, Any] = {}
        if table == "application":
            cur.execute(
                "SELECT COUNT(*) AS cnt FROM core.[application] WHERE batch_id=%s AND evidence_label=%s AND "
                "(TARGET IS NULL OR TARGET NOT IN (0,1) OR AMT_CREDIT IS NULL OR AMT_CREDIT <= 0)",
                (batch_id, label),
            )
            extra["invalid_target_or_credit_rows"] = int(cur.fetchone()["cnt"])
        out[table] = {
            "input_rows": input_stats[table]["rows"],
            "loaded_rows": db_rows,
            "row_diff": input_stats[table]["rows"] - db_rows,
            "pk_unique_loaded": distinct_cnt == db_rows,
            "pk_duplicate_groups": dup_groups,
            "label_mismatch_rows": label_mismatch,
            "amounts": amt_recon,
            **extra,
        }
    cur.close()
    return out


def load_mongo(env: dict, input_dir: Path, schema: dict, batch_id: str, origin: str, label: str,
               client_ids: set[int], input_stats: dict) -> dict:
    from pymongo import MongoClient

    cfg = parse_mongo(env)
    client = MongoClient(cfg["host"], cfg["port"], username=cfg["username"], password=cfg["password"],
                         authSource="admin", serverSelectionTimeoutMS=8000)
    db = client["fin_channel"]
    coll = db["channel_events"]
    if "channel_events" not in db.list_collection_names():
        try:
            db.create_collection("channel_events")
        except Exception:
            pass
    coll.create_index("event_id", unique=True, name="ux_channel_events_event_id")
    coll.create_index([("batch_id", 1), ("SK_ID_CURR", 1)], name="ix_channel_events_batch_curr")
    coll.delete_many({"batch_id": batch_id})

    t0 = time.time()
    fname = schema["channel_events"]["input_filename"]
    inserted = 0
    buf = []
    with open(input_dir / fname, "r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            doc = json.loads(line)
            if doc.get("batch_id") != batch_id or doc.get("data_origin") != origin \
                    or doc.get("evidence_label") != label:
                raise ValueError(f"event {doc.get('event_id')} label mismatch vs batch")
            doc["SK_ID_CURR"] = int(doc["SK_ID_CURR"])
            doc["event_day_offset"] = int(doc["event_day_offset"])
            buf.append(doc)
            if len(buf) >= 5000:
                coll.insert_many(buf, ordered=False)
                inserted += len(buf)
                buf.clear()
        if buf:
            coll.insert_many(buf, ordered=False)
            inserted += len(buf)
    elapsed = round(time.time() - t0, 2)
    log("mongo_load", "channel_events inserted", batch_id=batch_id, rows_written=inserted, elapsed_sec=elapsed)

    loaded = coll.count_documents({"batch_id": batch_id})
    distinct_ids = len(coll.distinct("event_id", {"batch_id": batch_id}))
    orphan = coll.count_documents({"batch_id": batch_id, "SK_ID_CURR": {"$nin": list(client_ids)}})
    label_mismatch = coll.count_documents({
        "batch_id": batch_id,
        "$or": [{"data_origin": {"$ne": origin}}, {"evidence_label": {"$ne": label}}],
    })
    idx_info = None
    for name, info in coll.index_information().items():
        if name == "ux_channel_events_event_id":
            idx_info = info
    unique_idx_ok = bool(idx_info and idx_info.get("unique") and idx_info.get("key") == [("event_id", 1)])
    client.close()
    return {
        "database": "fin_channel",
        "collection": "channel_events",
        "input_docs": input_stats["rows"],
        "loaded_docs": loaded,
        "row_diff": input_stats["rows"] - loaded,
        "distinct_event_ids": distinct_ids,
        "unique_index_name": "ux_channel_events_event_id",
        "unique_index_ok": unique_idx_ok,
        "orphan_sk_id_curr": orphan,
        "label_mismatch_docs": label_mismatch,
        "elapsed_sec": elapsed,
    }


def pg_start_run(pg_cfg: dict, batch_id: str, origin: str, label: str, rows_read: int,
                 input_manifest_hash: str, watermark: str) -> str:
    import psycopg

    with psycopg.connect(**pg_cfg) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO public.gov_etl_runs "
                "(batch_id, job_name, data_origin, evidence_label, status, rows_read, source_watermark, "
                " config_hash, started_at, last_heartbeat_at) "
                "VALUES (%s, 'seed_source', %s, %s, 'RUNNING', %s, %s, %s, now(), now()) RETURNING run_id",
                (batch_id, origin, label, rows_read, watermark, input_manifest_hash),
            )
            run_id = str(cur.fetchone()[0])
        conn.commit()
    return run_id


def pg_finish_run(pg_cfg: dict, run_id: str, status: str, exit_code: int,
                  rows_written: int | None = None, error_summary: str | None = None) -> None:
    import psycopg

    with psycopg.connect(**pg_cfg) as conn:
        with conn.cursor() as cur:
            if status == "SUCCEEDED":
                cur.execute(
                    "UPDATE public.gov_etl_runs SET status=%s, exit_code=%s, rows_written=%s, "
                    "quality_status='PASS', finished_at=now(), last_heartbeat_at=now(), target_watermark=now() "
                    "WHERE run_id=%s",
                    (status, exit_code, rows_written, run_id),
                )
            else:
                cur.execute(
                    "UPDATE public.gov_etl_runs SET status=%s, exit_code=%s, finished_at=now(), "
                    "last_heartbeat_at=now(), error_summary=%s WHERE run_id=%s",
                    (status, exit_code, (error_summary or "")[:500], run_id),
                )
        conn.commit()


def main() -> int:
    ap = argparse.ArgumentParser(description="T2 three-source loader + reconciliation (runs in fin-etl)")
    ap.add_argument("--input-dir", required=True)
    ap.add_argument("--batch-id", required=True)
    ap.add_argument("--run-tag", default="RUN1")
    ap.add_argument("--result-out", required=True)
    ap.add_argument("--chunk-size", type=int, default=2000)
    ap.add_argument("--schema", default=None)
    ap.add_argument("--core-only", action="store_true",
                    help="real source without channel_events: load/verify only the four core MSSQL tables")
    args = ap.parse_args()

    env = dict(os.environ)
    schema = load_schema(args.schema)
    input_dir = Path(args.input_dir)
    manifest = json.loads((input_dir / "manifest.json").read_text(encoding="utf-8"))
    origin = manifest["data_origin"]
    label = manifest["evidence_label"]
    core_only = bool(args.core_only or manifest.get("core_only") is True)
    # label mapping enforcement
    expected_label = schema["data_origins"].get(origin, {}).get("evidence_label")
    if expected_label != label:
        raise SystemExit(f"illegal data_origin/evidence_label pairing: {origin}/{label}")

    started = now_iso()
    t_all = time.time()
    result: dict[str, Any] = {
        "run_tag": args.run_tag,
        "started_at": started,
        "batch_id": args.batch_id,
        "input_dir": str(input_dir),
        "data_origin": origin,
        "evidence_label": label,
        "core_only": core_only,
        "schema_hash": manifest.get("schema_hash"),
        "input_manifest_hash": manifest.get("input_manifest_hash"),
        "seed": manifest.get("seed"),
        "errors": [],
        "passed": False,
    }
    log("load_start", "T2 three-source load start", data_origin=origin, evidence_label=label,
        batch_id=args.batch_id, run_tag=args.run_tag)

    pg_cfg = parse_pg(env)
    mssql_cfg = parse_mssql_url(env)

    input_stats = scan_input(input_dir, schema, manifest)
    client_ids = set()
    # client ids are deterministic 100001..100000+N for synthetic generator; for Kaggle derive from CSV
    app_csv = input_dir / schema["tables"]["application"]["csv_filename"]
    with open(app_csv, "r", encoding="utf-8", newline="") as fh:
        rd = csv.reader(fh)
        hdr = next(rd)
        ci = hdr.index("SK_ID_CURR")
        for rec in rd:
            client_ids.add(int(rec[ci]))
    if core_only:
        events_stats = {"included": False, "mode": "NOT_APPLICABLE_CORE_ONLY", "rows": 0}
    else:
        events_stats = scan_channel_events(input_dir, schema, manifest, client_ids)
    result["input"] = {"tables": input_stats, "channel_events": events_stats}

    total_input_rows = sum(v["rows"] for v in input_stats.values()) + (0 if core_only else events_stats["rows"])
    watermark = f"batch:{args.batch_id}:sha256:{manifest.get('input_manifest_hash', '')[:16]}"
    run_id = pg_start_run(pg_cfg, args.batch_id, origin, label, total_input_rows,
                          manifest.get("input_manifest_hash", ""), watermark)
    result["pg"] = {"run_id": run_id, "job_name": "seed_source", "status": "RUNNING"}

    try:
        import pymssql

        ensure_mssql_database(mssql_cfg)
        conn = pymssql.connect(
            server=mssql_cfg["server"], port=mssql_cfg["port"], user=mssql_cfg["user"],
            password=mssql_cfg["password"], database="fin_core", autocommit=False,
            login_timeout=15, timeout=600, charset="UTF-8",
        )
        try:
            relax_inst_pk = bool(
                core_only and int((manifest.get("real_data_quality") or {}).get(
                    "installments_natural_key_duplicate_extra_rows", 0) or 0) > 0
            )
            ensure_mssql_schema(conn, schema, relax_installments_pk=relax_inst_pk)
            mssql_load = {}
            for table in ["application", "bureau", "previous_application", "installments_payments"]:
                mssql_load[table] = load_mssql_table(
                    conn, input_dir, schema, table, args.batch_id, origin, label, args.chunk_size)
            mssql_recon = reconcile_mssql(conn, schema, args.batch_id, origin, label, input_stats)
        finally:
            conn.close()
        result["mssql_load"] = mssql_load
        result["mssql_reconciliation"] = mssql_recon
        result["mssql_pk_policy"] = {
            "relax_installments_pk": relax_inst_pk,
            "reason": (
                "real Kaggle installments_payments natural-key collision groups preserved verbatim in MSSQL; "
                "MSSQL primary key on installments_payments dropped for this batch, DWD deterministic dedupe resolves"
            ) if relax_inst_pk else "standard composite PK enforced",
        }

        if core_only:
            mongo_recon = {
                "mode": "NOT_APPLICABLE_CORE_ONLY", "core_only": True,
                "collection": "fin_channel.channel_events", "loaded_docs": 0,
                "note": "KAGGLE_HOME_CREDIT has no channel_events source; pure core 4-table path (no synthetic events mixed in)",
            }
        else:
            mongo_recon = load_mongo(env, input_dir, schema, args.batch_id, origin, label, client_ids, events_stats)
        result["mongo_reconciliation"] = mongo_recon

        total_written = sum(v["loaded_rows"] for v in mssql_recon.values()) + (0 if core_only else mongo_recon["loaded_docs"])

        # ---- assertions -----
        errors: list[str] = list(result["errors"])
        declared_pk_dup_groups = int((manifest.get("real_data_quality") or {}).get(
                "installments_natural_key_conflict_groups", 0) or 0) if core_only else 0
        for table, r in mssql_recon.items():
            if r["row_diff"] != 0:
                errors.append(f"{table}: row_diff={r['row_diff']}")
            pk_exception_ok = (
                core_only and table == "installments_payments"
                and not r["pk_unique_loaded"]
                and int(r.get("pk_duplicate_groups", 0)) == declared_pk_dup_groups
                and declared_pk_dup_groups > 0
            )
            r["pk_collision_declared_real_exception"] = bool(pk_exception_ok)
            if not r["pk_unique_loaded"] and not pk_exception_ok:
                errors.append(f"{table}: pk not unique (groups={r.get('pk_duplicate_groups')})")
            if r["label_mismatch_rows"] != 0:
                errors.append(f"{table}: label_mismatch_rows={r['label_mismatch_rows']}")
            for f, a in r["amounts"].items():
                if a["diff"] != "0.00":
                    errors.append(f"{table}.{f}: amount diff={a['diff']}")
            if r.get("invalid_target_or_credit_rows", 0) != 0:
                errors.append(f"{table}: invalid TARGET/AMT_CREDIT rows={r['invalid_target_or_credit_rows']}")
        if not core_only:
            if mongo_recon["row_diff"] != 0:
                errors.append(f"mongo channel_events row_diff={mongo_recon['row_diff']}")
            if mongo_recon["distinct_event_ids"] != mongo_recon["loaded_docs"]:
                errors.append("mongo event_id not unique in loaded docs")
            if not mongo_recon["unique_index_ok"]:
                errors.append("mongo unique index ux_channel_events_event_id missing or not unique")
            if mongo_recon["orphan_sk_id_curr"] != 0:
                errors.append(f"mongo orphan SK_ID_CURR={mongo_recon['orphan_sk_id_curr']}")
            if mongo_recon["label_mismatch_docs"] != 0:
                errors.append(f"mongo label_mismatch_docs={mongo_recon['label_mismatch_docs']}")
        if errors:
            raise RuntimeError("; ".join(errors))

        pg_finish_run(pg_cfg, run_id, "SUCCEEDED", 0, rows_written=total_written)
        result["pg"].update({"status": "SUCCEEDED", "exit_code": 0,
                             "rows_read": total_input_rows, "rows_written": total_written})
        result["amount_reconciliation"] = {
            "credit_amount": {
                "table": "application", "field": "AMT_CREDIT",
                **mssql_recon["application"]["amounts"]["AMT_CREDIT"],
            },
            "repayment_amount": {
                "table": "installments_payments", "field": "AMT_PAYMENT",
                **mssql_recon["installments_payments"]["amounts"]["AMT_PAYMENT"],
            },
        }
        result["passed"] = True
    except Exception as exc:  # noqa: BLE001
        msg = f"{type(exc).__name__}: {exc}"
        result["errors"].append(msg)
        try:
            pg_finish_run(pg_cfg, run_id, "FAILED", 1, error_summary=msg)
            result["pg"].update({"status": "FAILED", "exit_code": 1})
        except Exception as pg_exc:  # noqa: BLE001
            result["errors"].append(f"pg_finish_failed: {type(pg_exc).__name__}")
        log("load_failed", msg, batch_id=args.batch_id)
    result["finished_at"] = now_iso()
    result["elapsed_sec"] = round(time.time() - t_all, 2)
    out = Path(args.result_out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    log("load_done", "T2 three-source load finished", passed=result["passed"],
        data_origin=origin, evidence_label=label, batch_id=args.batch_id,
        elapsed_sec=result["elapsed_sec"], result_out=str(out))
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())