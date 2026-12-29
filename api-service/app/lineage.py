"""Table-level SQL lineage extracted with sqlglot and persisted to fin_gov.

The catalog covers the T2-T5 pipeline edges (MSSQL -> ODS -> DWD -> DWS/ADS
-> risk_staging -> risk_mart), the 12 whitelist metric templates and the
governance/API metadata queries.  Lineage is parse-only metadata; it does not
grant Text2SQL access to non-whitelist tables.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

import psycopg
import sqlglot
from sqlglot import exp
from psycopg.rows import dict_row

from . import config, db as dbmod
from .ast_guard import validate_sql
from .text2sql import build_template, render_validation_sql
from .whitelist import METRICS

LINEAGE_DDL = """
CREATE TABLE IF NOT EXISTS public.gov_sql_lineage (
    lineage_id       TEXT PRIMARY KEY,
    sql_name         TEXT NOT NULL,
    stage            TEXT NOT NULL,
    engine           TEXT NOT NULL,
    engine_version   TEXT NOT NULL,
    source_sql       TEXT NOT NULL,
    source_sql_sha256 TEXT NOT NULL,
    tables_read      JSONB NOT NULL DEFAULT '[]'::jsonb,
    tables_written   JSONB NOT NULL DEFAULT '[]'::jsonb,
    columns_referenced JSONB NOT NULL DEFAULT '[]'::jsonb,
    data_origin      TEXT NOT NULL,
    evidence_label   TEXT NOT NULL,
    parsed_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""

PIPELINE_SQL: list[tuple[str, str, str]] = [
    ("ingest_application_mssql_to_ods", "T2_INGEST",
     "INSERT INTO ods.application SELECT * FROM mssql.dbo.application"),
    ("ingest_bureau_mssql_to_ods", "T2_INGEST",
     "INSERT INTO ods.bureau SELECT * FROM mssql.dbo.bureau"),
    ("ingest_previous_mssql_to_ods", "T2_INGEST",
     "INSERT INTO ods.previous_application SELECT * FROM mssql.dbo.previous_application"),
    ("ingest_installments_mssql_to_ods", "T2_INGEST",
     "INSERT INTO ods.installments_payments SELECT * FROM mssql.dbo.installments_payments"),
    ("spark_dwd_client_wide", "T4_DWD",
     "INSERT INTO dwd.dwd_client_wide "
     "SELECT a.sk_id_curr, b.active_account_cnt, p.prev_app_cnt "
     "FROM ods.application a JOIN ods.bureau b ON a.sk_id_curr = b.sk_id_curr "
     "JOIN ods.previous_application p ON a.sk_id_curr = p.sk_id_curr"),
    ("spark_dws_risk_segment_d", "T4_DWS",
     "INSERT INTO dws.dws_risk_segment_d "
     "SELECT age_band AS segment_value, COUNT(*) AS apply_cnt, AVG(target) AS default_rate "
     "FROM dwd.dwd_client_wide GROUP BY age_band"),
    ("spark_ads_portfolio_risk_d", "T4_ADS",
     "INSERT INTO ads.ads_portfolio_risk_d "
     "SELECT COUNT(*) AS apply_cnt, AVG(target) AS default_rate, SUM(amt_credit) AS total_amt "
     "FROM dwd.dwd_client_wide"),
    ("spark_ads_recon_check_d", "T4_ADS",
     "INSERT INTO ads.ads_recon_check_d "
     "SELECT source_system, COUNT(*) AS diff_cnt FROM dwd.dwd_client_wide GROUP BY source_system"),
    ("t5_publish_ads_portfolio_risk_d", "T5_PUBLISH",
     "INSERT INTO risk_mart.ads_portfolio_risk_d "
     "SELECT * FROM risk_staging.ads_portfolio_risk_d_stg"),
    ("t5_publish_dws_risk_segment_d", "T5_PUBLISH",
     "INSERT INTO risk_mart.dws_risk_segment_d "
     "SELECT * FROM risk_staging.dws_risk_segment_d_stg"),
    ("t5_publish_ads_recon_check_d", "T5_PUBLISH",
     "INSERT INTO risk_mart.ads_recon_check_d "
     "SELECT * FROM risk_staging.ads_recon_check_d_stg"),
    ("gov_runs_query", "API_GOVERNANCE",
     "SELECT run_id, batch_id, job_name, status, exit_code, quality_status "
     "FROM fin_gov.public.gov_etl_runs ORDER BY started_at DESC LIMIT 20"),
    ("gov_quality_query", "API_GOVERNANCE",
     "SELECT rule_id, dimension, severity, passed, observed_value "
     "FROM fin_gov.public.gov_quality_results ORDER BY checked_at DESC LIMIT 50"),
    ("recon_detail_query", "API_ENDPOINT",
     "SELECT stat_date, source_system, recon_rule_code, source_cnt, target_cnt, cnt_diff, "
     "source_amt, target_amt, amt_diff, recon_status FROM risk_mart.ads_recon_check_d LIMIT 6"),
]


def _qualified_table_name(table: exp.Table) -> str:
    parts = [getattr(table, "catalog", "") or "", table.db or "", table.name or ""]
    return ".".join(p.strip().strip('"').strip("`") for p in parts if p and p.strip())


def extract_table_lineage(sql: str) -> dict[str, Any]:
    """Parse one SQL statement with sqlglot and return table-level lineage."""
    statements = sqlglot.parse(sql, read="postgres")
    parsed_nodes = [s for s in statements if s is not None]
    if len(parsed_nodes) != 1:
        raise ValueError(f"lineage parser expects exactly one statement, got {len(parsed_nodes)}")
    ast = parsed_nodes[0]
    writes: list[str] = []
    read: list[str] = []
    write_table_ids: set[int] = set()
    if isinstance(ast, exp.Insert) and isinstance(ast.this, exp.Table):
        target = _qualified_table_name(ast.this)
        if target:
            writes.append(target)
            write_table_ids.add(id(ast.this))
    elif isinstance(ast, exp.Create) and isinstance(ast.this, exp.Table):
        target = _qualified_table_name(ast.this)
        if target:
            writes.append(target)
            write_table_ids.add(id(ast.this))
    for table in ast.find_all(exp.Table):
        if id(table) in write_table_ids:
            continue
        name = _qualified_table_name(table)
        if name and name not in read:
            read.append(name)
    cols: list[str] = []
    for col in ast.find_all(exp.Column):
        col_name = col.name
        if col_name and col_name not in cols and col_name != "*":
            cols.append(col_name)
    return {
        "tables_read": sorted(set(read)),
        "tables_written": sorted(set(writes)),
        "columns_referenced": sorted(cols)[:80],
        "engine": "sqlglot",
        "engine_version": getattr(sqlglot, "__version__", "unknown"),
        "read_only_select": bool(validate_sql(sql).allowed) if not writes else False,
    }


def _sha256_text(text: str) -> str:
    import hashlib
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def build_lineage_catalog() -> list[dict[str, Any]]:
    sources: list[tuple[str, str, str]] = list(PIPELINE_SQL)
    fixed_date = "2026-12-28"
    for m in METRICS:
        sql, params, _ = build_template(m, fixed_date)
        rendered = render_validation_sql(sql, params)
        sources.append((f"metric_{m.metric_id}_template", "METRIC_TEMPLATE", rendered))
        if m.segment_supported:
            sql_seg, params_seg, _ = build_template(
                m, fixed_date, segment_type="REGION_RATING", top_n=10
            )
            rendered_seg = render_validation_sql(sql_seg, params_seg)
            sources.append((f"metric_{m.metric_id}_segment_template", "METRIC_TEMPLATE", rendered_seg))
    records: list[dict[str, Any]] = []
    now = datetime.now(timezone.utc).isoformat()
    for name, stage, sql in sources:
        info = extract_table_lineage(sql)
        records.append({
            "lineage_id": _sha256_text(f"{name}:{info['engine_version']}")[:32],
            "sql_name": name,
            "stage": stage,
            "engine": info["engine"],
            "engine_version": info["engine_version"],
            "source_sql": sql,
            "source_sql_sha256": _sha256_text(sql),
            "tables_read": info["tables_read"],
            "tables_written": info["tables_written"],
            "columns_referenced": info["columns_referenced"],
            "data_origin": config.AMBIENT_ORIGIN,
            "evidence_label": config.AMBIENT_LABEL,
            "parsed_at": now,
        })
    return records


def _admin_write_connection():
    options = "-c statement_timeout=5000 -c lock_timeout=2000"
    return psycopg.connect(
        host=config.DB_HOST,
        port=config.DB_PORT,
        dbname=config.DB_NAME,
        user=config.GOV_USER,
        password=config.GOV_PASSWORD,
        connect_timeout=config.DB_CONNECT_TIMEOUT_SECONDS,
        options=options,
        autocommit=False,
        application_name="fin-api:lineage-persist",
    )


def persist_catalog(records: list[dict[str, Any]] | None = None) -> tuple[bool, str]:
    """Idempotently persist parsed lineage rows in fin_gov.public.gov_sql_lineage."""
    recs = records if records is not None else build_lineage_catalog()
    try:
        with _admin_write_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(LINEAGE_DDL)
                for r in recs:
                    cur.execute(
                        """
                        INSERT INTO public.gov_sql_lineage
                          (lineage_id, sql_name, stage, engine, engine_version, source_sql,
                           source_sql_sha256, tables_read, tables_written, columns_referenced,
                           data_origin, evidence_label, parsed_at)
                        VALUES (%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s::jsonb,%s::jsonb,%s,%s,now())
                        ON CONFLICT (lineage_id) DO UPDATE SET
                          sql_name=EXCLUDED.sql_name, stage=EXCLUDED.stage,
                          engine_version=EXCLUDED.engine_version, source_sql=EXCLUDED.source_sql,
                          source_sql_sha256=EXCLUDED.source_sql_sha256,
                          tables_read=EXCLUDED.tables_read, tables_written=EXCLUDED.tables_written,
                          columns_referenced=EXCLUDED.columns_referenced,
                          data_origin=EXCLUDED.data_origin, evidence_label=EXCLUDED.evidence_label,
                          parsed_at=now()
                        """,
                        (
                            r["lineage_id"], r["sql_name"], r["stage"], r["engine"],
                            r["engine_version"], r["source_sql"], r["source_sql_sha256"],
                            json.dumps(r["tables_read"]), json.dumps(r["tables_written"]),
                            json.dumps(r["columns_referenced"]), r["data_origin"],
                            r["evidence_label"],
                        ),
                    )
                conn.commit()
        return True, "persisted"
    except Exception as exc:  # noqa: BLE001 - startup must survive metadata outage
        return False, f"{type(exc).__name__}"


def ensure_lineage() -> dict[str, Any]:
    records = build_lineage_catalog()
    ok, msg = persist_catalog(records)
    return {"persisted": ok, "persist_message": msg, "records_built": len(records)}


def query_lineage(*, name: str | None = None, table: str | None = None,
                  limit: int = 200) -> dict[str, Any]:
    limit = max(1, min(int(limit), 500))
    records: list[dict[str, Any]] = []
    source = "memory"
    try:
        rows = dbmod.gov_pool.query(
            """
            SELECT lineage_id, sql_name, stage, engine, engine_version, source_sql,
                   source_sql_sha256, tables_read, tables_written, columns_referenced,
                   data_origin, evidence_label, parsed_at
            FROM public.gov_sql_lineage
            ORDER BY stage, sql_name
            LIMIT 500
            """
        )
        records = [{
            **r,
            "tables_read": r["tables_read"] if isinstance(r["tables_read"], list) else json.loads(r["tables_read"] or "[]"),
            "tables_written": r["tables_written"] if isinstance(r["tables_written"], list) else json.loads(r["tables_written"] or "[]"),
            "columns_referenced": r["columns_referenced"] if isinstance(r["columns_referenced"], list) else json.loads(r["columns_referenced"] or "[]"),
            "parsed_at": r["parsed_at"].isoformat() if hasattr(r["parsed_at"], "isoformat") else r["parsed_at"],
        } for r in rows]
        source = "fin_gov.public.gov_sql_lineage"
    except Exception:  # noqa: BLE001 - degrade to in-memory derived catalog
        records = build_lineage_catalog()
        source = "memory"
    if name:
        records = [r for r in records if name.lower() in str(r.get("sql_name", "")).lower()]
    if table:
        t = table.lower()
        records = [
            r for r in records
            if any(t in x.lower() for x in r.get("tables_read", []) + r.get("tables_written", []))
        ]
    records = records[:limit]
    edges: list[dict[str, Any]] = []
    for r in records:
        for src in r.get("tables_read", []):
            if r.get("tables_written"):
                for dst in r["tables_written"]:
                    edges.append({"from": src, "to": dst, "sql_name": r["sql_name"],
                                  "stage": r["stage"], "type": "write"})
            else:
                edges.append({"from": src, "to": "api_response", "sql_name": r["sql_name"],
                              "stage": r["stage"], "type": "read"})
    all_tables = sorted({
        t for r in records for t in r.get("tables_read", []) + r.get("tables_written", [])
    })
    origin = records[0]["data_origin"] if records else config.AMBIENT_ORIGIN
    label = records[0]["evidence_label"] if records else config.AMBIENT_LABEL
    return {
        "engine": "sqlglot",
        "engine_version": getattr(sqlglot, "__version__", "unknown"),
        "source": source,
        "record_count": len(records),
        "records": records,
        "edges": edges[:500],
        "tables": all_tables,
        "data_origin": origin,
        "evidence_label": label,
        "as_of_ts": records[0]["parsed_at"] if records else None,
    }