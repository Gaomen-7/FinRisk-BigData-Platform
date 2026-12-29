"""Read-only REST query services for risk_mart and fin_gov metadata.

Business endpoints use mart_pool (risk_ro) exclusively; governance metadata
endpoints use gov_pool (separate pool/credentials).  No endpoint accepts
arbitrary SQL.
"""
from __future__ import annotations

import json
import re
from collections import Counter
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any

from . import config, db as dbmod
from .ast_guard import validate_sql
from .text2sql import json_safe
from .whitelist import (
    ALLOWED_RECON_RULES, ALLOWED_RECON_STATUS, ALLOWED_RECON_SYSTEMS,
    ALLOWED_SEGMENT_TYPES, ALLOWED_SEGMENTS, EVIDENCE_LABEL, MAX_ROWS, METRICS,
    WHITELIST_TABLES,
)


class QueryInputError(ValueError):
    pass


class NotFound(LookupError):
    pass


def _parse_date(raw: str | None) -> str | None:
    if raw is None or raw == "":
        return None
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", str(raw).strip()):
        raise QueryInputError("stat_date must match YYYY-MM-DD")
    try:
        d = datetime.strptime(str(raw).strip(), "%Y-%m-%d").date()
    except ValueError as exc:
        raise QueryInputError("invalid stat_date") from exc
    return d.isoformat()


def _freshness(as_of_ts: Any) -> dict[str, Any]:
    if as_of_ts is None:
        return {"as_of_ts": None, "age_hours": None, "stale": True, "future_drift_minutes": None}
    if isinstance(as_of_ts, str):
        try:
            as_of_ts = datetime.fromisoformat(as_of_ts.replace("Z", "+00:00"))
        except ValueError:
            return {"as_of_ts": as_of_ts, "age_hours": None, "stale": True, "future_drift_minutes": None}
    if not isinstance(as_of_ts, datetime):
        return {"as_of_ts": json_safe(as_of_ts), "age_hours": None, "stale": True, "future_drift_minutes": None}
    if as_of_ts.tzinfo is None:
        as_of_ts = as_of_ts.replace(tzinfo=timezone.utc)
    now = datetime.now(timezone.utc)
    age_hours = (now - as_of_ts).total_seconds() / 3600.0
    future_minutes = max(0.0, (as_of_ts - now).total_seconds() / 60.0)
    return {
        "as_of_ts": as_of_ts.isoformat(),
        "age_hours": round(age_hours, 4),
        "stale": age_hours > 24.0,
        "future_drift_minutes": round(future_minutes, 3),
    }


def _labels_row(row: dict[str, Any] | None) -> dict[str, Any]:
    if not row:
        return {"data_origin": config.AMBIENT_ORIGIN, "evidence_label": config.AMBIENT_LABEL,
                "as_of_ts": None, "stale": True, "freshness": _freshness(None)}
    origin = row.get("data_origin") or config.AMBIENT_ORIGIN
    label = row.get("evidence_label") or config.AMBIENT_LABEL
    fresh = _freshness(row.get("as_of_ts"))
    return {
        "data_origin": origin,
        "evidence_label": label,
        "as_of_ts": fresh["as_of_ts"],
        "stale": fresh["stale"],
        "freshness": fresh,
    }


def latest_stat_date() -> str | None:
    rows = dbmod.mart_pool.query("SELECT max(stat_date) AS d FROM risk_mart.ads_portfolio_risk_d")
    if not rows or rows[0].get("d") is None:
        return None
    d = rows[0]["d"]
    return d.isoformat() if isinstance(d, date) else str(d)


def _resolve_stat_date(stat_date: str | None) -> str:
    parsed = _parse_date(stat_date)
    if parsed:
        return parsed
    latest = latest_stat_date()
    if not latest:
        raise NotFound("no published stat_date in risk_mart")
    return latest


def _best_effort_quality_banner() -> dict[str, Any]:
    try:
        rows = dbmod.gov_pool.query(
            """
            SELECT batch_id, quality_status, status, failed_rule_ids, started_at, finished_at
            FROM public.gov_etl_runs
            WHERE batch_id = (SELECT batch_id FROM public.gov_quality_results
                              WHERE batch_id NOT LIKE 'DRILL-%'
                              ORDER BY checked_at DESC LIMIT 1)
              AND job_name = 'quality_gate'
            ORDER BY started_at DESC LIMIT 1
            """
        )
        if not rows:
            return {"quality_status": "UNKNOWN", "failed_rule_ids": [], "degraded": False}
        r = rows[0]
        failed = r.get("failed_rule_ids") or []
        if isinstance(failed, str):
            try:
                failed = json.loads(failed)
            except Exception:  # noqa: BLE001
                failed = [failed]
        qs = r.get("quality_status") or "UNKNOWN"
        return {
            "batch_id": r.get("batch_id"),
            "quality_status": qs,
            "degraded": qs in ("WARN", "BLOCKED"),
            "failed_rule_ids": failed,
        }
    except Exception:  # noqa: BLE001 - banner is best effort; never break overview
        return {"quality_status": "UNKNOWN", "failed_rule_ids": [], "degraded": False}


def get_overview(stat_date: str | None = None) -> dict[str, Any]:
    resolved = _resolve_stat_date(stat_date)
    cols = ", ".join(
        ["stat_date", "data_origin", "evidence_label", "apply_cnt", "default_cnt",
         "default_rate", "avg_credit_amt", "cash_loan_rate", "annuity_income_ratio",
         "bureau_active_per_client", "bureau_overdue_client_rate",
         "instalment_dpd_pos_rate", "instalment_dpd30_rate", "prev_refuse_rate",
         "recon_diff_rate", "bureau_covered_cnt", "due_instalment_cnt",
         "prev_app_cnt", "as_of_ts"]
    )
    rows = dbmod.mart_pool.query(
        f"SELECT {cols} FROM risk_mart.ads_portfolio_risk_d WHERE stat_date = %s LIMIT 1",
        (resolved,),
    )
    if not rows:
        raise NotFound(f"no portfolio risk row for stat_date={resolved}")
    row = rows[0]
    metrics_out: list[dict[str, Any]] = []
    metric_map: dict[str, Any] = {}
    for m in METRICS:
        val = json_safe(row.get(m.code))
        metrics_out.append({
            "metric_id": m.metric_id,
            "code": m.code,
            "name": m.name,
            "unit": m.unit,
            "value_type": m.value_type,
            "value": val,
            "table": f"risk_mart.{m.table}",
            "segment_supported": m.segment_supported,
        })
        metric_map[m.code] = val
    labels = _labels_row(row)
    return {
        "service": "fin-api",
        "version": "1.0.0-t6",
        "stat_date": resolved,
        "row": json_safe(row),
        "metrics": metrics_out,
        "metric_map": metric_map,
        "metric_refs": [m.metric_id for m in METRICS],
        "quality_banner": _best_effort_quality_banner(),
        **labels,
    }


def get_segments(stat_date: str | None = None, segment_type: str | None = None) -> dict[str, Any]:
    if segment_type is not None and segment_type != "":
        if segment_type not in ALLOWED_SEGMENT_TYPES:
            raise QueryInputError(f"segment_type must be one of {list(ALLOWED_SEGMENT_TYPES)}")
    else:
        segment_type = None
    resolved = _resolve_stat_date(stat_date)
    base_sql = (
        "SELECT stat_date, segment_type, segment_value, data_origin, evidence_label, "
        "apply_cnt, default_cnt, default_rate, avg_credit_amt, cash_loan_rate, "
        "annuity_income_ratio, bureau_active_per_client, bureau_overdue_client_rate, "
        "instalment_dpd_pos_rate, instalment_dpd30_rate, prev_refuse_rate, "
        "bureau_covered_cnt, due_instalment_cnt, prev_app_cnt, as_of_ts "
        "FROM risk_mart.dws_risk_segment_d WHERE stat_date = %s"
    )
    params: list[Any] = [resolved]
    if segment_type:
        base_sql += " AND segment_type = %s"
        params.append(segment_type)
    base_sql += " ORDER BY apply_cnt DESC, segment_value ASC LIMIT %s"
    params.append(MAX_ROWS)
    rows = dbmod.mart_pool.query(base_sql, tuple(params))
    rows_out = [json_safe(r) for r in rows]
    labels = _labels_row(rows[0] if rows else None)
    min_apply = min((int(r["apply_cnt"]) for r in rows), default=None)
    dimensions = sorted({r["segment_type"] for r in rows})
    return {
        "service": "fin-api",
        "stat_date": resolved,
        "segment_type": segment_type,
        "available_segment_types": list(ALLOWED_SEGMENT_TYPES),
        "controlled_segment_values": {k: list(v) for k, v in ALLOWED_SEGMENTS.items()},
        "rows": rows_out,
        "count": len(rows_out),
        "summary": {
            "dimensions_present": dimensions,
            "min_apply_cnt": min_apply,
            "small_sample_threshold": 50,
            "small_sample_suppressed": len([r for r in rows if int(r["apply_cnt"]) < 50]),
        },
        "metric_refs": [m.metric_id for m in METRICS if m.segment_supported],
        "unsupported_metrics": ["METRIC-012"],
        "note": "METRIC-012 recon_diff_rate 仅用于组合/对账语义，不支持按受控分群拆分；apply_cnt<50 的桶应被质量门禁阻断。",
        **labels,
    }


def get_reconciliation(stat_date: str | None = None) -> dict[str, Any]:
    resolved = _resolve_stat_date(stat_date)
    rows = dbmod.mart_pool.query(
        """
        SELECT stat_date, source_system, recon_rule_code, source_cnt, target_cnt,
               cnt_diff, source_amt, target_amt, amt_diff, recon_status, data_origin,
               evidence_label, as_of_ts
        FROM risk_mart.ads_recon_check_d
        WHERE stat_date = %s
        ORDER BY source_system, recon_rule_code
        LIMIT 200
        """,
        (resolved,),
    )
    rows_out = [json_safe(r) for r in rows]
    labels = _labels_row(rows[0] if rows else None)
    status_counts = Counter(str(r["recon_status"]) for r in rows)
    row_cnt_source = Decimal("0")
    row_cnt_diff = Decimal("0")
    for r in rows:
        if r["recon_rule_code"] == "RECON-ROW-CNT":
            row_cnt_source += Decimal(str(r["source_cnt"] or 0))
            row_cnt_diff += abs(Decimal(str(r["cnt_diff"] or 0)))
    recon_diff_rate = float(row_cnt_diff / row_cnt_source) if row_cnt_source != 0 else 0.0
    return {
        "service": "fin-api",
        "stat_date": resolved,
        "rows": rows_out,
        "count": len(rows_out),
        "summary": {
            "row_count": len(rows_out),
            "pass_count": status_counts.get("PASS", 0),
            "warn_count": status_counts.get("WARN", 0),
            "fail_count": status_counts.get("FAIL", 0),
            "all_pass": bool(rows) and all(r["recon_status"] == "PASS" for r in rows),
            "recon_diff_rate": recon_diff_rate,
            "recon_diff_rule": "SUM(ABS(cnt_diff)) / NULLIF(SUM(source_cnt),0) over RECON-ROW-CNT",
            "source_systems": list(ALLOWED_RECON_SYSTEMS),
            "recon_rule_codes": list(ALLOWED_RECON_RULES),
            "allowed_status": list(ALLOWED_RECON_STATUS),
        },
        "metric_refs": ["METRIC-012"],
        **labels,
    }


def get_runs(limit: int = 20, include_drills: bool = False) -> dict[str, Any]:
    try:
        limit_int = int(limit)
    except (TypeError, ValueError) as exc:
        raise QueryInputError("limit must be an integer") from exc
    limit_int = max(1, min(limit_int, 200))
    # psycopg3 treats % as a placeholder marker whenever params are supplied;
    # escape LIKE wildcard as %% in the parameterized query.
    where = "" if include_drills else "WHERE batch_id NOT LIKE 'DRILL-%%'"
    rows = dbmod.gov_pool.query(
        f"""
        SELECT run_id::text AS run_id, batch_id, job_name, data_origin, evidence_label,
               status, exit_code, rows_read, rows_written, source_watermark, target_watermark,
               quality_status, failed_rule_ids, started_at, finished_at, last_heartbeat_at,
               error_summary
        FROM public.gov_etl_runs
        {where}
        ORDER BY started_at DESC NULLS LAST
        LIMIT %s
        """,
        (limit_int,),
    )
    rows_out: list[dict[str, Any]] = []
    for r in rows:
        item = json_safe(r)
        failed = item.get("failed_rule_ids")
        if isinstance(failed, str):
            try:
                failed = json.loads(failed)
            except Exception:  # noqa: BLE001
                failed = [failed]
        item["failed_rule_ids"] = failed or []
        item["is_drill"] = str(item.get("batch_id", "")).startswith("DRILL-")
        rows_out.append(item)
    total_main = dbmod.gov_pool.query(
        "SELECT count(*) AS c FROM public.gov_etl_runs WHERE batch_id NOT LIKE 'DRILL-%'"
    )
    total_drill = dbmod.gov_pool.query(
        "SELECT count(*) AS c FROM public.gov_etl_runs WHERE batch_id LIKE 'DRILL-%'"
    )
    labels = _labels_row({
        "data_origin": rows[0]["data_origin"] if rows else None,
        "evidence_label": rows[0]["evidence_label"] if rows else None,
        "as_of_ts": (rows[0].get("finished_at") or rows[0].get("started_at")) if rows else None,
    }) if rows else dict(_labels_row(None), as_of_ts=None)
    return {
        "service": "fin-api",
        "database": "fin_gov.public.gov_etl_runs",
        "limit": limit_int,
        "include_drills": bool(include_drills),
        "runs": rows_out,
        "count": len(rows_out),
        "summary": {
            "total_main_runs": int(total_main[0]["c"]) if total_main else 0,
            "total_drill_runs": int(total_drill[0]["c"]) if total_drill else 0,
            "by_status": dict(Counter(str(r.get("status")) for r in rows_out)),
            "by_job": dict(Counter(str(r.get("job_name")) for r in rows_out)),
            "quality_blocked_runs": len([r for r in rows_out if r.get("status") == "QUALITY_BLOCKED"]),
            "quality_warn_runs": len([r for r in rows_out if r.get("quality_status") == "WARN"]),
        },
        **labels,
    }


def _latest_quality_batch(include_drills: bool = False) -> str | None:
    where = "" if include_drills else "WHERE batch_id NOT LIKE 'DRILL-%'"
    rows = dbmod.gov_pool.query(
        f"SELECT batch_id FROM public.gov_quality_results {where} "
        "ORDER BY checked_at DESC LIMIT 1"
    )
    return rows[0]["batch_id"] if rows else None


def get_quality(stat_date: str | None = None, limit: int = 100,
                include_drills: bool = False, batch_id: str | None = None) -> dict[str, Any]:
    try:
        limit_int = int(limit)
    except (TypeError, ValueError) as exc:
        raise QueryInputError("limit must be an integer") from exc
    limit_int = max(1, min(limit_int, 500))
    if stat_date is not None and stat_date != "":
        _parse_date(stat_date)
    batch = batch_id or _latest_quality_batch(include_drills)
    if not batch:
        raise NotFound("no quality results in gov_quality_results")
    stored = dbmod.gov_pool.query(
        "SELECT count(*) AS c FROM public.gov_quality_results WHERE batch_id = %s", (batch,)
    )
    latest_rows = dbmod.gov_pool.query(
        """
        SELECT DISTINCT ON (rule_id)
               result_id::text AS result_id, run_id::text AS run_id, batch_id, rule_id,
               dimension, severity, passed, observed_value, threshold,
               sample_evidence_hash, data_origin, evidence_label, checked_at
        FROM public.gov_quality_results
        WHERE batch_id = %s
        ORDER BY rule_id, checked_at DESC
        LIMIT %s
        """,
        (batch, limit_int),
    )
    results: list[dict[str, Any]] = []
    for r in latest_rows:
        item = json_safe(r)
        obs = item.get("observed_value")
        if isinstance(obs, str):
            try:
                obs = json.loads(obs)
            except Exception:  # noqa: BLE001
                pass
        item["observed_value"] = obs
        results.append(item)
    results.sort(key=lambda x: (x.get("dimension") or "", x.get("rule_id") or ""))
    p0 = [r for r in results if r.get("severity") == "P0"]
    p1 = [r for r in results if r.get("severity") == "P1"]
    p0_failed = [r["rule_id"] for r in p0 if not r.get("passed")]
    p1_warn = [r["rule_id"] for r in p1 if not r.get("passed")]
    quality_status = "BLOCKED" if p0_failed else ("WARN" if p1_warn else "PASS")
    latest_checked = max((r.get("checked_at") for r in results if r.get("checked_at")), default=None)
    labels = _labels_row({
        "data_origin": results[0].get("data_origin") if results else None,
        "evidence_label": results[0].get("evidence_label") if results else None,
        "as_of_ts": latest_checked,
    } if results else None)
    return {
        "service": "fin-api",
        "database": "fin_gov.public.gov_quality_results",
        "batch_id": batch,
        "stat_date": stat_date,
        "include_drills": bool(include_drills),
        "stored_rows_in_batch": int(stored[0]["c"]) if stored else 0,
        "results": results,
        "count": len(results),
        "summary": {
            "quality_status": quality_status,
            "total_rules": len(results),
            "p0_total": len(p0),
            "p0_passed": len([r for r in p0 if r.get("passed")]),
            "p0_failed": len(p0_failed),
            "p1_total": len(p1),
            "p1_warn": len(p1_warn),
            "failed_rule_ids": p0_failed,
            "warn_rule_ids": p1_warn,
            "dimensions": dict(Counter(str(r.get("dimension")) for r in results)),
        },
        **labels,
    }


def _role_config_seconds(raw: Any) -> float | None:
    if raw is None:
        return None
    s = str(raw).strip().lower()
    try:
        if s.endswith("ms"):
            return float(s[:-2]) / 1000.0
        if s.endswith("s"):
            return float(s[:-1])
        if s.endswith("min"):
            return float(s[:-3]) * 60.0
        return float(s) / 1000.0 if s.isdigit() else None
    except ValueError:
        return None


def _sec_004_runtime() -> dict[str, Any]:
    checks: dict[str, Any] = {}
    try:
        role = dbmod.gov_pool.query("SELECT rolsuper, rolcreatedb, rolbypassrls, rolconfig FROM pg_roles WHERE rolname='risk_ro'")[0]
        cfg = {str(x).split("=", 1)[0]: str(x).split("=", 1)[1] for x in (role["rolconfig"] or []) if "=" in str(x)}
        checks["risk_ro_not_super"] = not any([role["rolsuper"], role["rolcreatedb"], role["rolbypassrls"]])
        checks["risk_ro_read_only"] = str(cfg.get("default_transaction_read_only", "off")).lower() in ("on", "true", "1")
        st = _role_config_seconds(cfg.get("statement_timeout"))
        lk = _role_config_seconds(cfg.get("lock_timeout"))
        checks["statement_timeout_le_5s"] = st is not None and st <= 5.0
        checks["lock_timeout_le_2s"] = lk is not None and lk <= 2.0
        grants = dbmod.gov_pool.query(
            "SELECT table_schema, table_name, privilege_type FROM information_schema.role_table_grants WHERE grantee='risk_ro'"
        )
        expected = {("risk_mart", t, "SELECT") for t in WHITELIST_TABLES}
        actual = {(g["table_schema"], g["table_name"], g["privilege_type"]) for g in grants}
        checks["risk_ro_grants_exact"] = actual == expected
        sp = dbmod.gov_pool.query(
            "SELECT has_schema_privilege('risk_ro','risk_mart','USAGE') AS risk_mart, "
            "has_schema_privilege('risk_ro','risk_staging','USAGE') AS risk_staging, "
            "has_schema_privilege('risk_ro','public','USAGE') AS public"
        )[0]
        checks["risk_ro_schema_isolation"] = bool(sp["risk_mart"]) and not bool(sp["risk_staging"]) and not bool(sp["public"])
        # Live DB probes using the low-privilege pool.
        allowed_ok = True
        for t in WHITELIST_TABLES:
            try:
                dbmod.mart_pool.query(f"SELECT 1 FROM risk_mart.{t} LIMIT 1")
            except Exception:  # noqa: BLE001
                allowed_ok = False
        checks["risk_ro_select_whitelist_ok"] = allowed_ok
        forbidden_blocked = True
        for probe_sql in (
            "SELECT 1 FROM public.gov_etl_runs LIMIT 1",
            "SELECT 1 FROM risk_staging.ads_portfolio_risk_d_stg LIMIT 1",
        ):
            try:
                dbmod.mart_pool.query(probe_sql)
                forbidden_blocked = False
            except Exception:  # noqa: BLE001
                pass
        checks["risk_ro_forbidden_select_rejected"] = forbidden_blocked
        write_blocked = True
        for probe_sql in (
            "UPDATE risk_mart.ads_portfolio_risk_d SET apply_cnt = apply_cnt WHERE stat_date = '1900-01-01'",
            "DELETE FROM risk_mart.ads_portfolio_risk_d WHERE stat_date = '1900-01-01'",
        ):
            try:
                dbmod.mart_pool.query(probe_sql)
                write_blocked = False
            except Exception:  # noqa: BLE001
                pass
        checks["risk_ro_write_rejected"] = write_blocked
    except Exception as exc:  # noqa: BLE001
        checks["db_probe_error"] = type(exc).__name__
        checks.setdefault("risk_ro_not_super", False)

    positive = validate_sql(
        "SELECT stat_date, apply_cnt, default_rate FROM risk_mart.ads_portfolio_risk_d LIMIT 10"
    )
    negative = validate_sql("SELECT pg_sleep(1) FROM risk_mart.ads_portfolio_risk_d")
    checks["ast_positive_allowed"] = bool(positive.allowed and positive.limit_value and positive.limit_value <= 500)
    checks["ast_negative_rejected"] = not negative.allowed
    checks["llm_timeout_le_8s"] = config.LLM_TIMEOUT_SECONDS <= 8.0
    checks["rag_limited_sources"] = all(
        p in config.ALLOWED_DOCS for p in ("docs/bank_risk_metrics.md", "docs/risk_anomaly_cases.md", "docs/data_governance_rules.md")
    )
    checks["rag_sources_mounted"] = config.docs_available()
    try:
        st = json.loads((config.CHROMA_DIR / "rag_index.json").read_text(encoding="utf-8"))
        checks["rag_index_built"] = bool(st.get("chunks"))
    except Exception:  # noqa: BLE001
        checks["rag_index_built"] = False

    closed = all(checks.values())
    return {
        "rule_id": "GOV-SEC-004",
        "status": "CLOSED" if closed else "OPEN",
        "closed": closed,
        "checks": checks,
        "failed_checks": [k for k, v in checks.items() if not v],
        "components": {
            "ast_guard": "api-service/app/ast_guard.py",
            "text2sql": "api-service/app/text2sql.py",
            "rag": "api-service/app/rag.py",
            "llm_circuit_breaker": "api-service/app/llm.py",
            "security_suite": "api-service/tests/test_text2sql_security.py",
        },
        "llm_timeout_seconds": config.LLM_TIMEOUT_SECONDS,
        "pg_statement_timeout_ms": config.DB_STATEMENT_TIMEOUT_MS,
    }


def get_governance_status(stat_date: str | None = None) -> dict[str, Any]:
    if stat_date is not None and stat_date != "":
        _parse_date(stat_date)
    quality = get_quality(stat_date, include_drills=False)
    runs = get_runs(limit=10, include_drills=False)
    latest_run = next((r for r in runs["runs"] if r.get("job_name") == "run_pipeline"), runs["runs"][0] if runs["runs"] else None)
    quality_gate_run = next((r for r in runs["runs"] if r.get("job_name") == "quality_gate"), None)
    publish_run = next((r for r in runs["runs"] if r.get("job_name") == "publish_pg"), None)
    sec_004 = _sec_004_runtime()
    labels = _labels_row(quality["results"][0] if quality["results"] else None)
    return {
        "service": "fin-api",
        "stat_date": stat_date or latest_stat_date(),
        "databases": {
            "mart_pool": "risk_mart (role=risk_ro, read-only, statement_timeout=5s)",
            "gov_pool": "fin_gov.public governance metadata (physically separate pool)",
        },
        "quality_status": quality["summary"]["quality_status"],
        "quality_summary": quality["summary"],
        "quality_batch_id": quality["batch_id"],
        "latest_run": latest_run,
        "quality_gate_run": quality_gate_run,
        "publish_run": publish_run,
        "runs_summary": runs["summary"],
        "gov_sec_004": sec_004,
        "data_origin": labels["data_origin"],
        "evidence_label": labels["evidence_label"],
        "as_of_ts": labels["as_of_ts"],
        "stale": labels["stale"],
        "freshness": labels["freshness"],
    }