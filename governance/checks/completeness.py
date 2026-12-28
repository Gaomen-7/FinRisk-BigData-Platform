"""Dimension 1: COMPLETENESS (GOV-COM-001..004)."""
from __future__ import annotations

from collections import defaultdict

from governance.checks._util import CORE_TABLES, decode_column, null_count, py_list, schema_contract_columns
from governance.model import RuleResult, make_result

DIM = "COMPLETENESS"


def check_com_001(ctx) -> RuleResult:
    """GOV-COM-001: four core ODS tables non-zero and equal source_manifest expected rows."""
    landing_manifest = ctx.read_manifest(ctx.landing_dir())
    expected_map = {t: int(meta["rows"]) for t, meta in landing_manifest.get("tables", {}).items()}
    details = {}
    violations = 0
    for t in CORE_TABLES:
        ods_dir = ctx.ods_dir(t)
        actual = ctx.row_count_dir(ods_dir)
        expected = expected_map.get(t)
        detail = {"expected_rows": expected, "ods_rows": actual,
                  "diff": None if expected is None else actual - expected}
        if expected is None or expected <= 0 or actual <= 0 or actual != expected:
            violations += 1
        details[t] = detail
    observed = {"tables": details, "violations": violations}
    return make_result("GOV-COM-001", DIM, "P0", violations == 0, observed,
                       "od_source_row_diff=0; all four tables non-empty for main batch")


def check_com_002(ctx) -> RuleResult:
    """GOV-COM-002: null business-key rows on ODS/DWD four tables must be 0."""
    key_cols = {
        "application": ["sk_id_curr"],
        "bureau": ["sk_id_bureau", "sk_id_curr"],
        "previous_application": ["sk_id_prev", "sk_id_curr"],
        "installments_payments": ["sk_id_prev", "sk_id_curr", "num_instalment_number"],
    }
    per_table = {}
    total = 0
    for t, cols in key_cols.items():
        entry = {}
        for layer in ("ods", "dwd"):
            table = ctx.read_ods(t, columns=cols) if layer == "ods" else ctx.read_dwd(f"dwd_{t}", columns=cols)
            n = 0
            for c in cols:
                n += null_count(table, c)
            entry[layer] = n
            total += n
        per_table[t] = entry
    observed = {"tables": per_table, "null_key_rows": total}
    return make_result("GOV-COM-002", DIM, "P0", total == 0, observed, "null_key_rows=0")


def check_com_003(ctx) -> RuleResult:
    """GOV-COM-003: missing-rate thresholds on application label fields and previous contract status."""
    app = ctx.read_ods("application", columns=["target", "amt_credit", "amt_income_total", "amt_annuity"])
    prev = ctx.read_ods("previous_application", columns=["name_contract_status"])
    n_app, n_prev = app.num_rows, prev.num_rows
    rates = {
        "target": null_count(app, "target") / n_app if n_app else 1.0,
        "amt_credit": null_count(app, "amt_credit") / n_app if n_app else 1.0,
        "amt_income_total": null_count(app, "amt_income_total") / n_app if n_app else 1.0,
        "amt_annuity": null_count(app, "amt_annuity") / n_app if n_app else 1.0,
        "name_contract_status": null_count(prev, "name_contract_status") / n_prev if n_prev else 1.0,
    }
    thresholds = {"target": 0.0, "amt_credit": 0.0, "amt_income_total": 0.001,
                  "amt_annuity": 0.02, "name_contract_status": 0.001}
    failed = {k: rates[k] for k, lim in thresholds.items() if rates[k] > lim}
    observed = {"rows": {"application": n_app, "previous_application": n_prev},
                "missing_rates": {k: round(v, 6) for k, v in rates.items()},
                "thresholds": thresholds, "violations": sorted(failed)}
    return make_result("GOV-COM-003", DIM, "P0", not failed, observed,
                       "missing_rate<=thresholds(target=0, amt_credit=0, amt_income_total=0.001, "
                       "amt_annuity=0.02, name_contract_status=0.001)")


def check_com_004(ctx) -> RuleResult:
    """GOV-COM-004: ODS _SUCCESS + manifest + schema contract + metadata labels + ingest ledger SUCCEEDED."""
    contract = schema_contract_columns()
    expected_origin = "SYNTHETIC_HOME_CREDIT_SEED42"
    expected_label = "模拟"
    details = {}
    violations = 0
    for t in CORE_TABLES:
        d = ctx.ods_dir(t)
        entry = {"dir_exists": d.is_dir(), "success_marker": ctx.has_success(d),
                 "manifest_exists": (d / "manifest.json").is_file()}
        if not (entry["dir_exists"] and entry["success_marker"] and entry["manifest_exists"]):
            violations += 1
            details[t] = entry
            continue
        manifest = ctx.read_manifest(d)
        import pyarrow.parquet as pq
        pq_files = sorted(d.glob("*.parquet"))
        if not pq_files:
            violations += 1
            entry["missing_parquet"] = True
            details[t] = entry
            continue
        schema_names = list(pq.ParquetFile(str(pq_files[0])).schema_arrow.names)
        actual_cols = [c.lower() for c in schema_names]
        table = ctx.read_parquet_dir(d, columns=["batch_id", "data_origin", "evidence_label"])
        contract_cols = contract.get(t, [])
        missing = sorted(set(contract_cols) - set(actual_cols))
        declared_missing = sorted(set(c.lower() for c in manifest.get("contract_columns", [])) - set(actual_cols))
        entry.update({
            "rows": table.num_rows,
            "contract_columns": len(contract_cols),
            "physical_columns": len(actual_cols),
            "missing_contract_columns": missing,
            "manifest_declared_missing": declared_missing,
            "manifest_rows": manifest.get("rows"),
            "manifest_origin": manifest.get("data_origin"),
            "manifest_label": manifest.get("evidence_label"),
        })
        for meta_col in ("batch_id", "data_origin", "evidence_label"):
            if meta_col not in table.column_names:
                entry[f"{meta_col}_null_rows"] = table.num_rows
                continue
            col = decode_column(table, meta_col)
            n_null = int(col.null_count)
            vals = set(str(v) for v in col.to_pylist() if v is not None)
            n_empty = sum(1 for v in py_list(table, meta_col) if v is None or str(v).strip() == "")
            entry[f"{meta_col}_null_rows"] = n_null
            entry[f"{meta_col}_empty_rows"] = n_empty
            entry[f"{meta_col}_distinct"] = sorted(vals)[:5]
            if n_null or n_empty:
                violations += 1
            if meta_col == "data_origin" and vals and vals != {expected_origin}:
                violations += 1
            if meta_col == "evidence_label" and vals and vals != {expected_label}:
                violations += 1
        if missing or declared_missing or manifest.get("rows") != table.num_rows:
            violations += 1
        if manifest.get("data_origin") != expected_origin or manifest.get("evidence_label") != expected_label:
            violations += 1
        details[t] = entry
        del table
    ledger_ok = int(ctx.pg_scalar(
        "SELECT count(*) FROM public.gov_etl_runs WHERE job_name='seatunnel_ingest' "
        "AND status='SUCCEEDED' AND batch_id=%s", (ctx.batch_id,)) or 0)
    if ledger_ok <= 0:
        violations += 1
    observed = {"tables": details, "seatunnel_succeeded_runs": ledger_ok, "violations": violations}
    return make_result("GOV-COM-004", DIM, "P0", violations == 0, observed,
                       "violations=0; _SUCCESS+manifest+schema_contract+metadata_100%_non_null+ingest_SUCCEEDED")


CHECKS = [check_com_001, check_com_002, check_com_003, check_com_004]