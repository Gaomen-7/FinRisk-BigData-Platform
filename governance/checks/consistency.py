"""Dimension 3: CONSISTENCY (GOV-CON-001..004)."""
from __future__ import annotations

from decimal import Decimal

from governance.checks._util import decimal_sum, parse_iso, py_list
from governance.model import RuleResult, make_result

DIM = "CONSISTENCY"


def check_con_001(ctx) -> RuleResult:
    """GOV-CON-001: zero unexplained orphan foreign keys across DWD tables."""
    app = ctx.read_dwd("dwd_application", columns=["sk_id_curr"])
    prev = ctx.read_dwd("dwd_previous_application", columns=["sk_id_curr", "sk_id_prev"])
    bureau = ctx.read_dwd("dwd_bureau", columns=["sk_id_curr"])
    inst = ctx.read_dwd("dwd_installments_payments", columns=["sk_id_curr", "sk_id_prev"])

    app_keys = set(py_list(app, "sk_id_curr"))
    prev_keys = set(py_list(prev, "sk_id_prev"))

    def _not_in(keys, allowed):
        return sum(1 for k in keys if k not in allowed)

    orphans = {
        "bureau_to_application": _not_in(py_list(bureau, "sk_id_curr"), app_keys),
        "previous_to_application": _not_in(py_list(prev, "sk_id_curr"), app_keys),
        "installments_to_application": _not_in(py_list(inst, "sk_id_curr"), app_keys),
        "installments_to_previous": _not_in(py_list(inst, "sk_id_prev"), prev_keys),
    }
    declared_exclusions = 0
    installments_to_previous = orphans["installments_to_previous"]
    if ctx.data_origin == "KAGGLE_HOME_CREDIT":
        landing = ctx.read_manifest(ctx.landing_dir())
        rq = (landing.get("real_data_quality") or {}).get("installments_orphan_sk_id_prev", {})
        declared_exclusions = int(rq.get("declared_exclusion_for_gov_con_001", 0) or 0)
    # Every other orphan dimension must be zero. The only allowed real-data
    # pre-existing orphan class is installments->previous, and only up to the
    # count transparently declared in the landing manifest (raw slice count).
    unexplained = (
        orphans["bureau_to_application"]
        + orphans["previous_to_application"]
        + orphans["installments_to_application"]
        + max(0, installments_to_previous - declared_exclusions)
    )
    observed = {
        "orphans": orphans,
        "unexplained_orphans": unexplained,
        "declared_exclusions": declared_exclusions,
        "declared_exclusion_scope": "installments_to_previous (real Home Credit pre-existing orphan rows)"
                                   if declared_exclusions else "",
        "declared_exclusion_utilized": min(installments_to_previous, declared_exclusions),
        "dwd_installments_to_previous": installments_to_previous,
    }
    return make_result("GOV-CON-001", DIM, "P0", unexplained == 0, observed,
                       "unexplained_orphans=0 (declared real-data installments_to_previous exclusion allowed only in KAGGLE_HOME_CREDIT mode)")


def check_con_002(ctx) -> RuleResult:
    """GOV-CON-002: row-count identities MSSQL->ODS, DWD->ADS, segment suppression identity."""
    landing = ctx.read_manifest(ctx.landing_dir())
    source_rows = {t: int(m["rows"]) for t, m in landing.get("tables", {}).items()}
    mssql_to_raw = {}
    for t in ("application", "bureau", "previous_application", "installments_payments"):
        m = ctx.read_manifest(ctx.ods_dir(t))
        ods_rows = int(m["rows"])
        mssql_to_raw[t] = {"source_rows": source_rows.get(t), "ods_rows": ods_rows,
                           "diff": None if t not in source_rows else abs(source_rows[t] - ods_rows)}

    dwd_rows = ctx.row_count_dir(ctx.dwd_dir("dwd_application"))
    stg = ctx.stg("ads_portfolio_risk_d")
    port = ctx.pg_one(f"SELECT apply_cnt FROM {stg} WHERE batch_id=%s AND stat_date=%s", (ctx.batch_id, ctx.stat_date))
    ads_apply_cnt = int(port["apply_cnt"])
    dwd_to_ads = {"dwd_application_rows": dwd_rows, "ads_apply_cnt": ads_apply_cnt,
                  "diff": abs(dwd_rows - ads_apply_cnt)}

    suppressed: dict[str, int] = {}
    audit_dir = ctx.audit_dir()
    audit_files = sorted(audit_dir.glob("*.parquet"))
    if audit_files:
        import pyarrow.parquet as pq
        if pq.ParquetFile(str(audit_files[0])).metadata.num_rows > 0:
            atab = ctx.read_parquet_dir(audit_dir, columns=["segment_type", "apply_cnt", "action"])
            for st, cnt, action in zip(py_list(atab, "segment_type"), py_list(atab, "apply_cnt"),
                                       py_list(atab, "action")):
                if str(action).lower() in ("suppress", "suppressed", "drop", "dropped"):
                    suppressed[st] = suppressed.get(st, 0) + int(cnt)

    seg_stg = ctx.stg("dws_risk_segment_d")
    rows = ctx.pg_rows(
        f"SELECT segment_type, SUM(apply_cnt) AS apply_cnt FROM {seg_stg} "
        f"WHERE batch_id=%s AND stat_date=%s GROUP BY segment_type ORDER BY segment_type",
        (ctx.batch_id, ctx.stat_date))
    pub = {r["segment_type"]: int(r["apply_cnt"]) for r in rows}
    dims = sorted(set(pub) | set(suppressed) | {"AGE_BAND", "INCOME_BAND", "EDUCATION", "REGION_RATING"})
    seg_identity = {}
    for dim in dims:
        p_cnt = pub.get(dim, 0)
        s_cnt = suppressed.get(dim, 0)
        seg_identity[dim] = {"ads_apply_cnt": ads_apply_cnt, "segment_apply_cnt": p_cnt,
                             "suppressed_apply_cnt": s_cnt,
                             "diff": abs(p_cnt + s_cnt - ads_apply_cnt)}

    violations = 0
    violations += sum(1 for v in mssql_to_raw.values() if v["diff"] != 0)
    violations += 1 if dwd_to_ads["diff"] != 0 else 0
    violations += sum(1 for v in seg_identity.values() if v["diff"] != 0)
    observed = {"mssql_to_raw": mssql_to_raw, "dwd_to_ads": dwd_to_ads,
                "segment_suppression_identity": seg_identity, "violations": violations}
    return make_result("GOV-CON-002", DIM, "P0", violations == 0, observed,
                       "row_cnt_diff=0; segment SUM(apply_cnt)+suppressed=ads.apply_cnt per dimension")


def check_con_003(ctx) -> RuleResult:
    """GOV-CON-003: AMT_CREDIT totals consistent across source manifest -> ODS -> DWD -> ADS."""
    landing = ctx.read_manifest(ctx.landing_dir())
    src = Decimal(str(landing["tables"]["application"]["amount_sums"]["AMT_CREDIT"]))
    ods_manifest = ctx.read_manifest(ctx.ods_dir("application"))
    ods_amt = Decimal(str(ods_manifest["amount_sums"]["AMT_CREDIT"]))
    dwd_tab = ctx.read_dwd("dwd_application", columns=["amt_credit"])
    dwd_amt = decimal_sum(dwd_tab, "amt_credit")
    recon = ctx.stg("ads_recon_check_d")
    row = ctx.pg_one(
        f"SELECT source_amt, target_amt, amt_diff FROM {recon} WHERE batch_id=%s AND stat_date=%s "
        f"AND source_system='DWD_TO_ADS' AND recon_rule_code='RECON-AMT-CREDIT'", (ctx.batch_id, ctx.stat_date))
    ads_target = Decimal(str(row["target_amt"]))
    ads_diff_field = Decimal(str(row["amt_diff"]))
    diffs = {
        "ods_minus_source": abs(ods_amt - src),
        "dwd_minus_source": abs(dwd_amt - src),
        "ads_minus_source": abs(ads_target - src),
        "ads_self_amt_diff": abs(ads_diff_field),
    }
    # Main application has no dedup exclusions: amount identity must hold within 0.01.
    tol = Decimal("0.01")
    relative_reference = src.copy_abs() * Decimal("0.000001")
    violated = sorted(k for k, v in diffs.items() if v > tol)
    observed = {
        "source_amt_sum": str(src), "ods_amt_sum": str(ods_amt), "dwd_amt_sum": str(dwd_amt),
        "ads_target_amt": str(ads_target), "ads_amt_diff_field": str(ads_diff_field),
        "diffs": {k: str(v) for k, v in diffs.items()},
        "tolerance_abs": str(tol),
        "relative_tolerance_reference": str(relative_reference),
        "violated_layers": violated,
    }
    return make_result("GOV-CON-003", DIM, "P0", not violated, observed,
                       "amt_diff_abs<=0.01 (main application without dedup exclusion); "
                       "general doc floor max(0.01, 1e-6*source_amt)")


def check_con_004(ctx) -> RuleResult:
    """GOV-CON-004: internal identities in staging portfolio/segment/recon tables."""
    p, s, r = ctx.stg("ads_portfolio_risk_d"), ctx.stg("dws_risk_segment_d"), ctx.stg("ads_recon_check_d")
    row = ctx.pg_one(
        f"""
        WITH u AS (
            SELECT default_cnt, apply_cnt, default_rate, bureau_covered_cnt, annuity_income_ratio,
                   bureau_overdue_client_rate, instalment_dpd30_rate, instalment_dpd_pos_rate
            FROM {p} WHERE batch_id=%s AND stat_date=%s
            UNION ALL
            SELECT default_cnt, apply_cnt, default_rate, bureau_covered_cnt, annuity_income_ratio,
                   bureau_overdue_client_rate, instalment_dpd30_rate, instalment_dpd_pos_rate
            FROM {s} WHERE batch_id=%s AND stat_date=%s
        )
        SELECT
          count(*) FILTER (WHERE apply_cnt > 0 AND ABS(default_rate - default_cnt::numeric / apply_cnt) > 0.000001) AS rate_bad,
          count(*) FILTER (WHERE default_cnt > apply_cnt) AS default_gt_apply,
          count(*) FILTER (WHERE bureau_covered_cnt > apply_cnt) AS covered_gt_apply,
          count(*) FILTER (WHERE instalment_dpd30_rate > instalment_dpd_pos_rate + 0.00000001) AS dpd_order_bad,
          count(*) FILTER (WHERE bureau_covered_cnt > 0 AND bureau_overdue_client_rate IS NULL) AS bureau_rate_null_bad,
          count(*) FILTER (WHERE apply_cnt > 0 AND annuity_income_ratio IS NULL) AS annuity_ratio_null_bad
        FROM u
        """, (ctx.batch_id, ctx.stat_date, ctx.batch_id, ctx.stat_date))
    rec = ctx.pg_one(
        f"""
        SELECT
          count(*) FILTER (WHERE cnt_diff <> source_cnt - target_cnt) AS cnt_diff_mismatch,
          count(*) FILTER (WHERE amt_diff <> source_amt - target_amt) AS amt_diff_mismatch,
          count(*) FILTER (WHERE recon_rule_code='RECON-ROW-CNT' AND cnt_diff <> 0 AND recon_status='PASS') AS rowcnt_bad_status,
          count(*) FILTER (WHERE recon_rule_code='RECON-AMT-CREDIT' AND amt_diff <> 0 AND recon_status='PASS') AS amt_bad_status
        FROM {r} WHERE batch_id=%s AND stat_date=%s
        """, (ctx.batch_id, ctx.stat_date))
    port = ctx.pg_one(
        f"SELECT recon_diff_rate FROM {p} WHERE batch_id=%s AND stat_date=%s", (ctx.batch_id, ctx.stat_date))
    calc = ctx.pg_one(
        f"""SELECT COALESCE(SUM(ABS(cnt_diff)) FILTER (WHERE recon_rule_code='RECON-ROW-CNT' AND source_system IN ('MSSQL_TO_RAW','RAW_TO_DWD','DWD_TO_ADS')),0) AS abs_diff,
                   COALESCE(SUM(source_cnt) FILTER (WHERE recon_rule_code='RECON-ROW-CNT' AND source_system IN ('MSSQL_TO_RAW','RAW_TO_DWD','DWD_TO_ADS')),0) AS src_cnt
            FROM {r} WHERE batch_id=%s AND stat_date=%s""", (ctx.batch_id, ctx.stat_date))
    src_cnt = Decimal(str(calc["src_cnt"]))
    expected_rate = (Decimal(str(calc["abs_diff"])) / src_cnt) if src_cnt != 0 else Decimal("0")
    rate_mismatch = abs(Decimal(str(port["recon_diff_rate"])) - expected_rate) > Decimal("0.00000001")
    violations = (int(row["rate_bad"]) + int(row["default_gt_apply"]) + int(row["covered_gt_apply"]) +
                  int(row["dpd_order_bad"]) + int(row["bureau_rate_null_bad"]) + int(row["annuity_ratio_null_bad"]) +
                  int(rec["cnt_diff_mismatch"]) + int(rec["amt_diff_mismatch"]) +
                  int(rec["rowcnt_bad_status"]) + int(rec["amt_bad_status"]) + (1 if rate_mismatch else 0))
    observed = {
        "portfolio_segment": {k: int(v) for k, v in row.items()},
        "recon": {k: int(v) for k, v in rec.items()},
        "recon_diff_rate": {"stored": str(port["recon_diff_rate"]), "expected": str(expected_rate),
                            "mismatch": bool(rate_mismatch)},
        "violations": violations,
    }
    return make_result("GOV-CON-004", DIM, "P0", violations == 0, observed,
                       "violations=0; rate=pair ratio; diff fields exact; recon status truthful; recon_diff_rate consistent")


CHECKS = [check_con_001, check_con_002, check_con_003, check_con_004]