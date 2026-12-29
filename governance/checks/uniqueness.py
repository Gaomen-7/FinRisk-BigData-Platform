"""Dimension 2: UNIQUENESS (GOV-UNQ-001..004)."""
from __future__ import annotations

from collections import Counter

from governance.checks._util import decode_column, int_numpy, py_list
from governance.model import RuleResult, make_result

DIM = "UNIQUENESS"


def _key_dup(ids: list) -> tuple[int, int]:
    """Return (duplicate_groups, extra_duplicate_rows) for a key column."""
    cnt = Counter(ids)
    dup_groups = sum(1 for v in cnt.values() if v > 1)
    dup_rows = sum(v - 1 for v in cnt.values() if v > 1)
    return dup_groups, dup_rows


def check_unq_001(ctx) -> RuleResult:
    """GOV-UNQ-001: DWD dwd_application.SK_ID_CURR unique."""
    tab = ctx.read_dwd("dwd_application", columns=["sk_id_curr"])
    ids = py_list(tab, "sk_id_curr")
    groups, rows = _key_dup(ids)
    observed = {"table": "dwd_application", "rows": len(ids), "distinct_keys": len(set(ids)),
                "duplicate_groups": groups, "duplicate_rows": rows}
    return make_result("GOV-UNQ-001", DIM, "P0", groups == 0, observed, "duplicate_groups=0")


def check_unq_002(ctx) -> RuleResult:
    """GOV-UNQ-002: bureau.SK_ID_BUREAU and previous_application.SK_ID_PREV unique."""
    bureau = ctx.read_dwd("dwd_bureau", columns=["sk_id_bureau"])
    prev = ctx.read_dwd("dwd_previous_application", columns=["sk_id_prev"])
    b_ids = py_list(bureau, "sk_id_bureau")
    p_ids = py_list(prev, "sk_id_prev")
    bg, br = _key_dup(b_ids)
    pg, pr = _key_dup(p_ids)
    observed = {
        "bureau": {"rows": len(b_ids), "distinct": len(set(b_ids)),
                   "duplicate_groups": bg, "duplicate_rows": br},
        "previous_application": {"rows": len(p_ids), "distinct": len(set(p_ids)),
                                 "duplicate_groups": pg, "duplicate_rows": pr},
    }
    return make_result("GOV-UNQ-002", DIM, "P0", bg == 0 and pg == 0, observed,
                       "duplicate_groups=0 for both tables")


def check_unq_003(ctx) -> RuleResult:
    """GOV-UNQ-003: installment natural-key duplicates and conflict groups in ODS."""
    import pandas as pd
    cols = ["sk_id_prev", "num_instalment_version", "num_instalment_number"]
    dwd = ctx.read_dwd("dwd_installments_payments", columns=cols)
    df = dwd.to_pandas()
    df["num_instalment_version"] = df["num_instalment_version"].astype(float).round().astype(int)
    counts = df.groupby(cols, dropna=False).size()
    dup_groups = int((counts > 1).sum())
    dup_rows = int(counts[counts > 1].sum())
    del df, counts

    ods_cols = cols + ["amt_instalment", "amt_payment", "days_entry_payment"]
    ods = ctx.read_ods("installments_payments", columns=ods_cols)
    odf = ods.to_pandas()
    odf["num_instalment_version"] = odf["num_instalment_version"].astype(float).round().astype(int)
    gcounts = odf.groupby(cols, dropna=False).size()
    dup_keys = gcounts[gcounts > 1].index
    conflict_groups = 0
    if len(dup_keys) > 0:
        dups = odf.set_index(cols).loc[dup_keys].reset_index()
        nun = dups.groupby(cols, dropna=False)[
            ["amt_instalment", "amt_payment", "days_entry_payment"]].nunique(dropna=False)
        conflict_groups = int((nun.max(axis=1) > 1).sum())
    declared_conflict_groups = 0
    if ctx.data_origin == "KAGGLE_HOME_CREDIT":
        landing = ctx.read_manifest(ctx.landing_dir())
        declared_conflict_groups = int(
            (landing.get("real_data_quality") or {})
            .get("installments_natural_key_conflict_groups", 0) or 0)
    unexplained_conflict_groups = max(0, conflict_groups - declared_conflict_groups)
    observed = {"dwd_duplicate_groups": dup_groups, "dwd_duplicate_rows": dup_rows,
                "ods_duplicate_groups": int(len(dup_keys)), "ods_conflict_groups": conflict_groups,
                "declared_real_conflict_groups": declared_conflict_groups,
                "unexplained_conflict_groups": unexplained_conflict_groups,
                "conflict_resolution_audit_table": "not_present_in_T5"}
    passed = dup_groups == 0 and unexplained_conflict_groups == 0
    return make_result("GOV-UNQ-003", DIM, "P0", passed, observed,
                       "dwd_duplicate_groups=0; unexplained_conflict_groups=0 "
                       "(real Home Credit declared ODS natural-key collision groups allowed only when "
                       "declared in landing manifest and resolved by deterministic DWD dedupe)")


def check_unq_004(ctx) -> RuleResult:
    """GOV-UNQ-004: whitelist staging batch/stat_date uniqueness and no concurrent publisher."""
    batch, stat = ctx.batch_id, ctx.stat_date
    p = ctx.stg("ads_portfolio_risk_d")
    s = ctx.stg("dws_risk_segment_d")
    r = ctx.stg("ads_recon_check_d")
    presence = {
        "portfolio": int(ctx.pg_scalar(f"SELECT count(*) FROM {p} WHERE batch_id=%s AND stat_date=%s", (batch, stat))),
        "segment": int(ctx.pg_scalar(f"SELECT count(*) FROM {s} WHERE batch_id=%s AND stat_date=%s", (batch, stat))),
        "recon": int(ctx.pg_scalar(f"SELECT count(*) FROM {r} WHERE batch_id=%s AND stat_date=%s", (batch, stat))),
    }
    dup_portfolio = int(ctx.pg_scalar(
        f"SELECT count(*) FROM (SELECT stat_date FROM {p} WHERE batch_id=%s AND stat_date=%s "
        f"GROUP BY stat_date HAVING count(*) > 1) x", (batch, stat)))
    dup_segment = int(ctx.pg_scalar(
        f"SELECT count(*) FROM (SELECT 1 FROM {s} WHERE batch_id=%s AND stat_date=%s "
        f"GROUP BY stat_date, segment_type, segment_value HAVING count(*) > 1) x", (batch, stat)))
    dup_recon = int(ctx.pg_scalar(
        f"SELECT count(*) FROM (SELECT 1 FROM {r} WHERE batch_id=%s AND stat_date=%s "
        f"GROUP BY stat_date, source_system, recon_rule_code HAVING count(*) > 1) x", (batch, stat)))
    concurrent_journal = int(ctx.pg_scalar(
        "SELECT count(*) FROM public.gov_publish_journal WHERE stat_date=%s AND status='RUNNING' "
        "AND run_id::text <> %s", (stat, ctx.run_id)))
    concurrent_ledger = int(ctx.pg_scalar(
        "SELECT count(*) FROM public.gov_etl_runs WHERE job_name='publish_pg' AND status='RUNNING' "
        "AND batch_id=%s AND run_id::text <> %s", (ctx.ledger_batch_id, ctx.run_id)))
    concurrent = concurrent_journal + concurrent_ledger
    violations = (dup_portfolio + dup_segment + dup_recon + concurrent +
                  sum(1 for v in presence.values() if v <= 0))
    observed = {"staging_rows": presence, "duplicate_groups": {
        "portfolio": dup_portfolio, "segment": dup_segment, "recon": dup_recon},
        "concurrent_publishers": concurrent, "violations": violations}
    return make_result("GOV-UNQ-004", DIM, "P0", violations == 0, observed,
                       "duplicate_groups=0; concurrent_publishers=0; staging rows present")


CHECKS = [check_unq_001, check_unq_002, check_unq_003, check_unq_004]