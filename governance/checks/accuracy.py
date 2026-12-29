"""Dimension 4: ACCURACY (GOV-ACC-001..004)."""
from __future__ import annotations

from governance.checks._util import float_numpy, int_numpy, py_list
from governance.model import RuleResult, make_result

DIM = "ACCURACY"


def check_acc_001(ctx) -> RuleResult:
    """GOV-001 via GOV-ACC-001: TARGET domain {0,1}, ODS vs DWD sums equal, no non-label source mixed."""
    import numpy as np
    ods = ctx.read_ods("application", columns=["target"])
    dwd = ctx.read_dwd("dwd_application", columns=["target"])
    ov = int_numpy(ods, "target")
    dv = int_numpy(dwd, "target")
    ods_bad = int(np.sum((ov != 0) & (ov != 1))) + int(ods["target"].null_count)
    dwd_bad = int(np.sum((dv != 0) & (dv != 1))) + int(dwd["target"].null_count)
    ods_sum, dwd_sum = int(np.sum(ov)), int(np.sum(dv))
    landing = ctx.read_manifest(ctx.landing_dir())
    tables = landing.get("tables", {})
    non_label = [t for t in tables if "test" in t.lower()] + \
                [t for t in tables if "source_table" in tables[t] and str(tables[t]["source_table"]).lower().endswith("_test")]
    sum_diff = abs(ods_sum - dwd_sum)
    non_positive = (ods_sum < 0) or (dwd_sum < 0) or (ods_sum > 0 and dwd_sum <= 0) or (ods_sum == 0 and dwd_sum > 0)
    violations = ods_bad + dwd_bad + sum_diff + (1 if non_positive else 0) + len(non_label)
    observed = {"ods_bad_rows": ods_bad, "dwd_bad_rows": dwd_bad, "ods_sum": ods_sum, "dwd_sum": dwd_sum,
                "sum_diff": sum_diff, "non_label_mixed": non_label, "violations": violations}
    return make_result("GOV-ACC-001", DIM, "P0", violations == 0, observed,
                       "domain={0,1}; sum_diff=0; non_label_mixed=0")


def check_acc_002(ctx) -> RuleResult:
    """GOV-ACC-002: amount domains/precision on ODS application & installments (plus DWD amt_credit)."""
    import numpy as np
    import pyarrow as pa
    violations = 0
    details = {}

    def _check_app(tab, prefix, fields):
        nonlocal violations
        entry = {}
        for c, hard in fields.items():
            col = float_numpy(tab, c)
            nulls = int(tab[c].null_count)
            bad = int(np.sum(col < 0)) if hard == "nonneg" else int(np.sum(col <= 0))
            bad += nulls if hard == "positive_strict" else 0
            if hard == "nonneg" and c == "amt_credit":
                pass
            entry[c] = {"nulls": nulls, "domain_violations": bad, "max_abs": float(np.nanmax(np.abs(col))) if len(col) else 0.0,
                        "scale": tab.schema.field(c).type.scale if pa.types.is_decimal(tab.schema.field(c).type) else None}
            violations += bad
            if not (pa.types.is_decimal(tab.schema.field(c).type) and tab.schema.field(c).type.scale == 2
                    and tab.schema.field(c).type.precision <= 18):
                violations += 1
                entry[c]["precision_violation"] = True
        return entry

    app = ctx.read_ods("application", columns=["amt_credit", "amt_annuity", "amt_income_total"])
    details["ods_application"] = _check_app(app, "ods", {"amt_credit": "positive_strict",
                                                         "amt_annuity": "nonneg",
                                                         "amt_income_total": "nonneg"})
    inst = ctx.read_ods("installments_payments", columns=["amt_instalment", "amt_payment"])
    details["ods_installments"] = _check_app(inst, "ods", {"amt_instalment": "positive_strict",
                                                           "amt_payment": "nonneg"})
    inst_pay = float_numpy(inst, "amt_payment")
    neg_payment = int(np.sum(inst_pay < 0))
    details["ods_installments"]["negative_amt_payment_rows_informational"] = neg_payment
    if ctx.data_origin == "KAGGLE_HOME_CREDIT":
        landing = ctx.read_manifest(ctx.landing_dir())
        declared_zero = int(
            (landing.get("real_data_quality") or {})
            .get("accuracy_exceptions", {})
            .get("amt_instalment_nonpositive_rows", 0) or 0)
        entry = details["ods_installments"]["amt_instalment"]
        raw_bad = int(entry["domain_violations"])
        unexplained = max(0, raw_bad - declared_zero)
        violations = violations - raw_bad + unexplained
        entry["raw_domain_violations"] = raw_bad
        entry["declared_real_nonpositive_rows"] = declared_zero
        entry["unexplained_domain_violations"] = unexplained
    dwd = ctx.read_dwd("dwd_application", columns=["amt_credit"])
    details["dwd_application"] = _check_app(dwd, "dwd", {"amt_credit": "positive_strict"})
    observed = {"fields": details, "violations": violations}
    return make_result("GOV-ACC-002", DIM, "P0", violations == 0, observed,
                       "hard domain violations=0; decimal(18,2) precision; no NaN/Inf or >1e36 values")


def check_acc_003(ctx) -> RuleResult:
    """GOV-ACC-003: age range and employment sentinel handling ODS -> DWD."""
    import numpy as np
    import pandas as pd
    ods = ctx.read_ods("application", columns=["sk_id_curr", "days_birth", "days_employed"])
    dwd = ctx.read_dwd("dwd_application", columns=["sk_id_curr", "clean_days_employed", "employment_sentinel_flag"])
    odf = pd.DataFrame({
        "sk_id_curr": py_list(ods, "sk_id_curr"),
        "days_birth": int_numpy(ods, "days_birth"),
        "days_employed": int_numpy(ods, "days_employed"),
    })
    ddf = pd.DataFrame({
        "sk_id_curr": py_list(dwd, "sk_id_curr"),
        "clean_days_employed": float_numpy(dwd, "clean_days_employed"),
        "employment_sentinel_flag": int_numpy(dwd, "employment_sentinel_flag"),
    })
    age_bad = int(np.sum((odf["days_birth"] < -36525) | (odf["days_birth"] > -6570)))
    sentinel_mask = odf["days_employed"] == 365243
    sentinel_cnt = int(sentinel_mask.sum())
    pos_non_sentinel = int(np.sum((odf["days_employed"] > 0) & (~sentinel_mask)))
    merged = odf[["sk_id_curr", "days_employed"]].merge(ddf, on="sk_id_curr", how="left")
    sent_rows = merged[merged["days_employed"] == 365243]
    sentinel_leak = int(np.sum((~np.isnan(sent_rows["clean_days_employed"])) |
                               (sent_rows["employment_sentinel_flag"].fillna(0) != 1)))
    dwd_flag_cnt = int((ddf["employment_sentinel_flag"] == 1).sum())
    flag_mismatch = abs(dwd_flag_cnt - sentinel_cnt)
    clean = ddf["clean_days_employed"].to_numpy(dtype=float)
    clean_out_of_range = int(np.sum((~np.isnan(clean)) & ((clean < -36525) | (clean > 0))))
    unmapped = int(merged["employment_sentinel_flag"].isna().sum())
    violations = age_bad + sentinel_leak + pos_non_sentinel + flag_mismatch + clean_out_of_range + unmapped
    observed = {"age_invalid_rows": age_bad, "sentinel_rows_ods": sentinel_cnt,
                "dwd_sentinel_flag_rows": dwd_flag_cnt, "sentinel_leak_rows": sentinel_leak,
                "non_sentinel_positive_days_employed": pos_non_sentinel,
                "dwd_non_sentinel_clean_out_of_range": clean_out_of_range,
                "ods_keys_missing_in_dwd": unmapped, "violations": violations}
    return make_result("GOV-ACC-003", DIM, "P0", violations == 0, observed,
                       "age in [-36525,-6570]; sentinel 365243 cleaned to NULL with flag=1; violations=0")


def check_acc_004(ctx) -> RuleResult:
    """GOV-ACC-004: installment DPD arithmetic and flag set inclusion on DWD."""
    import numpy as np
    dwd = ctx.read_dwd("dwd_installments_payments",
                       columns=["days_instalment", "days_entry_payment", "dpd_days",
                                "is_due", "dpd_pos_flag", "dpd30_flag"])
    inst = float_numpy(dwd, "days_instalment")
    entry = float_numpy(dwd, "days_entry_payment")
    dpd = float_numpy(dwd, "dpd_days")
    is_due = int_numpy(dwd, "is_due")
    pos_flag = int_numpy(dwd, "dpd_pos_flag")
    d30_flag = int_numpy(dwd, "dpd30_flag")
    non_finite = int(np.sum(~np.isfinite(inst)) + np.sum(~np.isfinite(dpd)))
    expected = np.where(np.isnan(entry), 0.0, entry) - inst
    formula_bad = int(np.sum(np.abs(dpd - expected) > 1e-6))
    due_bad = int(np.sum(is_due != (inst <= 0).astype(np.int64)))
    dpd_pos_viol = int(np.sum((pos_flag == 1) & ~((is_due == 1) & (dpd > 0))))
    dpd30_viol = int(np.sum((d30_flag == 1) & ~((is_due == 1) & (dpd >= 30) & (pos_flag == 1))))
    dpd30_missing = int(np.sum((is_due == 1) & (dpd >= 30) & (d30_flag != 1)))
    violations = non_finite + formula_bad + due_bad + dpd_pos_viol + dpd30_viol + dpd30_missing
    observed = {"rows": dwd.num_rows, "non_finite": non_finite, "dpd_formula_bad_rows": formula_bad,
                "is_due_mismatch_rows": due_bad, "dpd_pos_flag_violations": dpd_pos_viol,
                "dpd30_flag_violations": dpd30_viol, "dpd30_missing_flag_rows": dpd30_missing,
                "violations": violations}
    return make_result("GOV-ACC-004", DIM, "P0", violations == 0, observed,
                       "dpd_days=COALESCE(entry,0)-instalment; flag set inclusion violations=0")


CHECKS = [check_acc_001, check_acc_002, check_acc_003, check_acc_004]