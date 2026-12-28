#!/usr/bin/env python3
"""Pure-Python reference logic for T4 metric recomputation (stdlib only).

Imported by scripts/t4_reference_metrics.py (inside fin-etl) and by the host pytest
suite. No Spark code is shared with spark-jobs/, so this is an independent implementation
of docs/bank_risk_metrics.md definitions used to cross-check Spark outputs.
"""
from __future__ import annotations

from decimal import Decimal, ROUND_HALF_UP

SENTINEL_DAYS_EMPLOYED = 365243
EDU_ENUM = (
    "Academic degree",
    "Higher education",
    "Secondary / secondary special",
    "Incomplete higher",
    "Lower secondary",
)
SEGMENT_TYPES = ("AGE_BAND", "INCOME_BAND", "EDUCATION", "REGION_RATING")
MIN_SEGMENT_CNT = 50
CANCELED_LABEL = "Other"
MISSING_LABEL = "Unknown"


def q(v: Decimal, scale: int) -> Decimal:
    return Decimal(v).quantize(Decimal(1).scaleb(-scale), rounding=ROUND_HALF_UP)


def ratio(num: Decimal | int, den: Decimal | int | None, scale: int) -> Decimal | None:
    """Emulate Spark decimal(22,8)/(22,8) -> scale 16 then cast to target scale."""
    if den is None or Decimal(den) == 0:
        return None
    return q(q(Decimal(num) / Decimal(den), 16), scale)


def clean_days_employed(days_employed: int) -> tuple[int | None, int]:
    if days_employed == SENTINEL_DAYS_EMPLOYED:
        return None, 1
    return int(days_employed), 0


def age_band(days_birth: int) -> tuple[float, str | None]:
    age = (-days_birth) / 365.25
    if days_birth > -6570 or days_birth < -36525:
        return round(age, 2), None
    if age < 25:
        return round(age, 2), "<25"
    if age < 35:
        return round(age, 2), "25-34"
    if age < 45:
        return round(age, 2), "35-44"
    if age < 55:
        return round(age, 2), "45-54"
    return round(age, 2), "55+"


def income_band(income: Decimal | None) -> str:
    if income is None:
        return MISSING_LABEL
    if income < 100000:
        return "<100000"
    if income < 150000:
        return "100000-149999"
    if income < 200000:
        return "150000-199999"
    if income < 300000:
        return "200000-299999"
    return ">=300000"


def education_segment(education: str | None) -> str:
    v = (education or "").strip()
    return v if v in EDU_ENUM else CANCELED_LABEL


def region_segment(region: int | None) -> str | None:
    if region in (1, 2, 3):
        return str(region)
    return None


def dpd_and_due(days_instalment: Decimal, days_entry_payment: Decimal | None) -> tuple[Decimal, bool]:
    """DPD = COALESCE(DAYS_ENTRY_PAYMENT, 0) - DAYS_INSTALMENT ; due = DAYS_INSTALMENT <= 0."""
    dpd = (days_entry_payment if days_entry_payment is not None else Decimal("0")) - days_instalment
    return Decimal(dpd).quantize(Decimal("0.0001")), days_instalment <= 0


def blank_client() -> dict:
    return {
        "active_account_cnt": 0, "bureau_covered": False, "bureau_overdue": False,
        "prev_app_cnt": 0, "prev_refused_cnt": 0,
        "due_instalment_cnt": 0, "due_dpd_pos_cnt": 0, "due_dpd30_cnt": 0,
    }


def aggregate_stats(clients: list[dict]) -> dict:
    """Compute METRIC-001 ~ METRIC-009 (counts + rates) for a client population."""
    n = len(clients)
    default_cnt = sum(1 for c in clients if int(c["target"]) == 1)
    cash_loan_cnt = sum(1 for c in clients if c["cash_loan"])
    sum_credit = sum((Decimal(c["amt_credit"]) for c in clients), Decimal("0"))
    credit_cnt = sum(1 for c in clients if c["amt_credit"] is not None)
    elig = [c for c in clients if c.get("annuity_eligible", False)]
    sum_elig_ann = sum((Decimal(c["amt_annuity"]) for c in elig), Decimal("0"))
    sum_elig_inc = sum((Decimal(c["amt_income_total"]) for c in elig), Decimal("0"))
    sum_active = sum(int(c["active_account_cnt"]) for c in clients)
    bureau_covered_cnt = sum(1 for c in clients if c["bureau_covered"])
    bureau_overdue = sum(1 for c in clients if c["bureau_covered"] and c["bureau_overdue"])
    due_cnt = sum(int(c["due_instalment_cnt"]) for c in clients)
    dpd_pos = sum(int(c["due_dpd_pos_cnt"]) for c in clients)
    dpd30 = sum(int(c["due_dpd30_cnt"]) for c in clients)
    prev_app = sum(int(c["prev_app_cnt"]) for c in clients)
    prev_refused = sum(int(c["prev_refused_cnt"]) for c in clients)
    return {
        "apply_cnt": n,
        "default_cnt": default_cnt,
        "default_rate": ratio(default_cnt, n, 8),
        "avg_credit_amt": ratio(sum_credit, credit_cnt, 4),
        "cash_loan_rate": ratio(cash_loan_cnt, n, 8),
        "annuity_income_ratio": ratio(sum_elig_ann, sum_elig_inc, 8),
        "bureau_active_per_client": ratio(sum_active, n, 6),
        "bureau_covered_cnt": bureau_covered_cnt,
        "bureau_overdue_client_rate": ratio(bureau_overdue, bureau_covered_cnt, 8),
        "due_instalment_cnt": due_cnt,
        "instalment_dpd_pos_rate": ratio(dpd_pos, due_cnt, 8),
        "instalment_dpd30_rate": ratio(dpd30, due_cnt, 8),
        "prev_app_cnt": prev_app,
        "prev_refuse_rate": ratio(prev_refused, prev_app, 8),
        "cash_loan_cnt": cash_loan_cnt,
        "sum_credit": sum_credit,
        "sum_elig_annuity": sum_elig_ann,
        "sum_elig_income": sum_elig_inc,
        "sum_active_accounts": sum_active,
        "bureau_overdue_clients": bureau_overdue,
        "due_dpd_pos_cnt": dpd_pos,
        "due_dpd30_cnt": dpd30,
        "prev_refused_cnt": prev_refused,
        "elig_cnt": len(elig),
    }


def segment_bucket_of(client: dict, segment_type: str) -> str | None:
    if segment_type == "AGE_BAND":
        return age_band(client["days_birth"])[1]
    if segment_type == "INCOME_BAND":
        return income_band(client["amt_income_total"])
    if segment_type == "EDUCATION":
        return education_segment(client["name_education_type"])
    if segment_type == "REGION_RATING":
        return region_segment(client["region_rating_client"])
    raise ValueError(segment_type)


def segment_aggregates(clients: list[dict]) -> tuple[dict, dict]:
    """Return (published buckets, audit) after the >=50 small-sample rule."""
    published: dict[tuple[str, str], dict] = {}
    audit = {"merged": [], "suppressed": [], "excluded_null": {}}
    for seg_type in SEGMENT_TYPES:
        buckets: dict[str, list[dict]] = {}
        excluded = 0
        for c in clients:
            b = segment_bucket_of(c, seg_type)
            if b is None:
                excluded += 1
                continue
            buckets.setdefault(b, []).append(c)
        audit["excluded_null"][seg_type] = excluded
        effective: dict[str, list[dict]] = {}
        for label, rows in buckets.items():
            if len(rows) < MIN_SEGMENT_CNT:
                if label in (CANCELED_LABEL, MISSING_LABEL):
                    audit["suppressed"].append({"segment_type": seg_type, "segment_value": label,
                                                "apply_cnt": len(rows)})
                    continue
                audit["merged"].append({"segment_type": seg_type, "segment_value": label,
                                        "apply_cnt": len(rows)})
                effective.setdefault(CANCELED_LABEL, []).extend(rows)
            else:
                effective.setdefault(label, []).extend(rows)
        for label, rows in effective.items():
            if len(rows) < MIN_SEGMENT_CNT:
                audit["suppressed"].append({"segment_type": seg_type, "segment_value": label,
                                            "apply_cnt": len(rows)})
                continue
            published[(seg_type, label)] = aggregate_stats(rows)
    return published, audit


def recon_row(link: str, rule: str, src_cnt: int, src_amt: Decimal, tgt_cnt: int, tgt_amt: Decimal) -> dict:
    cnt_diff = src_cnt - tgt_cnt
    amt_diff = q(Decimal(src_amt) - Decimal(tgt_amt), 2)
    return {
        "source_system": link, "recon_rule_code": rule, "source_cnt": src_cnt, "target_cnt": tgt_cnt,
        "cnt_diff": cnt_diff, "source_amt": q(Decimal(src_amt), 2), "target_amt": q(Decimal(tgt_amt), 2),
        "amt_diff": amt_diff, "recon_status": "PASS" if (cnt_diff == 0 and amt_diff == Decimal("0.00")) else "FAIL",
    }


def recon_diff_rate(rows: list[dict]) -> Decimal:
    cnt_rows = [r for r in rows if r["recon_rule_code"] == "RECON-ROW-CNT"]
    den = sum(r["source_cnt"] for r in cnt_rows)
    if den == 0:
        return Decimal("0.00000000")
    return q(Decimal(sum(abs(r["cnt_diff"]) for r in cnt_rows)) / Decimal(den), 8)