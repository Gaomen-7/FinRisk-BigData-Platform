#!/usr/bin/env python3
"""T4 independent metric recomputation (runs inside fin-etl, pyarrow + pure Python Decimal).

Reads ODS Parquet directly (NOT the Spark outputs) and recomputes [METRIC-001]~[METRIC-012]
with the pure-Python logic in t4_metrics_pure.py. Then compares against the Spark ADS/DWS
Parquet snapshots produced by job_ads.py and checks the amount/row invariants.
"""
from __future__ import annotations

import argparse
import glob
import hashlib
import json
import sys
import time
from decimal import Decimal
from pathlib import Path

import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent))
import t4_metrics_pure as pm  # noqa: E402

ORIGIN = "SYNTHETIC_HOME_CREDIT_SEED42"
LABEL = "模拟"
EXPECTED_APP_AMT = Decimal("701970899450.00")
EXPECTED_INST_PAYMENT = Decimal("89909234717.14")
TOL_RATE = Decimal("0.000001")      # 1e-6 absolute for rates / ratios
TOL_AVG = Decimal("0.0001")         # NUMERIC(20,4) scale for avg_credit_amt
EXPECTED_APP_ROWS = 100000
METRIC_FIELDS = ["apply_cnt", "default_cnt", "default_rate", "avg_credit_amt", "cash_loan_rate",
                 "annuity_income_ratio", "bureau_active_per_client", "bureau_overdue_client_rate",
                 "instalment_dpd_pos_rate", "instalment_dpd30_rate", "prev_refuse_rate",
                 "bureau_covered_cnt", "due_instalment_cnt", "prev_app_cnt"]


def read_pq(dir_path: str, columns: list[str] | None = None) -> list[dict]:
    files = sorted(glob.glob(str(Path(dir_path) / "*.parquet")))
    if not files:
        raise FileNotFoundError(f"no parquet under {dir_path}")
    rows: list[dict] = []
    for f in files:
        t = pq.ParquetFile(f).read(columns=columns)
        rows.extend(t.to_pylist())
    return rows


def iter_pq(dir_path: str, columns: list[str], batch_size: int = 20000):
    """Stream Parquet in column-dict batches so large child tables never sit in RAM whole."""
    files = sorted(glob.glob(str(Path(dir_path) / "*.parquet")))
    if not files:
        raise FileNotFoundError(f"no parquet under {dir_path}")
    for f in files:
        pf = pq.ParquetFile(f)
        if pf.metadata.num_row_groups == 0:
            continue
        for batch in pf.iter_batches(batch_size=batch_size, columns=columns):
            yield batch.to_pydict()


def dec(v) -> Decimal | None:
    if v is None:
        return None
    return v if isinstance(v, Decimal) else Decimal(str(v))


def build_reference(batch_id: str, use_dwd_installments: bool = False) -> tuple[list[dict], dict]:
    ods = f"/warehouse_hdfs/ods"
    audit: dict = {}
    seen: set = set()
    clients: dict[str, dict] = {}
    sentinel_rows = 0
    excluded = 0
    app_raw = 0
    for cols in iter_pq(f"{ods}/application/batch_id={batch_id}", [
            "sk_id_curr", "target", "name_contract_type", "name_education_type", "region_rating_client",
            "days_birth", "days_employed", "amt_credit", "amt_annuity", "amt_income_total"]):
        n = len(cols["sk_id_curr"])
        app_raw += n
        for i in range(n):
            sk = cols["sk_id_curr"][i]
            if sk in seen:
                raise RuntimeError(f"duplicate application key in ODS: {sk}")
            seen.add(sk)
            target = cols["target"][i]
            amt_credit = dec(cols["amt_credit"][i])
            if target not in (0, 1) or amt_credit is None or amt_credit <= 0:
                excluded += 1
                continue
            if cols["days_employed"][i] == pm.SENTINEL_DAYS_EMPLOYED:
                sentinel_rows += 1
            inc = dec(cols["amt_income_total"][i])
            ann = dec(cols["amt_annuity"][i])
            c = pm.blank_client()
            c.update({
                "sk_id_curr": sk, "target": int(target),
                "cash_loan": (cols["name_contract_type"][i] or "").strip() == "Cash loans",
                "name_education_type": cols["name_education_type"][i],
                "region_rating_client": cols["region_rating_client"][i],
                "days_birth": int(cols["days_birth"][i]),
                "days_employed": int(cols["days_employed"][i]),
                "amt_credit": amt_credit,
                "amt_annuity": ann, "amt_income_total": inc,
                "annuity_eligible": ann is not None and inc is not None and inc > 0,
            })
            clients[sk] = c
    audit["application_rows_raw"] = app_raw
    audit["application_rows_in_scope"] = len(clients)
    audit["application_scope_excluded"] = excluded
    audit["sentinel_rows"] = sentinel_rows
    audit["sum_amt_credit"] = dec(sum((c["amt_credit"] for c in clients.values()), Decimal("0")))

    # bureau
    active_sets: dict[str, set] = {}
    bur_rows = 0
    for cols in iter_pq(f"{ods}/bureau/batch_id={batch_id}", ["sk_id_curr", "sk_id_bureau", "credit_active", "credit_day_overdue"]):
        n = len(cols["sk_id_curr"])
        bur_rows += n
        for i in range(n):
            sk = cols["sk_id_curr"][i]
            c = clients.get(sk)
            if c is None:
                continue
            c["bureau_covered"] = True
            if (cols["credit_active"][i] or "").strip() == "Active":
                active_sets.setdefault(sk, set()).add(cols["sk_id_bureau"][i])
            overdue = cols["credit_day_overdue"][i]
            if overdue is not None and overdue > 0:
                c["bureau_overdue"] = True
    for sk, s in active_sets.items():
        clients[sk]["active_account_cnt"] = len(s)
    audit["bureau_rows"] = bur_rows

    # previous_application
    prev_seen: dict[str, set] = {}
    prev_rows = 0
    for cols in iter_pq(f"{ods}/previous_application/batch_id={batch_id}", ["sk_id_curr", "sk_id_prev", "name_contract_status"]):
        n = len(cols["sk_id_curr"])
        prev_rows += n
        for i in range(n):
            sk = cols["sk_id_curr"][i]
            c = clients.get(sk)
            if c is None:
                continue
            s = prev_seen.setdefault(sk, set())
            prev_id = cols["sk_id_prev"][i]
            if prev_id in s:
                continue
            s.add(prev_id)
            c["prev_app_cnt"] += 1
            if (cols["name_contract_status"][i] or "").strip() == "Refused":
                c["prev_refused_cnt"] += 1
    audit["previous_application_rows"] = prev_rows

    # installments_payments
    # ODS raw amount sum is always recomputed from ODS (validates raw->ODS reconciliation).
    # When real data has natural-key collisions, Spark DWD resolves them with deterministic
    # xxhash64 tie-break; the independent DPD recomputation then consumes the committed DWD
    # partition to avoid re-implementing Spark's xxhash64 bit-for-bit.
    triple_seen: set = set()
    sum_payment = Decimal("0")
    rows_due = 0
    inst_rows = 0
    inst_ods_rows = 0
    inst_cols = [
        "sk_id_curr", "sk_id_prev", "num_instalment_number", "num_instalment_version",
        "days_instalment", "days_entry_payment", "amt_payment"]
    for cols in iter_pq(f"{ods}/installments_payments/batch_id={batch_id}", ["amt_payment"]):
        inst_ods_rows += len(cols["amt_payment"])
        for pay in cols["amt_payment"]:
            if pay is not None:
                sum_payment += dec(pay)
    if use_dwd_installments:
        inst_source = f"/warehouse_hdfs/dwd/dwd_installments_payments/batch_id={batch_id}"
    else:
        inst_source = f"{ods}/installments_payments/batch_id={batch_id}"
    for cols in iter_pq(inst_source, inst_cols):
        n = len(cols["sk_id_curr"])
        inst_rows += n
        sk_list = cols["sk_id_curr"]
        prev_list = cols["sk_id_prev"]
        num_list = cols["num_instalment_number"]
        ver_list = cols["num_instalment_version"]
        dinst_list = cols["days_instalment"]
        dentry_list = cols["days_entry_payment"]
        for i in range(n):
            if not use_dwd_installments:
                key = hashlib.blake2b(f"{prev_list[i]}|{num_list[i]}|{ver_list[i]}".encode("utf-8"), digest_size=16).digest()
                if key in triple_seen:
                    continue
                triple_seen.add(key)
            c = clients.get(sk_list[i])
            if c is None:
                continue
            dpd, is_due = pm.dpd_and_due(dec(dinst_list[i]), dec(dentry_list[i]))
            if is_due:
                rows_due += 1
                c["due_instalment_cnt"] += 1
                if dpd > 0:
                    c["due_dpd_pos_cnt"] += 1
                if dpd >= 30:
                    c["due_dpd30_cnt"] += 1
    audit["installments_rows_ods_raw"] = inst_ods_rows
    audit["installments_rows"] = inst_rows
    audit["installments_dpd_source"] = ("dwd_deduped_partition" if use_dwd_installments
                                        else "ods_first_row_dedupe")
    audit["installments_rows_due"] = rows_due
    audit["sum_amt_payment"] = sum_payment.quantize(Decimal("0.01"))
    return list(clients.values()), audit


def metric_diff(ref, spark, tol: Decimal) -> dict:
    if ref is None and spark is None:
        return {"ref": None, "spark": None, "abs_diff": None, "pass": True}
    if ref is None or spark is None:
        return {"ref": str(ref), "spark": str(spark), "abs_diff": None, "pass": False}
    if isinstance(ref, Decimal) or isinstance(spark, Decimal):
        d = abs(dec(ref) - dec(spark))
        return {"ref": str(ref), "spark": str(spark), "abs_diff": str(d), "pass": d <= tol}
    d = abs(int(ref) - int(spark))
    return {"ref": int(ref), "spark": int(spark), "abs_diff": d, "pass": d == 0}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--batch-id", default="T2-20261228-SEED42")
    ap.add_argument("--pipeline-result", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--data-origin", default=ORIGIN)
    ap.add_argument("--evidence-label", default=LABEL)
    ap.add_argument("--landing-manifest", default=None)
    ap.add_argument("--use-dwd-installments", action="store_true")
    args = ap.parse_args()
    t0 = time.time()
    expected_app_amt = EXPECTED_APP_AMT
    expected_inst_payment = EXPECTED_INST_PAYMENT
    expected_app_rows = EXPECTED_APP_ROWS
    if args.landing_manifest:
        lm = json.loads(Path(args.landing_manifest).read_text(encoding="utf-8"))
        expected_app_rows = int(lm.get("tables", {}).get("application", {}).get("rows", expected_app_rows))
        expected_app_amt = Decimal(str(lm.get("tables", {}).get("application", {}).get(
            "amount_sums", {}).get("AMT_CREDIT", expected_app_amt)))
        expected_inst_payment = Decimal(str(lm.get("tables", {}).get("installments_payments", {}).get(
            "amount_sums", {}).get("AMT_PAYMENT", expected_inst_payment)))
        if not args.use_dwd_installments:
            args.use_dwd_installments = bool(lm.get("core_only"))
    pipeline = json.loads(Path(args.pipeline_result).read_text(encoding="utf-8"))
    ads_outputs = pipeline["spark_ads"]["outputs"]
    dwd_outputs = pipeline["spark_dwd"]["outputs"]
    errors: list[str] = []
    checks: dict = {}

    clients, audit = build_reference(args.batch_id, use_dwd_installments=args.use_dwd_installments)
    ref_port = pm.aggregate_stats(clients)
    ref_segs, seg_audit = pm.segment_aggregates(clients)

    spark_port_rows = read_pq(ads_outputs["ads_portfolio_risk_d"]["target"])
    spark_port = spark_port_rows[0]
    spark_seg_rows = read_pq(ads_outputs["dws_risk_segment_d"]["target"])
    spark_recon_rows = read_pq(ads_outputs["ads_recon_check_d"]["target"])

    # ---- METRIC-001 ~ 009 (portfolio) ----
    metric_defs = [
        ("METRIC-001", "default_rate", TOL_RATE),
        ("METRIC-002", "avg_credit_amt", TOL_AVG),
        ("METRIC-003", "cash_loan_rate", TOL_RATE),
        ("METRIC-004", "annuity_income_ratio", TOL_RATE),
        ("METRIC-005", "bureau_active_per_client", TOL_RATE),
        ("METRIC-006", "bureau_overdue_client_rate", TOL_RATE),
        ("METRIC-007", "instalment_dpd_pos_rate", TOL_RATE),
        ("METRIC-008", "instalment_dpd30_rate", TOL_RATE),
        ("METRIC-009", "prev_refuse_rate", TOL_RATE),
    ]
    metrics: dict = {}
    for mid, field, tol in metric_defs:
        d = metric_diff(ref_port[field], spark_port[field], tol)
        metrics[mid] = {"field": field, **d, "tolerance": str(tol)}
        if not d["pass"]:
            errors.append(f"{mid} {field} mismatch ref={d['ref']} spark={d['spark']} diff={d['abs_diff']}")
    # supporting counts must be exact
    count_fields = ["apply_cnt", "default_cnt", "bureau_covered_cnt", "due_instalment_cnt", "prev_app_cnt"]
    checks["portfolio_counts"] = {f: metric_diff(ref_port[f], spark_port[f], Decimal(0)) for f in count_fields}
    for f, d in checks["portfolio_counts"].items():
        if not d["pass"]:
            errors.append(f"portfolio count {f} mismatch {d}")

    # ---- METRIC-010 segments ----
    spark_segs = {(r["segment_type"], r["segment_value"]): r for r in spark_seg_rows}
    seg_mismatches: list[dict] = []
    keys_missing = sorted(set(ref_segs) - set(spark_segs))
    keys_extra = sorted(set(spark_segs) - set(ref_segs))
    max_diff = Decimal("0")
    for key, ref_s in ref_segs.items():
        sp = spark_segs.get(key)
        if sp is None:
            continue
        for f in METRIC_FIELDS:
            tol = TOL_AVG if f == "avg_credit_amt" else (Decimal(0) if f in ("apply_cnt", "default_cnt", "bureau_covered_cnt", "due_instalment_cnt", "prev_app_cnt") else TOL_RATE)
            d = metric_diff(ref_s[f], sp[f], tol)
            if d["abs_diff"] not in (None, 0, "0", "0.00000000"):
                try:
                    max_diff = max(max_diff, abs(Decimal(str(d["abs_diff"]))))
                except Exception:  # noqa: BLE001
                    pass
            if not d["pass"]:
                seg_mismatches.append({"key": list(key), "field": f, **d})
    metrics["METRIC-010"] = {
        "field": "dws_risk_segment_d buckets (METRIC-001~011 by 4 dims)",
        "ref_buckets": len(ref_segs), "spark_buckets": len(spark_segs),
        "missing_in_spark": [list(k) for k in keys_missing], "extra_in_spark": [list(k) for k in keys_extra],
        "max_abs_diff": str(max_diff), "mismatch_count": len(seg_mismatches),
        "mismatches_sample": seg_mismatches[:10],
        "pass": not keys_missing and not keys_extra and not seg_mismatches,
    }
    if not metrics["METRIC-010"]["pass"]:
        errors.append(f"METRIC-010 segment mismatch count={len(seg_mismatches)} missing={len(keys_missing)} extra={len(keys_extra)}")

    # ---- METRIC-011 / 012 recon ----
    ods_manifest = json.loads(Path(f"/warehouse_hdfs/ods/application/batch_id={args.batch_id}/manifest.json").read_text(encoding="utf-8"))
    dwd_rows = read_pq(dwd_outputs["dwd_application"]["target"], ["amt_credit"])
    dwd_cnt = len(dwd_rows)
    dwd_amt = sum((dec(r["amt_credit"]) for r in dwd_rows), Decimal("0")).quantize(Decimal("0.01"))
    ref_recon = []
    links = [
        ("MSSQL_TO_RAW", (int(ods_manifest["rows"]), dec(ods_manifest["amount_sums"]["AMT_CREDIT"])),
         (audit["application_rows_raw"], audit["sum_amt_credit"])),
        ("RAW_TO_DWD", (audit["application_rows_raw"], audit["sum_amt_credit"]), (dwd_cnt, dwd_amt)),
        ("DWD_TO_ADS", (dwd_cnt, dwd_amt), (ref_port["apply_cnt"], ref_port["sum_credit"])),
    ]
    for link, (scnt, samt), (tcnt, tamt) in links:
        for rule in ("RECON-ROW-CNT", "RECON-AMT-CREDIT"):
            ref_recon.append(pm.recon_row(link, rule, scnt, samt, tcnt, tamt))
    spark_recon = {(r["source_system"], r["recon_rule_code"]): r for r in spark_recon_rows}
    recon_mismatch = []
    for r in ref_recon:
        key = (r["source_system"], r["recon_rule_code"])
        sp = spark_recon.get(key)
        if sp is None:
            recon_mismatch.append({"key": list(key), "error": "missing in spark"})
            continue
        for f in ("source_cnt", "target_cnt", "cnt_diff", "source_amt", "target_amt", "amt_diff", "recon_status"):
            a, b = r[f], sp[f]
            if isinstance(a, Decimal):
                if dec(b) != a:
                    recon_mismatch.append({"key": list(key), "field": f, "ref": str(a), "spark": str(b)})
            elif a != b:
                recon_mismatch.append({"key": list(key), "field": f, "ref": a, "spark": b})
    ref_diff_rate = pm.recon_diff_rate(ref_recon)
    spark_diff_rate = dec(spark_port["recon_diff_rate"])
    recon_all_pass = all(r["recon_status"] == "PASS" for r in ref_recon)
    metrics["METRIC-011"] = {"field": "recon_diff_rate", "ref": str(ref_diff_rate), "spark": str(spark_diff_rate),
                             "abs_diff": str(abs(ref_diff_rate - spark_diff_rate)),
                             "all_recon_rows_pass": recon_all_pass,
                             "pass": abs(ref_diff_rate - spark_diff_rate) == 0 and recon_all_pass}
    metrics["METRIC-012"] = {"field": "ads_recon_check_d (6 rows)", "ref_rows": len(ref_recon),
                             "spark_rows": len(spark_recon_rows),
                             "mismatch_count": len(recon_mismatch), "mismatches": recon_mismatch[:10],
                             "pass": len(ref_recon) == len(spark_recon_rows) == 6 and not recon_mismatch}
    if not metrics["METRIC-011"]["pass"]:
        errors.append("METRIC-011 recon_diff_rate mismatch or recon not all PASS")
    if not metrics["METRIC-012"]["pass"]:
        errors.append(f"METRIC-012 recon rows mismatch: {recon_mismatch[:3]}")

    # ---- amount / row invariants ----
    dwd_wide_rows = read_pq(dwd_outputs["dwd_client_wide"]["target"], ["sk_id_curr", "amt_credit"])
    wide_amt = sum((dec(r["amt_credit"]) for r in dwd_wide_rows), Decimal("0")).quantize(Decimal("0.01"))
    invariants = {
        "application_rows": {"ods": audit["application_rows_in_scope"], "expected": expected_app_rows,
                             "pass": audit["application_rows_in_scope"] == expected_app_rows},
        "application_sum_amt_credit": {
            "ods": format(audit["sum_amt_credit"], "f"), "expected": format(expected_app_amt, "f"),
            "diff": format(audit["sum_amt_credit"] - expected_app_amt, "f"),
            "pass": audit["sum_amt_credit"] == expected_app_amt},
        "installments_sum_amt_payment": {
            "ods": format(audit["sum_amt_payment"], "f"), "expected": format(expected_inst_payment, "f"),
            "diff": format(audit["sum_amt_payment"] - expected_inst_payment, "f"),
            "pass": audit["sum_amt_payment"] == expected_inst_payment},
        "dwd_client_wide": {
            "rows": len(dwd_wide_rows), "distinct_customers": len({r["sk_id_curr"] for r in dwd_wide_rows}),
            "sum_amt_credit": format(wide_amt, "f"), "diff_vs_ods": format(wide_amt - audit["sum_amt_credit"], "f"),
            "pass": len(dwd_wide_rows) == expected_app_rows
            and len({r["sk_id_curr"] for r in dwd_wide_rows}) == expected_app_rows
            and wide_amt == audit["sum_amt_credit"]},
        "sentinel_days_employed_rows": {
            "ods_sentinel_rows": audit["sentinel_rows"],
            "dwd_sentinel_flag_rows": pipeline["spark_dwd"]["audits"]["application"]["sentinel_flag_rows"],
            "dwd_clean_days_null_rows": pipeline["spark_dwd"]["audits"]["application"]["clean_days_employed_null_rows"],
            "pass": audit["sentinel_rows"] == pipeline["spark_dwd"]["audits"]["application"]["sentinel_flag_rows"]
            == pipeline["spark_dwd"]["audits"]["application"]["clean_days_employed_null_rows"]},
    }
    for name, inv in invariants.items():
        if not inv["pass"]:
            errors.append(f"invariant {name} failed: {inv}")

    segment_min_ok = all(int(r["apply_cnt"]) >= 50 for r in spark_seg_rows)
    segment_dims_ok = sorted({r["segment_type"] for r in spark_seg_rows}) == sorted(pm.SEGMENT_TYPES)

    result = {
        "recompute": "independent_python_decimal_from_ods", "batch_id": args.batch_id,
        "data_origin": args.data_origin, "evidence_label": args.evidence_label,
        "core_only": bool(args.use_dwd_installments),
        "reference_audit": {k: (format(v, "f") if isinstance(v, Decimal) else v) for k, v in audit.items()},
        "reference_segment_audit": seg_audit,
        "metrics": metrics,
        "portfolio_counts": checks["portfolio_counts"],
        "invariants": {k: {kk: (str(vv) if isinstance(vv, Decimal) else vv) for kk, vv in v.items()}
                       for k, v in invariants.items()},
        "dws_suppression": {
            "min_apply_cnt_in_published": int(min(int(r["apply_cnt"]) for r in spark_seg_rows)) if spark_seg_rows else None,
            "published_all_ge_50": segment_min_ok,
            "only_allowed_4_dims": segment_dims_ok,
            "spark_audit": pipeline["spark_ads"].get("segments", {}),
        },
        "reference_portfolio": {k: (str(v) if isinstance(v, Decimal) else v) for k, v in ref_port.items()},
        "spark_portfolio": {k: (str(v) if isinstance(v, Decimal) else v) for k, v in spark_port.items()},
        "status": "SUCCEEDED" if not errors else "FAILED",
        "errors": errors,
        "duration_sec": round(time.time() - t0, 2),
    }
    Path(args.out).write_text(json.dumps(result, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    print(json.dumps({"status": result["status"], "errors": errors[:5], "duration_sec": result["duration_sec"]},
                     ensure_ascii=False))
    return 0 if result["status"] == "SUCCEEDED" else 1


if __name__ == "__main__":
    raise SystemExit(main())