#!/usr/bin/env python3
"""FinRisk-BigData-Platform | T4 DWD cleaning + fan-out-safe pre-aggregation job.

Reads ODS Parquet (T3, read-only) for batch_id=T2-20261228-SEED42 and produces:
  DWD: dwd_application, dwd_bureau, dwd_previous_application,
       dwd_installments_payments, dwd_channel_events
  PRE-AGG (1 row per SK_ID_CURR): dwd_preagg_{bureau,previous_application,
       installments_payments,channel_events}
  WIDE: dwd_client_wide (one row per application customer, 1:1 after pre-join)

Cleaning rules (docs/bank_risk_metrics.md, docs/data_governance_rules.md):
  * deterministic primary-key dedupe (tie-break xxhash64 of full row) with audit counts
  * application scope A: TARGET IN (0,1) AND AMT_CREDIT > 0
  * DAYS_EMPLOYED == 365243 -> clean_days_employed NULL + employment_sentinel_flag = 1
  * DPD = COALESCE(DAYS_ENTRY_PAYMENT, 0) - DAYS_INSTALMENT ; is_due = DAYS_INSTALMENT <= 0
  * every 1:N child is pre-aggregated to SK_ID_CURR grain BEFORE joining application
  * no ODS file is ever modified; outputs land under warehouse_hdfs/dwd (git-ignored)
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import spark_common as sc  # noqa: E402

from pyspark.sql import Window, functions as F, types as T  # noqa: E402

SENTINEL_DAYS_EMPLOYED = 365243
EDU_ENUM = [
    "Academic degree",
    "Higher education",
    "Secondary / secondary special",
    "Incomplete higher",
    "Lower secondary",
]
APP_TRIM_COLS = [
    "name_contract_type", "name_education_type", "name_income_type", "name_family_status",
    "name_housing_type", "name_type_suite", "code_gender", "organization_type",
    "occupation_type", "weekday_appr_process_start",
]
BUREAU_TRIM_COLS = ["credit_active", "credit_currency", "credit_type"]
PREV_TRIM_COLS = [
    "name_contract_status", "name_contract_type", "name_client_type", "name_portfolio",
    "name_product_type", "name_yield_group", "name_payment_type", "code_reject_reason",
    "name_cash_loan_purpose", "channel_type", "name_goods_category", "name_seller_industry",
    "product_combination",
]
CHANNEL_TRIM_COLS = ["channel", "event_type", "status", "device_type"]
APP_SUM_COLS = ("amt_credit", "amt_annuity", "amt_income_total", "amt_goods_price")
BUREAU_SUM_COLS = ("amt_credit_sum", "amt_credit_sum_debt", "amt_credit_sum_limit",
                   "amt_credit_sum_overdue", "amt_credit_max_overdue", "amt_annuity")
PREV_SUM_COLS = ("amt_annuity", "amt_application", "amt_credit", "amt_down_payment", "amt_goods_price")
INST_SUM_COLS = ("amt_instalment", "amt_payment")

# Columns kept in dwd_client_wide for metrics, HBase profile and Text2SQL-friendly audit.
WIDE_APP_COLS = [
    "sk_id_curr", "target", "name_contract_type", "code_gender", "flag_own_car", "flag_own_realty",
    "cnt_children", "amt_income_total", "amt_credit", "amt_annuity", "amt_goods_price",
    "name_education_type", "name_family_status", "name_income_type", "name_housing_type",
    "occupation_type", "region_rating_client", "days_birth", "days_employed",
    "clean_days_employed", "employment_sentinel_flag", "age_years", "age_band", "income_band",
    "education_segment", "region_rating_segment", "cash_loan_flag",
    "annuity_income_eligible_flag",
]


def dedupe_deterministic(df, pk_cols: list[str]) -> tuple:
    """Keep exactly one row per PK. Tie-break: xxhash64 over the full source row (desc)."""
    tie = F.xxhash64(F.struct(*[F.col(c) for c in df.columns]))
    w = Window.partitionBy(*[F.col(c) for c in pk_cols]).orderBy(tie.desc())
    ranked = df.withColumn("_tie_break", tie).withColumn("_rn", F.row_number().over(w))
    kept = ranked.filter(F.col("_rn") == 1).drop("_tie_break", "_rn")
    agg = ranked.agg(
        F.count(F.lit(1)).alias("rows_in"),
        F.sum(F.when(F.col("_rn") == 1, 1).otherwise(0)).alias("rows_kept"),
        F.sum(F.when(F.col("_rn") > 1, 1).otherwise(0)).alias("dup_rows_removed"),
        F.sum(F.when((F.col("_rn") > 1) & (F.col("_rn") == 2), 1).otherwise(0)).alias("dup_key_groups"),
    ).collect()[0]
    audit = {k: int(agg[k] or 0) for k in ("rows_in", "rows_kept", "dup_rows_removed", "dup_key_groups")}
    return kept, audit


def trim_cols(df, cols: list[str]):
    for c in cols:
        if c in df.columns:
            df = df.withColumn(c, F.trim(F.col(c)))
    return df


def count_expr(cond=None):
    return F.sum(F.when(cond, 1).otherwise(0)) if cond is not None else F.count(F.lit(1))


def dec_str(v) -> str | None:
    if v is None:
        return None
    return format(Decimal(v).quantize(Decimal("0.01")), "f")


def publish_from_spec(spec_path: Path, out_path: Path) -> int:
    """Pure-Python publish phase (no Spark/JVM in this process): fingerprint staged Parquet
    and atomically publish each DWD partition with its manifest."""
    t0 = time.time()
    spec = json.loads(spec_path.read_text(encoding="utf-8"))
    batch_id, run_tag = spec["batch_id"], spec["run_tag"]
    outputs: dict[str, dict] = {}
    errors: list[str] = []
    try:
        for item in spec["pending"]:
            name, staging = item["name"], Path(item["staging"])
            fp = sc.fingerprint(staging, exclude_cols=tuple(item["exclude_cols"]),
                                sum_columns=tuple(item["sum_cols"]))
            manifest = {
                "manifest_version": "warehouse_partition_manifest.v1",
                "layer": item["layer"],
                "table": name,
                "batch_id": batch_id,
                "data_origin": sc.ORIGIN,
                "evidence_label": sc.LABEL,
                "run_tag": run_tag,
                "spark_application_id": spec["app_id"],
                "rows": fp["rows"],
                "columns": fp["columns"],
                "column_count": fp["column_count"],
                "file_count": fp["file_count"],
                "logical_content_sha256": fp["logical_content_sha256"],
                "hash_exclude_columns": fp["hash_exclude_columns"],
                "amount_sums": fp["amount_sums"],
            }
            if item.get("extra_manifest"):
                manifest.update(item["extra_manifest"])
            target = sc.DWD_ROOT / name / f"batch_id={batch_id}"
            pub = sc.publish_partition(staging, target, manifest)
            outputs[name] = {**manifest, "target": pub["target"],
                             "replaced_existing_partition": pub["replaced_existing_partition"],
                             "published_at": pub["published_at"]}
            sc.log("dwd", f"published {name}", table=name, rows=fp["rows"], run_tag=run_tag)
        fanout_guard = spec["fanout_guard"]
        fanout_guard["preagg_rows_total"] = sum(
            outputs[t]["rows"] for t in ("dwd_preagg_bureau", "dwd_preagg_previous_application",
                                         "dwd_preagg_installments_payments", "dwd_preagg_channel_events")
            if t in outputs)
        dwd_names = [t for t in ("dwd_application", "dwd_bureau", "dwd_previous_application",
                                 "dwd_installments_payments", "dwd_channel_events") if t in outputs]
        rows_written_dwd = sum(outputs[t]["rows"] for t in dwd_names)
        rows_read = spec["rows_read_ods"]
        result = {
            "job": "spark_dwd", "status": "SUCCEEDED" if not errors else "FAILED",
            "batch_id": batch_id, "run_tag": run_tag, "data_origin": sc.ORIGIN, "evidence_label": sc.LABEL,
            "core_only": sc.CORE_ONLY,
            "spark_application_id": spec["app_id"], "spark_ui_url": spec.get("ui_url"),
            "rows_read_ods": rows_read, "rows_read_ods_total": sum(rows_read.values()),
            "rows_written_dwd_total": rows_written_dwd,
            "dwd_rows": {t: outputs[t]["rows"] for t in dwd_names},
            "audits": spec["audits"], "fanout_guard": fanout_guard, "outputs": outputs,
            "ods_manifest_rows": spec["ods_manifest_rows"], "errors": errors,
            "duration_sec": round(time.time() - t0, 2),
        }
    except Exception as exc:  # noqa: BLE001
        import traceback
        traceback.print_exc()
        errors.append(f"{type(exc).__name__}: {str(exc)[:700]}")
        result = {"job": "spark_dwd", "status": "FAILED", "batch_id": batch_id, "run_tag": run_tag,
                  "data_origin": sc.ORIGIN, "evidence_label": sc.LABEL, "errors": errors,
                  "outputs": outputs, "duration_sec": round(time.time() - t0, 2)}
    sc.write_result(out_path, result)
    sc.log("dwd", "publish phase finished", status=result["status"], errors=errors)
    return 0 if result["status"] == "SUCCEEDED" else 1


def main() -> int:
    ap = argparse.ArgumentParser(description="T4 DWD cleaning and pre-aggregation job")
    ap.add_argument("--batch-id", default=sc.DEFAULT_BATCH)
    ap.add_argument("--run-tag", default="RUN1")
    ap.add_argument("--phase", choices=["full", "spark", "publish"], default="full",
                    help="spark: stage Parquet + write stage spec and exit; publish: fingerprint + publish in a fresh process")
    ap.add_argument("--stage-spec", default=None)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    if args.phase == "publish":
        return publish_from_spec(Path(args.stage_spec), Path(args.out))
    batch_id, run_tag = args.batch_id, args.run_tag
    core_only = sc.CORE_ONLY
    t0 = time.time()
    spark = sc.build_spark(f"finrisk-t4-dwd-{run_tag}")
    app_id = spark.sparkContext.applicationId
    ui_url = spark.sparkContext.uiWebUrl
    staging_root = sc.new_staging_root(f"dwd_{run_tag}")
    outputs: dict[str, dict] = {}
    audits: dict[str, dict] = {}
    errors: list[str] = []
    pending: list[dict] = []

    def emit(name: str, df, layer: str, sum_cols: tuple[str, ...] = (), exclude_cols: tuple[str, ...] = (),
             extra_manifest: dict | None = None) -> Path:
        """Write the Spark result to a private staging dir; fingerprint + publish happen after spark.stop()."""
        staging = staging_root / name
        sc.write_staged_parquet(df, staging)
        pending.append({"name": name, "staging": staging, "layer": layer, "sum_cols": sum_cols,
                        "exclude_cols": exclude_cols, "extra_manifest": extra_manifest})
        sc.log("dwd", "staged", table=name, run_tag=run_tag)
        return staging

    try:
        # ---------- ODS inputs (read-only) ----------
        ods_paths = {}
        ods_manifests = {}
        ods_tables = ["application", "bureau", "previous_application", "installments_payments"]
        if not core_only:
            ods_tables.append("channel_events")
        for t in ods_tables:
            p = sc.ODS_ROOT / t / f"batch_id={batch_id}"
            if not (p / "_SUCCESS").is_file() or not (p / "manifest.json").is_file():
                raise RuntimeError(f"ODS partition incomplete: {p}")
            ods_paths[t] = p
            import json
            ods_manifests[t] = json.loads((p / "manifest.json").read_text(encoding="utf-8"))

        df_app_raw = sc.read_parquet_dir(spark, ods_paths["application"])
        df_bur_raw = sc.read_parquet_dir(spark, ods_paths["bureau"])
        df_prev_raw = sc.read_parquet_dir(spark, ods_paths["previous_application"])
        df_inst_raw = sc.read_parquet_dir(spark, ods_paths["installments_payments"])
        df_chan_raw = None if core_only else sc.read_parquet_dir(spark, ods_paths["channel_events"])
        rows_read_ods = {"application": df_app_raw.count(), "bureau": df_bur_raw.count(),
                         "previous_application": df_prev_raw.count(),
                         "installments_payments": df_inst_raw.count(),
                         "channel_events": 0 if core_only else df_chan_raw.count()}

        # ---------- DWD application ----------
        app_dedup, a_audit = dedupe_deterministic(df_app_raw, ["sk_id_curr"])
        app_dedup = trim_cols(app_dedup, APP_TRIM_COLS)
        in_scope = F.col("target").isin(0, 1) & (F.col("amt_credit") > 0) & F.col("sk_id_curr").isNotNull()
        excluded = app_dedup.filter(~in_scope).count()
        app_a = app_dedup.filter(in_scope)
        sentinel = F.col("days_employed") == SENTINEL_DAYS_EMPLOYED
        age = (-F.col("days_birth")).cast("double") / F.lit(365.25)
        age_valid = (F.col("days_birth") <= -6570) & (F.col("days_birth") >= -36525)
        app_dwd = (
            app_a
            .withColumn("employment_sentinel_flag", F.when(sentinel, F.lit(1)).otherwise(F.lit(0)))
            .withColumn("clean_days_employed", F.when(sentinel, F.lit(None).cast("int")).otherwise(F.col("days_employed")))
            .withColumn("age_years", F.round(age, 2))
            .withColumn("age_band",
                        F.when(~age_valid, F.lit(None).cast("string"))
                        .when(age < 25, "<25").when(age < 35, "25-34").when(age < 45, "35-44")
                        .when(age < 55, "45-54").otherwise("55+"))
            .withColumn("income_band",
                        F.when(F.col("amt_income_total").isNull(), "Unknown")
                        .when(F.col("amt_income_total") < 100000, "<100000")
                        .when(F.col("amt_income_total") < 150000, "100000-149999")
                        .when(F.col("amt_income_total") < 200000, "150000-199999")
                        .when(F.col("amt_income_total") < 300000, "200000-299999")
                        .otherwise(">=300000"))
            .withColumn("education_segment",
                        F.when(F.col("name_education_type").isin(EDU_ENUM), F.col("name_education_type"))
                        .otherwise("Other"))
            .withColumn("region_rating_segment",
                        F.when(F.col("region_rating_client").isin(1, 2, 3),
                               F.col("region_rating_client").cast("string"))
                        .otherwise(F.lit(None).cast("string")))
            .withColumn("cash_loan_flag", F.when(F.col("name_contract_type") == "Cash loans", 1).otherwise(0))
            .withColumn("annuity_income_eligible_flag",
                        F.when(F.col("amt_annuity").isNotNull() & F.col("amt_income_total").isNotNull()
                               & (F.col("amt_income_total") > 0), 1).otherwise(0))
        )
        app_stats = app_dwd.agg(
            F.count(F.lit(1)).alias("rows_out"),
            F.sum("target").alias("default_cnt"),
            F.sum(F.when(F.col("target") == 0, 1).otherwise(0)).alias("target0_cnt"),
            F.sum(F.when(F.col("target") == 1, 1).otherwise(0)).alias("target1_cnt"),
            F.sum("employment_sentinel_flag").alias("sentinel_rows"),
            F.sum(F.when(F.col("employment_sentinel_flag") == 1, 1).otherwise(0)).alias("sentinel_flag_rows"),
            F.sum(F.when(F.col("clean_days_employed").isNull(), 1).otherwise(0)).alias("clean_days_employed_null_rows"),
            F.sum(F.when((F.col("employment_sentinel_flag") == 0) & F.col("clean_days_employed").isNull(), 1).otherwise(0)).alias("nonsentinel_null_days"),
            F.sum(F.when((F.col("employment_sentinel_flag") == 0) & (F.col("days_employed") > 0), 1).otherwise(0)).alias("nonsentinel_positive_days"),
            F.sum(F.when(~age_valid, 1).otherwise(0)).alias("age_invalid_rows"),
            F.sum(F.when(F.col("age_band").isNull(), 1).otherwise(0)).alias("age_band_excluded_rows"),
            F.sum(F.when(F.col("region_rating_segment").isNull(), 1).otherwise(0)).alias("region_invalid_rows"),
            F.sum(F.when(F.col("education_segment") == "Other", 1).otherwise(0)).alias("education_other_rows"),
            F.sum(F.when(F.col("income_band") == "Unknown", 1).otherwise(0)).alias("income_unknown_rows"),
            F.sum(F.when(F.col("annuity_income_eligible_flag") == 1, 1).otherwise(0)).alias("annuity_income_eligible_cnt"),
            F.sum(F.col("amt_credit").cast(T.DecimalType(38, 2))).alias("sum_amt_credit"),
            F.sum(F.when(F.col("annuity_income_eligible_flag") == 1, F.col("amt_annuity").cast(T.DecimalType(38, 2)))).alias("sum_elig_annuity"),
            F.sum(F.when(F.col("annuity_income_eligible_flag") == 1, F.col("amt_income_total").cast(T.DecimalType(38, 2)))).alias("sum_elig_income"),
        ).collect()[0]
        audits["application"] = {
            "od_rows": rows_read_ods["application"],
            **a_audit,
            "scope_excluded_rows": int(excluded),
            "scope_rule": "TARGET IN (0,1) AND AMT_CREDIT > 0",
            "rows_out": int(app_stats["rows_out"]),
            "target0_cnt": int(app_stats["target0_cnt"]),
            "target1_cnt": int(app_stats["target1_cnt"]),
            "default_cnt": int(app_stats["default_cnt"]),
            "sentinel_value": SENTINEL_DAYS_EMPLOYED,
            "sentinel_rows": int(app_stats["sentinel_rows"]),
            "sentinel_flag_rows": int(app_stats["sentinel_flag_rows"]),
            "clean_days_employed_null_rows": int(app_stats["clean_days_employed_null_rows"]),
            "nonsentinel_null_days": int(app_stats["nonsentinel_null_days"]),
            "nonsentinel_positive_days": int(app_stats["nonsentinel_positive_days"]),
            "sentinel_leak_rows": int(app_stats["sentinel_rows"] - app_stats["sentinel_flag_rows"]),
            "age_invalid_rows": int(app_stats["age_invalid_rows"]),
            "age_band_excluded_rows": int(app_stats["age_band_excluded_rows"]),
            "region_invalid_rows": int(app_stats["region_invalid_rows"]),
            "education_other_rows": int(app_stats["education_other_rows"]),
            "income_unknown_rows": int(app_stats["income_unknown_rows"]),
            "annuity_income_eligible_cnt": int(app_stats["annuity_income_eligible_cnt"]),
            "sum_amt_credit": dec_str(app_stats["sum_amt_credit"]),
            "sum_elig_annuity": dec_str(app_stats["sum_elig_annuity"]),
            "sum_elig_income": dec_str(app_stats["sum_elig_income"]),
        }
        app_target = emit("dwd_application", app_dwd, "DWD", APP_SUM_COLS)

        # ---------- DWD bureau ----------
        bur_dedup, b_audit = dedupe_deterministic(df_bur_raw, ["sk_id_bureau"])
        bur_dwd = trim_cols(bur_dedup, BUREAU_TRIM_COLS)
        audits["bureau"] = {"od_rows": rows_read_ods["bureau"], **b_audit, "rows_out": int(b_audit["rows_kept"])}
        bur_target = emit("dwd_bureau", bur_dwd, "DWD", BUREAU_SUM_COLS)

        # ---------- DWD previous_application ----------
        prev_dedup, p_audit = dedupe_deterministic(df_prev_raw, ["sk_id_prev"])
        prev_dwd = trim_cols(prev_dedup, PREV_TRIM_COLS)
        prev_status_enum = ["Approved", "Refused", "Canceled", "Unused offer"]
        prev_stats = prev_dwd.agg(
            F.count(F.lit(1)).alias("rows_out"),
            F.sum(F.when(~F.col("name_contract_status").isin(prev_status_enum), 1).otherwise(0)).alias("unknown_status_rows"),
            F.sum(F.when(F.col("name_contract_status") == "Refused", 1).otherwise(0)).alias("refused_cnt"),
        ).collect()[0]
        audits["previous_application"] = {
            "od_rows": rows_read_ods["previous_application"], **p_audit,
            "rows_out": int(prev_stats["rows_out"]),
            "unknown_status_rows": int(prev_stats["unknown_status_rows"]),
            "refused_cnt": int(prev_stats["refused_cnt"]),
            "status_enum": prev_status_enum,
        }
        prev_target = emit("dwd_previous_application", prev_dwd, "DWD", PREV_SUM_COLS)

        # ---------- DWD installments_payments (DPD rules) ----------
        inst_dedup, i_audit = dedupe_deterministic(
            df_inst_raw, ["sk_id_prev", "num_instalment_number", "num_instalment_version"])
        zero = F.lit(0).cast("decimal(12,1)")
        dpd_raw = F.coalesce(F.col("days_entry_payment"), zero) - F.col("days_instalment")
        inst_dwd = (
            inst_dedup
            .withColumn("dpd_days", dpd_raw.cast("decimal(18,4)"))
            .withColumn("is_due", F.when(F.col("days_instalment") <= 0, 1).otherwise(0))
            .withColumn("payment_missing_flag", F.when(F.col("days_entry_payment").isNull(), 1).otherwise(0))
        )
        inst_dwd = (
            inst_dwd
            .withColumn("dpd_pos_flag", F.when((F.col("is_due") == 1) & (F.col("dpd_days") > 0), 1).otherwise(0))
            .withColumn("dpd30_flag", F.when((F.col("is_due") == 1) & (F.col("dpd_days") >= 30), 1).otherwise(0))
        )
        inst_stats = inst_dwd.agg(
            F.count(F.lit(1)).alias("rows_out"),
            F.sum("is_due").alias("due_rows"),
            F.sum(F.when(F.col("is_due") == 0, 1).otherwise(0)).alias("not_due_rows"),
            F.sum("dpd_pos_flag").alias("dpd_pos_rows"),
            F.sum("dpd30_flag").alias("dpd30_rows"),
            F.sum(F.when((F.col("is_due") == 1) & (F.col("days_entry_payment").isNull()), 1).otherwise(0)).alias("due_null_entry_rows"),
            F.sum(F.when(F.abs(F.col("dpd_days") - (F.coalesce(F.col("days_entry_payment"), zero) - F.col("days_instalment")).cast("decimal(18,4)")) > 0, 1).otherwise(0)).alias("dpd_formula_bad_rows"),
            F.sum(F.when((F.col("is_due") == 1) & (F.col("days_instalment") > 0), 1).otherwise(0)).alias("is_due_flag_bad_rows"),
            F.sum(F.when((F.col("dpd30_flag") == 1) & (F.col("dpd_pos_flag") != 1), 1).otherwise(0)).alias("dpd30_without_pos_rows"),
            F.sum(F.col("amt_instalment").cast(T.DecimalType(38, 2))).alias("sum_amt_instalment"),
            F.sum(F.col("amt_payment").cast(T.DecimalType(38, 2))).alias("sum_amt_payment"),
            F.min(F.when(F.col("is_due") == 1, F.col("dpd_days"))).alias("min_due_dpd"),
            F.max(F.when(F.col("is_due") == 1, F.col("dpd_days"))).alias("max_due_dpd"),
        ).collect()[0]
        audits["installments_payments"] = {
            "od_rows": rows_read_ods["installments_payments"], **i_audit,
            "rows_out": int(inst_stats["rows_out"]),
            "due_rows": int(inst_stats["due_rows"]),
            "not_due_rows": int(inst_stats["not_due_rows"]),
            "dpd_pos_rows": int(inst_stats["dpd_pos_rows"]),
            "dpd30_rows": int(inst_stats["dpd30_rows"]),
            "due_null_entry_rows": int(inst_stats["due_null_entry_rows"]),
            "dpd_formula_bad_rows": int(inst_stats["dpd_formula_bad_rows"]),
            "is_due_flag_bad_rows": int(inst_stats["is_due_flag_bad_rows"]),
            "dpd30_without_pos_rows": int(inst_stats["dpd30_without_pos_rows"]),
            "min_due_dpd": str(inst_stats["min_due_dpd"]),
            "max_due_dpd": str(inst_stats["max_due_dpd"]),
            "sum_amt_instalment": dec_str(inst_stats["sum_amt_instalment"]),
            "sum_amt_payment": dec_str(inst_stats["sum_amt_payment"]),
        }
        inst_target = emit("dwd_installments_payments", inst_dwd, "DWD", INST_SUM_COLS)

        # ---------- DWD channel_events (real core-only batches have no channel source) ----------
        chan_target = None
        if core_only:
            audits["channel_events"] = {"mode": "NOT_APPLICABLE_CORE_ONLY", "rows_out": 0}
        else:
            chan_dedup, c_audit = dedupe_deterministic(df_chan_raw, ["event_id"])
            chan_dwd = trim_cols(chan_dedup, CHANNEL_TRIM_COLS)
            audits["channel_events"] = {"od_rows": rows_read_ods["channel_events"], **c_audit,
                                        "rows_out": int(c_audit["rows_kept"])}
            chan_target = emit("dwd_channel_events", chan_dwd, "DWD", ())

        # ---------- read back staged DWD (keeps lineage short, memory low) ----------
        a_keys = sc.read_parquet_dir(spark, app_target).select("sk_id_curr").cache()
        set_a = sc.read_parquet_dir(spark, app_target).select(
            "sk_id_curr", "target", "amt_credit", "amt_annuity", "amt_income_total",
            "name_contract_type", "name_education_type", "region_rating_client", "days_birth",
            "cash_loan_flag", "annuity_income_eligible_flag", "age_years", "age_band", "income_band",
            "education_segment", "region_rating_segment", "employment_sentinel_flag",
            "clean_days_employed", "code_gender", "flag_own_car", "flag_own_realty", "cnt_children",
            "name_family_status", "name_income_type", "name_housing_type", "occupation_type",
            "days_employed", "amt_goods_price", "batch_id", "data_origin", "evidence_label",
        )
        bur_dwd = sc.read_parquet_dir(spark, bur_target)
        prev_dwd = sc.read_parquet_dir(spark, prev_target)
        inst_dwd = sc.read_parquet_dir(spark, inst_target)
        chan_dwd = None if core_only else sc.read_parquet_dir(spark, chan_target)

        orphans = {
            "bureau": bur_dwd.join(a_keys, "sk_id_curr", "left_anti").count(),
            "previous_application": prev_dwd.join(a_keys, "sk_id_curr", "left_anti").count(),
            "installments_payments": inst_dwd.join(a_keys, "sk_id_curr", "left_anti").count(),
            "channel_events": 0 if core_only else chan_dwd.join(a_keys, "sk_id_curr", "left_anti").count(),
        }
        audits["orphans_vs_application_scope_A"] = orphans
        audits["distinct_customers"] = {
            "bureau": bur_dwd.join(a_keys, "sk_id_curr", "left_semi").select("sk_id_curr").distinct().count(),
            "previous_application": prev_dwd.join(a_keys, "sk_id_curr", "left_semi").select("sk_id_curr").distinct().count(),
            "installments_payments": inst_dwd.join(a_keys, "sk_id_curr", "left_semi").select("sk_id_curr").distinct().count(),
            "channel_events": 0 if core_only else chan_dwd.join(a_keys, "sk_id_curr", "left_semi").select("sk_id_curr").distinct().count(),
        }

        # ---------- 1:N -> 1:1 pre-aggregations per SK_ID_CURR (anti fan-out core) ----------
        bur_scope = bur_dwd.join(a_keys, "sk_id_curr", "left_semi")
        agg_bureau = bur_scope.groupBy("sk_id_curr").agg(
            F.count(F.lit(1)).cast("bigint").alias("bureau_record_cnt"),
            F.countDistinct(F.when(F.col("credit_active") == "Active", F.col("sk_id_bureau"))).cast("bigint").alias("active_account_cnt"),
            F.max("credit_day_overdue").alias("credit_day_overdue_max"),
            F.max(F.when(F.col("credit_day_overdue") > 0, 1).otherwise(0)).cast("int").alias("bureau_has_overdue"),
            F.sum(F.col("amt_credit_sum").cast(T.DecimalType(38, 2))).alias("bureau_amt_credit_sum_total"),
            F.sum(F.col("amt_credit_sum_debt").cast(T.DecimalType(38, 2))).alias("bureau_amt_debt_total"),
            F.sum(F.col("amt_credit_sum_overdue").cast(T.DecimalType(38, 2))).alias("bureau_amt_overdue_total"),
        )
        prev_scope = prev_dwd.join(a_keys, "sk_id_curr", "left_semi")
        agg_prev = prev_scope.groupBy("sk_id_curr").agg(
            F.count(F.lit(1)).cast("bigint").alias("prev_app_cnt"),
            F.sum(F.when(F.col("name_contract_status") == "Refused", 1).otherwise(0)).cast("bigint").alias("prev_refused_cnt"),
            F.sum(F.when(F.col("name_contract_status") == "Approved", 1).otherwise(0)).cast("bigint").alias("prev_approved_cnt"),
            F.sum(F.when(F.col("name_contract_status") == "Canceled", 1).otherwise(0)).cast("bigint").alias("prev_canceled_cnt"),
            F.sum(F.when(F.col("name_contract_status") == "Unused offer", 1).otherwise(0)).cast("bigint").alias("prev_unused_cnt"),
            F.sum(F.when(~F.col("name_contract_status").isin(prev_status_enum), 1).otherwise(0)).cast("bigint").alias("prev_unknown_status_cnt"),
            F.sum(F.col("amt_credit").cast(T.DecimalType(38, 2))).alias("prev_amt_credit_total"),
        )
        inst_scope = inst_dwd.join(a_keys, "sk_id_curr", "left_semi")
        agg_inst = inst_scope.groupBy("sk_id_curr").agg(
            F.count(F.lit(1)).cast("bigint").alias("total_instalment_cnt"),
            F.sum(F.when(F.col("is_due") == 1, 1).otherwise(0)).cast("bigint").alias("due_instalment_cnt"),
            F.sum("dpd_pos_flag").cast("bigint").alias("due_dpd_pos_cnt"),
            F.sum("dpd30_flag").cast("bigint").alias("due_dpd30_cnt"),
            F.max(F.when(F.col("is_due") == 1, F.col("dpd_days"))).alias("max_due_dpd_days"),
        )
        if core_only:
            agg_chan = a_keys.select("sk_id_curr").withColumn(
                "channel_event_cnt", F.lit(0).cast("bigint")
            ).withColumn(
                "distinct_channel_cnt", F.lit(0).cast("int")
            ).withColumn(
                "avg_prelim_score", F.lit(None).cast("double")
            ).withColumn(
                "max_event_day_offset", F.lit(0).cast("int")
            )
        else:
            chan_scope = chan_dwd.join(a_keys, "sk_id_curr", "left_semi")
            agg_chan = chan_scope.groupBy("sk_id_curr").agg(
                F.count(F.lit(1)).cast("bigint").alias("channel_event_cnt"),
                F.countDistinct("channel").cast("int").alias("distinct_channel_cnt"),
                F.round(F.avg("prelim_score"), 6).alias("avg_prelim_score"),
                F.max("event_day_offset").cast("int").alias("max_event_day_offset"),
            )
        emit("dwd_preagg_bureau", agg_bureau, "DWD_PREAGG")
        emit("dwd_preagg_previous_application", agg_prev, "DWD_PREAGG")
        emit("dwd_preagg_installments_payments", agg_inst, "DWD_PREAGG")
        if not core_only:
            emit("dwd_preagg_channel_events", agg_chan, "DWD_PREAGG")

        # ---------- dwd_client_wide: exactly 1 row per A customer ----------
        app_core = set_a
        wide = (
            app_core
            .join(agg_bureau, "sk_id_curr", "left")
            .join(agg_prev, "sk_id_curr", "left")
            .join(agg_inst, "sk_id_curr", "left")
            .join(agg_chan, "sk_id_curr", "left")
            .withColumn("bureau_covered_flag", F.when(F.col("bureau_record_cnt").isNotNull(), 1).otherwise(0))
            .withColumn("prev_covered_flag", F.when(F.col("prev_app_cnt").isNotNull(), 1).otherwise(0))
            .withColumn("instalment_covered_flag", F.when(F.col("total_instalment_cnt").isNotNull(), 1).otherwise(0))
            .withColumn("channel_covered_flag", F.lit(0) if core_only else F.when(F.col("channel_event_cnt").isNotNull(), 1).otherwise(0))
        )
        for c in ("bureau_record_cnt", "active_account_cnt", "bureau_has_overdue", "prev_app_cnt",
                  "prev_refused_cnt", "prev_approved_cnt", "prev_canceled_cnt", "prev_unused_cnt",
                  "prev_unknown_status_cnt", "total_instalment_cnt", "due_instalment_cnt",
                  "due_dpd_pos_cnt", "due_dpd30_cnt", "channel_event_cnt", "distinct_channel_cnt",
                  "max_event_day_offset"):
            wide = wide.withColumn(c, F.coalesce(F.col(c), F.lit(0)))
        for c in ("bureau_amt_credit_sum_total", "bureau_amt_debt_total", "bureau_amt_overdue_total",
                  "prev_amt_credit_total"):
            wide = wide.withColumn(c, F.coalesce(F.col(c), F.lit(Decimal("0.00")).cast("decimal(38,2)")))
        wide_cols = WIDE_APP_COLS + [
            "bureau_covered_flag", "bureau_record_cnt", "active_account_cnt", "credit_day_overdue_max",
            "bureau_has_overdue", "bureau_amt_credit_sum_total", "bureau_amt_debt_total",
            "bureau_amt_overdue_total", "prev_covered_flag", "prev_app_cnt", "prev_refused_cnt",
            "prev_approved_cnt", "prev_canceled_cnt", "prev_unused_cnt", "prev_unknown_status_cnt",
            "prev_amt_credit_total", "instalment_covered_flag", "total_instalment_cnt",
            "due_instalment_cnt", "due_dpd_pos_cnt", "due_dpd30_cnt", "max_due_dpd_days",
            "channel_covered_flag", "channel_event_cnt", "distinct_channel_cnt", "avg_prelim_score",
            "max_event_day_offset", "batch_id", "data_origin", "evidence_label",
        ]
        wide = wide.select(*wide_cols)
        wide_target = emit("dwd_client_wide", wide, "DWD_WIDE", ("amt_credit",))

        # ---------- fan-out guard invariants ----------
        wide_stats = sc.read_parquet_dir(spark, wide_target).agg(
            F.count(F.lit(1)).alias("rows"),
            F.countDistinct("sk_id_curr").alias("distinct_customers"),
            F.sum(F.col("amt_credit").cast(T.DecimalType(38, 2))).alias("sum_amt_credit"),
            F.sum("target").alias("default_cnt"),
            F.sum("active_account_cnt").alias("sum_active_accounts"),
            F.sum("bureau_covered_flag").alias("bureau_covered_cnt"),
            F.sum("due_instalment_cnt").alias("due_instalment_cnt"),
            F.sum("due_dpd_pos_cnt").alias("due_dpd_pos_cnt"),
            F.sum("due_dpd30_cnt").alias("due_dpd30_cnt"),
            F.sum("prev_app_cnt").alias("prev_app_cnt"),
            F.sum("prev_refused_cnt").alias("prev_refused_cnt"),
            F.sum("bureau_has_overdue").alias("bureau_overdue_clients"),
        ).collect()[0]
        a_rows = int(app_stats["rows_out"])
        fanout_guard = {
            "application_scope_a_rows": a_rows,
            "dwd_client_wide_rows": int(wide_stats["rows"]),
            "dwd_client_wide_distinct_customers": int(wide_stats["distinct_customers"]),
            "one_row_per_customer": int(wide_stats["rows"]) == int(wide_stats["distinct_customers"]) == a_rows,
            "application_sum_amt_credit": dec_str(app_stats["sum_amt_credit"]),
            "dwd_client_wide_sum_amt_credit": dec_str(wide_stats["sum_amt_credit"]),
            "sum_amt_credit_diff": dec_str(app_stats["sum_amt_credit"] - wide_stats["sum_amt_credit"]),
            "sum_amt_credit_equal": app_stats["sum_amt_credit"] == wide_stats["sum_amt_credit"],
            "child_rows_preaggregated": rows_read_ods["bureau"] + rows_read_ods["previous_application"]
            + rows_read_ods["installments_payments"] + rows_read_ods["channel_events"],
            "preagg_rows_total": None,
            "wide_metric_sums": {
                "default_cnt": int(wide_stats["default_cnt"]),
                "sum_active_accounts": int(wide_stats["sum_active_accounts"]),
                "bureau_covered_cnt": int(wide_stats["bureau_covered_cnt"]),
                "bureau_overdue_clients": int(wide_stats["bureau_overdue_clients"]),
                "due_instalment_cnt": int(wide_stats["due_instalment_cnt"]),
                "due_dpd_pos_cnt": int(wide_stats["due_dpd_pos_cnt"]),
                "due_dpd30_cnt": int(wide_stats["due_dpd30_cnt"]),
                "prev_app_cnt": int(wide_stats["prev_app_cnt"]),
                "prev_refused_cnt": int(wide_stats["prev_refused_cnt"]),
            },
        }
        if not fanout_guard["one_row_per_customer"]:
            errors.append("fan-out guard failed: dwd_client_wide rows != distinct customers != A rows")
        if not fanout_guard["sum_amt_credit_equal"]:
            errors.append(f"fan-out guard failed: sum(AMT_CREDIT) diff {fanout_guard['sum_amt_credit_diff']}")

        a_keys.unpersist()

        # Spark work is finished. In --phase spark mode we only persist the stage spec and exit:
        # the JVM dies with this process, and a separate pure-Python publish process then does
        # the pyarrow fingerprint + atomic publish without any JVM heap alive (peak < 85% limit).
        spark.stop()
        spark = None
        if args.phase == "spark":
            spec_path = staging_root / "dwd_stage_spec.json"
            spec = {
                "batch_id": batch_id, "run_tag": run_tag, "app_id": app_id, "ui_url": ui_url,
                "pending": [{"name": it["name"], "staging": str(it["staging"]), "layer": it["layer"],
                             "sum_cols": list(it["sum_cols"]), "exclude_cols": list(it["exclude_cols"]),
                             "extra_manifest": it["extra_manifest"]} for it in pending],
                "rows_read_ods": rows_read_ods, "audits": audits, "fanout_guard": fanout_guard,
                "ods_manifest_rows": {k: v.get("rows") for k, v in ods_manifests.items()},
            }
            spec_path.write_text(json.dumps(sc.json_safe(spec), ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            sc.write_result(args.out, {"job": "spark_dwd", "phase": "spark", "status": "STAGED",
                                       "stage_spec": str(spec_path), "batch_id": batch_id, "run_tag": run_tag})
            return 0

        for item in pending:
            name, staging = item["name"], item["staging"]
            fp = sc.fingerprint(staging, exclude_cols=item["exclude_cols"], sum_columns=item["sum_cols"])
            manifest = {
                "manifest_version": "warehouse_partition_manifest.v1",
                "layer": item["layer"],
                "table": name,
                "batch_id": batch_id,
                "data_origin": sc.ORIGIN,
                "evidence_label": sc.LABEL,
                "run_tag": run_tag,
                "spark_application_id": app_id,
                "rows": fp["rows"],
                "columns": fp["columns"],
                "column_count": fp["column_count"],
                "file_count": fp["file_count"],
                "logical_content_sha256": fp["logical_content_sha256"],
                "hash_exclude_columns": fp["hash_exclude_columns"],
                "amount_sums": fp["amount_sums"],
            }
            if item["extra_manifest"]:
                manifest.update(item["extra_manifest"])
            target = sc.DWD_ROOT / name / f"batch_id={batch_id}"
            pub = sc.publish_partition(staging, target, manifest)
            outputs[name] = {**manifest, "target": pub["target"],
                             "replaced_existing_partition": pub["replaced_existing_partition"],
                             "published_at": pub["published_at"]}
            sc.log("dwd", f"published {name}", table=name, rows=fp["rows"], run_tag=run_tag)

        fanout_guard["preagg_rows_total"] = sum(
            outputs[t]["rows"] for t in ("dwd_preagg_bureau", "dwd_preagg_previous_application",
                                         "dwd_preagg_installments_payments", "dwd_preagg_channel_events")
            if t in outputs)
        dwd_names = [t for t in ("dwd_application", "dwd_bureau", "dwd_previous_application",
                                 "dwd_installments_payments", "dwd_channel_events") if t in outputs]
        rows_written_dwd = sum(outputs[t]["rows"] for t in dwd_names)
        result = {
            "job": "spark_dwd", "status": "SUCCEEDED" if not errors else "FAILED",
            "batch_id": batch_id, "run_tag": run_tag, "data_origin": sc.ORIGIN, "evidence_label": sc.LABEL,
            "core_only": core_only,
            "spark_application_id": app_id,
            "spark_ui_url": ui_url,
            "rows_read_ods": rows_read_ods, "rows_read_ods_total": sum(rows_read_ods.values()),
            "rows_written_dwd_total": rows_written_dwd,
            "dwd_rows": {t: outputs[t]["rows"] for t in dwd_names},
            "audits": audits, "fanout_guard": fanout_guard, "outputs": outputs,
            "ods_manifest_rows": {k: v.get("rows") for k, v in ods_manifests.items()},
            "errors": errors,
            "duration_sec": round(time.time() - t0, 2),
        }
    except Exception as exc:  # noqa: BLE001
        import traceback
        traceback.print_exc()
        errors.append(f"{type(exc).__name__}: {str(exc)[:700]}")
        result = {"job": "spark_dwd", "status": "FAILED", "batch_id": batch_id, "run_tag": run_tag,
                  "data_origin": sc.ORIGIN, "evidence_label": sc.LABEL, "errors": errors,
                  "outputs": outputs, "audits": audits, "duration_sec": round(time.time() - t0, 2)}
    finally:
        try:
            spark.stop()
        except Exception:  # noqa: BLE001
            pass
    sc.write_result(args.out, result)
    sc.log("dwd", "job finished", status=result["status"], errors=errors)
    return 0 if result["status"] == "SUCCEEDED" else 1


if __name__ == "__main__":
    raise SystemExit(main())