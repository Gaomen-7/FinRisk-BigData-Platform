#!/usr/bin/env python3
"""FinRisk-BigData-Platform | T4 ADS/DWS staging build job (PySpark 3.5.3).

Reads DWD (dwd_client_wide / dwd_application) + ODS application manifest and builds
the three whitelist-shaped aggregate snapshots (Parquet staging layer; PG staging is
loaded afterwards by run_t4_pipeline.py; production risk_mart is NOT touched until
the T5 quality gate passes):

  ads_portfolio_risk_d  : [METRIC-001] ~ [METRIC-012] portfolio snapshot (1 row)
  dws_risk_segment_d    : METRIC-001 ~ METRIC-011 by 4 controlled single dimensions
                          (AGE_BAND / INCOME_BAND / EDUCATION / REGION_RATING),
                          small buckets merged to Other or suppressed, published apply_cnt >= 50
  ads_recon_check_d     : MSSQL_TO_RAW / RAW_TO_DWD / DWD_TO_ADS x
                          RECON-ROW-CNT / RECON-AMT-CREDIT (6 rows)

Exact Decimal -> NUMERIC scales follow docs/bank_risk_metrics.md section 6.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
import time
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import spark_common as sc  # noqa: E402

from pyspark.sql import functions as F, types as T  # noqa: E402

Q2 = Decimal("0.01")
STAT_DATE = sc.DEFAULT_STAT_DATE
PORTFOLIO_COLS = [
    "stat_date", "data_origin", "evidence_label", "apply_cnt", "default_cnt", "default_rate",
    "avg_credit_amt", "cash_loan_rate", "annuity_income_ratio", "bureau_active_per_client",
    "bureau_overdue_client_rate", "instalment_dpd_pos_rate", "instalment_dpd30_rate",
    "prev_refuse_rate", "recon_diff_rate", "bureau_covered_cnt", "due_instalment_cnt",
    "prev_app_cnt", "as_of_ts",
]
SEGMENT_COLS = [
    "stat_date", "segment_type", "segment_value", "data_origin", "evidence_label", "apply_cnt",
    "default_cnt", "default_rate", "avg_credit_amt", "cash_loan_rate", "annuity_income_ratio",
    "bureau_active_per_client", "bureau_overdue_client_rate", "instalment_dpd_pos_rate",
    "instalment_dpd30_rate", "prev_refuse_rate", "bureau_covered_cnt", "due_instalment_cnt",
    "prev_app_cnt", "as_of_ts",
]
RECON_COLS = [
    "stat_date", "source_system", "recon_rule_code", "source_cnt", "target_cnt", "cnt_diff",
    "source_amt", "target_amt", "amt_diff", "recon_status", "data_origin", "evidence_label",
    "as_of_ts",
]
SEGMENT_TYPES = ["AGE_BAND", "INCOME_BAND", "EDUCATION", "REGION_RATING"]
MIN_SEGMENT_CNT = 50
CLIENT_METRIC_COLS = [
    "target", "cash_loan_flag", "amt_credit", "amt_annuity", "amt_income_total",
    "annuity_income_eligible_flag", "active_account_cnt", "bureau_covered_flag",
    "bureau_has_overdue", "due_instalment_cnt", "due_dpd_pos_cnt", "due_dpd30_cnt",
    "prev_app_cnt", "prev_refused_cnt",
]


def metric_agg_exprs():
    d38 = T.DecimalType(38, 2)
    return [
        F.count(F.lit(1)).cast("bigint").alias("apply_cnt"),
        F.sum("target").cast("bigint").alias("default_cnt"),
        F.sum("cash_loan_flag").cast("bigint").alias("cash_loan_cnt"),
        F.sum(F.col("amt_credit").cast(d38)).alias("sum_amt_credit"),
        F.count("amt_credit").cast("bigint").alias("credit_nonnull_cnt"),
        F.sum(F.when(F.col("annuity_income_eligible_flag") == 1, F.col("amt_annuity").cast(d38))).alias("sum_elig_annuity"),
        F.sum(F.when(F.col("annuity_income_eligible_flag") == 1, F.col("amt_income_total").cast(d38))).alias("sum_elig_income"),
        F.count(F.when(F.col("annuity_income_eligible_flag") == 1, F.lit(1))).cast("bigint").alias("elig_cnt"),
        F.sum("active_account_cnt").cast("bigint").alias("sum_active_accounts"),
        F.sum("bureau_covered_flag").cast("bigint").alias("bureau_covered_cnt"),
        F.sum("bureau_has_overdue").cast("bigint").alias("bureau_overdue_clients"),
        F.sum("due_instalment_cnt").cast("bigint").alias("due_instalment_cnt"),
        F.sum("due_dpd_pos_cnt").cast("bigint").alias("due_dpd_pos_cnt"),
        F.sum("due_dpd30_cnt").cast("bigint").alias("due_dpd30_cnt"),
        F.sum("prev_app_cnt").cast("bigint").alias("prev_app_cnt"),
        F.sum("prev_refused_cnt").cast("bigint").alias("prev_refused_cnt"),
    ]


def ratio(num_col: str, den_col: str, out_type: str):
    """Decimal division at scale 16 -> cast to target NUMERIC scale (NULL when den == 0)."""
    num = F.col(num_col).cast("decimal(22,8)")
    den = F.col(den_col).cast("decimal(22,8)")
    return F.when(F.col(den_col) > 0, (num / den).cast(out_type)).otherwise(F.lit(None).cast(out_type))


def add_rates(stats_df):
    return (
        stats_df
        .withColumn("default_rate", ratio("default_cnt", "apply_cnt", "decimal(12,8)"))
        .withColumn("avg_credit_amt", ratio("sum_amt_credit", "credit_nonnull_cnt", "decimal(20,4)"))
        .withColumn("cash_loan_rate", ratio("cash_loan_cnt", "apply_cnt", "decimal(12,8)"))
        .withColumn("annuity_income_ratio", ratio("sum_elig_annuity", "sum_elig_income", "decimal(16,8)"))
        .withColumn("bureau_active_per_client", ratio("sum_active_accounts", "apply_cnt", "decimal(12,6)"))
        .withColumn("bureau_overdue_client_rate", ratio("bureau_overdue_clients", "bureau_covered_cnt", "decimal(12,8)"))
        .withColumn("instalment_dpd_pos_rate", ratio("due_dpd_pos_cnt", "due_instalment_cnt", "decimal(12,8)"))
        .withColumn("instalment_dpd30_rate", ratio("due_dpd30_cnt", "due_instalment_cnt", "decimal(12,8)"))
        .withColumn("prev_refuse_rate", ratio("prev_refused_cnt", "prev_app_cnt", "decimal(12,8)"))
    )


def main() -> int:
    ap = argparse.ArgumentParser(description="T4 ADS/DWS staging build job")
    ap.add_argument("--batch-id", default=sc.DEFAULT_BATCH)
    ap.add_argument("--stat-date", default=STAT_DATE)
    ap.add_argument("--run-tag", default="RUN1")
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    batch_id, stat_date, run_tag = args.batch_id, args.stat_date, args.run_tag
    t0 = time.time()
    spark = sc.build_spark(f"finrisk-t4-ads-{run_tag}")
    app_id = spark.sparkContext.applicationId
    staging_root = sc.new_staging_root(f"ads_{run_tag}")
    outputs: dict[str, dict] = {}
    errors: list[str] = []
    as_of_ts = sc.utc_now()
    pending: list[dict] = []

    def emit(name: str, df, root: Path, sum_cols: tuple[str, ...] = (), exclude_cols: tuple[str, ...] = ()) -> Path:
        """Write the Spark result to a private staging dir; fingerprint + publish happen after spark.stop()."""
        staging = staging_root / name
        sc.write_staged_parquet(df, staging)
        pending.append({"kind": "table", "name": name, "staging": staging, "root": root,
                        "sum_cols": sum_cols, "exclude_cols": exclude_cols,
                        "layer": "ADS" if name.startswith("ads_") else "DWS"})
        sc.log("ads", "staged", table=name, run_tag=run_tag)
        return staging

    try:
        dwd_dir = sc.DWD_ROOT / "dwd_client_wide" / f"batch_id={batch_id}"
        if not (dwd_dir / "_SUCCESS").is_file():
            raise RuntimeError(f"missing DWD wide partition: {dwd_dir}")
        dwd_app_dir = sc.DWD_ROOT / "dwd_application" / f"batch_id={batch_id}"
        ods_app_dir = sc.ODS_ROOT / "application" / f"batch_id={batch_id}"
        ods_manifest = json.loads((ods_app_dir / "manifest.json").read_text(encoding="utf-8"))

        wide = sc.read_parquet_dir(spark, dwd_dir).select(*CLIENT_METRIC_COLS, "age_band", "income_band",
                                                          "education_segment", "region_rating_segment")
        wide = wide.cache()

        # ---- recon stats (Spark aggregations; exact Decimal for amounts) ----
        ods_stats = sc.read_parquet_dir(spark, ods_app_dir).agg(
            F.count(F.lit(1)).cast("bigint").alias("rows"),
            F.sum(F.col("amt_credit").cast(T.DecimalType(38, 2))).alias("amt"),
        ).collect()[0]
        dwd_stats = sc.read_parquet_dir(spark, dwd_app_dir).agg(
            F.count(F.lit(1)).cast("bigint").alias("rows"),
            F.sum(F.col("amt_credit").cast(T.DecimalType(38, 2))).alias("amt"),
        ).collect()[0]

        # ---- portfolio aggregate ----
        p_stats = add_rates(wide.agg(*metric_agg_exprs())).collect()[0]
        ads_rows = int(p_stats["apply_cnt"])
        ads_amt = Decimal(p_stats["sum_amt_credit"]).quantize(Q2)
        src_rows = int(ods_manifest["rows"])
        src_amt = Decimal(ods_manifest["amount_sums"]["AMT_CREDIT"]).quantize(Q2)
        ods_rows, ods_amt = int(ods_stats["rows"]), Decimal(ods_stats["amt"]).quantize(Q2)
        dwd_rows, dwd_amt = int(dwd_stats["rows"]), Decimal(dwd_stats["amt"]).quantize(Q2)

        links = [
            ("MSSQL_TO_RAW", (src_rows, src_amt), (ods_rows, ods_amt)),
            ("RAW_TO_DWD", (ods_rows, ods_amt), (dwd_rows, dwd_amt)),
            ("DWD_TO_ADS", (dwd_rows, dwd_amt), (ads_rows, ads_amt)),
        ]
        recon_rows = []
        for link, (s_cnt, s_amt), (t_cnt, t_amt) in links:
            cnt_diff = s_cnt - t_cnt
            amt_diff = (s_amt - t_amt).quantize(Q2)
            status = "PASS" if (cnt_diff == 0 and amt_diff == Decimal("0.00")) else "FAIL"
            for rule in ("RECON-ROW-CNT", "RECON-AMT-CREDIT"):
                recon_rows.append({
                    "stat_date": stat_date, "source_system": link, "recon_rule_code": rule,
                    "source_cnt": s_cnt, "target_cnt": t_cnt, "cnt_diff": cnt_diff,
                    "source_amt": s_amt, "target_amt": t_amt, "amt_diff": amt_diff,
                    "recon_status": status, "data_origin": sc.ORIGIN, "evidence_label": sc.LABEL,
                    "as_of_ts": as_of_ts,
                })
        num = sum(abs(r["cnt_diff"]) for r in recon_rows
                  if r["recon_rule_code"] == "RECON-ROW-CNT")
        den = sum(r["source_cnt"] for r in recon_rows
                  if r["recon_rule_code"] == "RECON-ROW-CNT")
        recon_diff_rate = (Decimal(num) / Decimal(den)).quantize(Decimal("0.00000001"), rounding="ROUND_HALF_UP") \
            if den > 0 else Decimal("0.00000000")
        if any(r["recon_status"] != "PASS" for r in recon_rows):
            errors.append("reconciliation has non-PASS rows: " + json.dumps(
                [{k: str(r[k]) for k in ("source_system", "recon_rule_code", "cnt_diff", "amt_diff", "recon_status")}
                 for r in recon_rows if r["recon_status"] != "PASS"], ensure_ascii=False))

        # ---- portfolio DataFrame (Spark-computed rates) ----
        portfolio = (
            wide.agg(*metric_agg_exprs())
            .transform(add_rates)
            .withColumn("stat_date", F.lit(stat_date).cast("date"))
            .withColumn("data_origin", F.lit(sc.ORIGIN))
            .withColumn("evidence_label", F.lit(sc.LABEL))
            .withColumn("recon_diff_rate", F.lit(recon_diff_rate).cast("decimal(12,8)"))
            .withColumn("as_of_ts", F.lit(as_of_ts).cast("timestamp"))
            .select(*PORTFOLIO_COLS)
        )
        portfolio_row = portfolio.collect()[0].asDict()
        emit("ads_portfolio_risk_d", portfolio, sc.ADS_ROOT, ("avg_credit_amt",), ("as_of_ts",))

        # ---- recon DataFrame ----
        recon_schema = T.StructType([
            T.StructField("stat_date", T.StringType()), T.StructField("source_system", T.StringType()),
            T.StructField("recon_rule_code", T.StringType()), T.StructField("source_cnt", T.LongType()),
            T.StructField("target_cnt", T.LongType()), T.StructField("cnt_diff", T.LongType()),
            T.StructField("source_amt", T.DecimalType(38, 2)), T.StructField("target_amt", T.DecimalType(38, 2)),
            T.StructField("amt_diff", T.DecimalType(38, 2)), T.StructField("recon_status", T.StringType()),
            T.StructField("data_origin", T.StringType()), T.StructField("evidence_label", T.StringType()),
            T.StructField("as_of_ts", T.TimestampType()),
        ])
        recon_df = (
            spark.createDataFrame(recon_rows, schema=recon_schema)
            .withColumn("stat_date", F.col("stat_date").cast("date"))
            .select(*RECON_COLS)
        )
        emit("ads_recon_check_d", recon_df, sc.ADS_ROOT, (), ("as_of_ts",))

        # ---- DWS segments: 4 single dimensions only ----
        seg_rows = F.array(
            F.when(F.col("age_band").isNotNull(),
                   F.struct(F.lit("AGE_BAND").alias("segment_type"), F.col("age_band").alias("segment_value"))),
            F.when(F.col("income_band").isNotNull(),
                   F.struct(F.lit("INCOME_BAND").alias("segment_type"), F.col("income_band").alias("segment_value"))),
            F.when(F.col("education_segment").isNotNull(),
                   F.struct(F.lit("EDUCATION").alias("segment_type"), F.col("education_segment").alias("segment_value"))),
            F.when(F.col("region_rating_segment").isNotNull(),
                   F.struct(F.lit("REGION_RATING").alias("segment_type"), F.col("region_rating_segment").alias("segment_value"))),
        )
        stacked = (
            wide.withColumn("_seg", F.explode(seg_rows))
            .select(*CLIENT_METRIC_COLS, F.col("_seg.segment_type").alias("segment_type"),
                    F.col("_seg.segment_value").alias("segment_value"))
            .filter(F.col("segment_type").isNotNull() & F.col("segment_value").isNotNull())
            .cache()
        )
        bucket_counts = stacked.groupBy("segment_type", "segment_value").agg(
            F.count(F.lit(1)).cast("bigint").alias("apply_cnt")).collect()
        all_counts = {(r["segment_type"], r["segment_value"]): int(r["apply_cnt"]) for r in bucket_counts}
        small_pairs = [(t, v) for (t, v), c in all_counts.items()
                       if c < MIN_SEGMENT_CNT and v not in ("Other", "Unknown")]
        suppressed_pairs = [(t, v) for (t, v), c in all_counts.items()
                            if c < MIN_SEGMENT_CNT and v in ("Other", "Unknown")]
        # A small bucket is merged into "Other"; if the resulting "Other"
        # aggregate is still below MIN_SEGMENT_CNT it is dropped by the
        # published-segment threshold. Record it as SUPPRESSED (not merged)
        # so the audit identity SUM(published)+suppressed == apply_cnt holds.
        small_set = set(small_pairs)
        suppressed_set = set(suppressed_pairs)
        effective_other = {}
        for t in SEGMENT_TYPES:
            base_other = 0 if (t, "Other") in suppressed_set else all_counts.get((t, "Other"), 0)
            merged_in = sum(c for (tt, v), c in all_counts.items() if tt == t and (tt, v) in small_set)
            effective_other[t] = base_other + merged_in
        dropped_after_merge = [p for p in small_pairs if effective_other[p[0]] < MIN_SEGMENT_CNT]
        if dropped_after_merge:
            dropped_set = set(dropped_after_merge)
            small_pairs = [p for p in small_pairs if p not in dropped_set]
            suppressed_pairs = suppressed_pairs + dropped_after_merge
        pair_schema = T.StructType([T.StructField("segment_type", T.StringType()),
                                    T.StructField("segment_value", T.StringType())])
        small_df = spark.createDataFrame(small_pairs, schema=pair_schema).withColumn("_small", F.lit(1))
        supp_df = spark.createDataFrame(suppressed_pairs, schema=pair_schema).withColumn("_supp", F.lit(1))
        tagged = (
            stacked.join(small_df, ["segment_type", "segment_value"], "left")
            .withColumn("effective_value", F.when(F.col("_small") == 1, F.lit("Other")).otherwise(F.col("segment_value")))
            .drop("_small")
            .join(supp_df, ["segment_type", "segment_value"], "left")
            .filter(F.col("_supp").isNull()).drop("_supp")
        )
        seg_stats = (
            tagged.groupBy("segment_type", F.col("effective_value").alias("segment_value"))
            .agg(*metric_agg_exprs())
            .transform(add_rates)
            .filter(F.col("apply_cnt") >= MIN_SEGMENT_CNT)
            .withColumn("stat_date", F.lit(stat_date).cast("date"))
            .withColumn("data_origin", F.lit(sc.ORIGIN))
            .withColumn("evidence_label", F.lit(sc.LABEL))
            .withColumn("as_of_ts", F.lit(as_of_ts).cast("timestamp"))
            .select(*SEGMENT_COLS)
            .orderBy(F.col("segment_type").asc(), F.col("apply_cnt").desc(), F.col("segment_value").asc())
        )
        seg_staging = emit("dws_risk_segment_d", seg_stats, sc.DWS_ROOT, ("avg_credit_amt",), ("as_of_ts",))
        seg_rows_collected = sc.read_parquet_dir(spark, seg_staging).collect()

        # suppression audit (internal only, never whitelist)
        audit_rows = []
        for (t, v) in small_pairs:
            audit_rows.append({"stat_date": stat_date, "segment_type": t, "segment_value": v,
                               "apply_cnt": all_counts[(t, v)], "action": "MERGED_TO_OTHER"})
        for (t, v) in suppressed_pairs:
            audit_rows.append({"stat_date": stat_date, "segment_type": t, "segment_value": v,
                               "apply_cnt": all_counts[(t, v)], "action": "SUPPRESSED"})
        audit_schema = T.StructType([
            T.StructField("stat_date", T.StringType()), T.StructField("segment_type", T.StringType()),
            T.StructField("segment_value", T.StringType()), T.StructField("apply_cnt", T.LongType()),
            T.StructField("action", T.StringType())])
        audit_df = spark.createDataFrame(audit_rows, schema=audit_schema).withColumn("stat_date", F.col("stat_date").cast("date"))
        audit_staging = staging_root / "dws_segment_suppression_audit"
        sc.write_staged_parquet(audit_df, audit_staging)
        pending.append({"kind": "audit", "name": "dws_segment_suppression_audit", "staging": audit_staging})

        excluded_counts = {
            "age_band_null": int(wide.filter(F.col("age_band").isNull()).count()),
            "income_band_null": int(wide.filter(F.col("income_band").isNull()).count()),
            "education_segment_null": int(wide.filter(F.col("education_segment").isNull()).count()),
            "region_rating_segment_null": int(wide.filter(F.col("region_rating_segment").isNull()).count()),
        }
        suppressed_apply_cnt = sum(all_counts[p] for p in suppressed_pairs)
        merged_apply_cnt = sum(all_counts[p] for p in small_pairs)

        # Spark work is finished: stop the JVM before the pure-Python fingerprint/publish phase
        # so driver heap and pyarrow buffers never coexist in memory.
        spark.stop()
        spark = None

        for item in pending:
            staging = item["staging"]
            name = item["name"]
            if item["kind"] == "table":
                fp = sc.fingerprint(staging, exclude_cols=item["exclude_cols"], sum_columns=item["sum_cols"])
                manifest = {
                    "manifest_version": "warehouse_partition_manifest.v1",
                    "layer": item["layer"], "table": name, "batch_id": batch_id, "stat_date": stat_date,
                    "data_origin": sc.ORIGIN, "evidence_label": sc.LABEL, "run_tag": run_tag,
                    "spark_application_id": app_id,
                    "rows": fp["rows"], "columns": fp["columns"], "column_count": fp["column_count"],
                    "file_count": fp["file_count"], "logical_content_sha256": fp["logical_content_sha256"],
                    "hash_exclude_columns": fp["hash_exclude_columns"], "amount_sums": fp["amount_sums"],
                }
                target = item["root"] / name / f"stat_date={stat_date}" / f"batch_id={batch_id}"
                pub = sc.publish_partition(staging, target, manifest)
                outputs[name] = {**manifest, "target": pub["target"],
                                 "replaced_existing_partition": pub["replaced_existing_partition"],
                                 "published_at": pub["published_at"]}
            else:
                audit_fp = sc.fingerprint(staging)
                audit_target = sc.DWS_ROOT / "_audit" / "dws_segment_suppression_audit" / f"stat_date={stat_date}" / f"batch_id={batch_id}"
                sc.publish_partition(staging, audit_target, {
                    "manifest_version": "warehouse_partition_manifest.v1", "layer": "DWS_AUDIT",
                    "table": name, "batch_id": batch_id, "stat_date": stat_date,
                    "data_origin": sc.ORIGIN, "evidence_label": sc.LABEL, "run_tag": run_tag,
                    "spark_application_id": app_id,
                    "rows": audit_fp["rows"], "logical_content_sha256": audit_fp["logical_content_sha256"],
                    "columns": audit_fp["columns"],
                })
                outputs[name] = {
                    "rows": audit_fp["rows"], "target": str(audit_target),
                    "logical_content_sha256": audit_fp["logical_content_sha256"],
                    "columns": audit_fp["columns"],
                    "data_origin": sc.ORIGIN, "evidence_label": sc.LABEL,
                    "batch_id": batch_id, "stat_date": stat_date,
                }
            sc.log("ads", f"published {name}", table=name, rows=outputs[name]["rows"], run_tag=run_tag)

        segment_summary = {}
        for t in SEGMENT_TYPES:
            rs = [r for r in seg_rows_collected if r["segment_type"] == t]
            segment_summary[t] = {
                "bucket_count": len(rs),
                "apply_cnt_sum": int(sum(r["apply_cnt"] for r in rs)),
                "min_apply_cnt": int(min(r["apply_cnt"] for r in rs)) if rs else None,
                "buckets": {r["segment_value"]: int(r["apply_cnt"]) for r in rs},
            }
        result = {
            "job": "spark_ads", "status": "SUCCEEDED" if not errors else "FAILED",
            "batch_id": batch_id, "stat_date": stat_date, "run_tag": run_tag,
            "data_origin": sc.ORIGIN, "evidence_label": sc.LABEL, "as_of_ts": as_of_ts.isoformat(),
            "spark_application_id": app_id,
            "portfolio": {k: (format(v, "f") if isinstance(v, Decimal) else (v.isoformat() if isinstance(v, dt.datetime) else v))
                          for k, v in portfolio_row.items()},
            "recon": [{k: (format(v, "f") if isinstance(v, Decimal) else (v.isoformat() if isinstance(v, dt.datetime) else v))
                       for k, v in r.items()}
                      for r in recon_rows],
            "recon_diff_rate": format(recon_diff_rate, "f"),
            "segments": {
                "min_sample_threshold": MIN_SEGMENT_CNT,
                "segment_types": SEGMENT_TYPES,
                "published_rows": outputs["dws_risk_segment_d"]["rows"],
                "small_buckets_merged": small_pairs,
                "small_buckets_suppressed": suppressed_pairs,
                "merged_apply_cnt": merged_apply_cnt,
                "suppressed_apply_cnt": suppressed_apply_cnt,
                "summary": segment_summary,
                "excluded_from_segments": excluded_counts,
            },
            "outputs": outputs,
            "errors": errors,
            "duration_sec": round(time.time() - t0, 2),
        }
    except Exception as exc:  # noqa: BLE001
        import traceback
        traceback.print_exc()
        errors.append(f"{type(exc).__name__}: {str(exc)[:700]}")
        result = {"job": "spark_ads", "status": "FAILED", "batch_id": batch_id, "stat_date": stat_date,
                  "run_tag": run_tag, "data_origin": sc.ORIGIN, "evidence_label": sc.LABEL,
                  "errors": errors, "outputs": outputs, "duration_sec": round(time.time() - t0, 2)}
    finally:
        try:
            spark.stop()
        except Exception:  # noqa: BLE001
            pass
    sc.write_result(args.out, result)
    sc.log("ads", "job finished", status=result["status"], errors=errors)
    return 0 if result["status"] == "SUCCEEDED" else 1


if __name__ == "__main__":
    raise SystemExit(main())