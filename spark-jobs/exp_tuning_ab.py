#!/usr/bin/env python3
"""T4 Spark A/B tuning benchmark (same DWS-segment workload, two configs).

Baseline : AQE off, Broadcast off (autoBroadcastJoinThreshold=-1), shuffle.partitions=200,
           no output coalescing -> many small files.
Optimized: AQE on (+ coalescePartitions), Broadcast on (10MB), shuffle.partitions=8,
           output coalesce(1) -> compact files.

Real measured metrics (local[2], single machine inside fin-etl): wall time, Spark REST
stage count, shuffle write/read bytes, output file count, output logical hash.
"""
from __future__ import annotations

import argparse
import shutil
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import spark_common as sc  # noqa: E402
from job_ads import CLIENT_METRIC_COLS, add_rates, metric_agg_exprs  # noqa: E402

from pyspark.sql import functions as F, types as T  # noqa: E402

MODE_CONF = {
    "baseline": {
        "spark.sql.adaptive.enabled": "false",
        "spark.sql.adaptive.coalescePartitions.enabled": "false",
        "spark.sql.autoBroadcastJoinThreshold": "-1",
        "spark.sql.shuffle.partitions": "200",
    },
    "optimized": {
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.sql.autoBroadcastJoinThreshold": "10485760",
        "spark.sql.shuffle.partitions": "8",
    },
}
DIM_ROWS = (
    [("AGE_BAND", v) for v in ("<25", "25-34", "35-44", "45-54", "55+")]
    + [("INCOME_BAND", v) for v in ("<100000", "100000-149999", "150000-199999", "200000-299999", ">=300000", "Unknown")]
    + [("EDUCATION", v) for v in ("Higher education", "Secondary / secondary special", "Incomplete higher",
                                   "Lower secondary", "Academic degree", "Other")]
    + [("REGION_RATING", v) for v in ("1", "2", "3")]
)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--batch-id", default=sc.DEFAULT_BATCH)
    ap.add_argument("--run-tag", default="RUN1")
    ap.add_argument("--mode", choices=["baseline", "optimized"], required=True)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    batch_id, run_tag, mode = args.batch_id, args.run_tag, args.mode
    spark = sc.build_spark(f"finrisk-t4-bench-{mode}", overrides=MODE_CONF[mode])
    out_dir = sc.STATE_ROOT / "bench" / run_tag / mode
    if out_dir.exists():
        shutil.rmtree(out_dir)
    result: dict = {"experiment": "tuning_ab", "mode": mode, "batch_id": batch_id, "run_tag": run_tag,
                    "execution_scope": "local[2] single container (fin-etl, driver 1536m)",
                    "spark_conf": MODE_CONF[mode], "data_origin": sc.ORIGIN, "evidence_label": sc.LABEL}
    try:
        dwd_dir = sc.DWD_ROOT / "dwd_client_wide" / f"batch_id={batch_id}"
        t0 = time.perf_counter()
        wide = sc.read_parquet_dir(spark, dwd_dir).select(
            *CLIENT_METRIC_COLS, "age_band", "income_band", "education_segment", "region_rating_segment")
        seg_rows = F.array(
            F.when(F.col("age_band").isNotNull(), F.struct(F.lit("AGE_BAND").alias("segment_type"), F.col("age_band").alias("segment_value"))),
            F.when(F.col("income_band").isNotNull(), F.struct(F.lit("INCOME_BAND").alias("segment_type"), F.col("income_band").alias("segment_value"))),
            F.when(F.col("education_segment").isNotNull(), F.struct(F.lit("EDUCATION").alias("segment_type"), F.col("education_segment").alias("segment_value"))),
            F.when(F.col("region_rating_segment").isNotNull(), F.struct(F.lit("REGION_RATING").alias("segment_type"), F.col("region_rating_segment").alias("segment_value"))),
        )
        stacked = (wide.withColumn("_seg", F.explode(seg_rows))
                   .select(*CLIENT_METRIC_COLS, F.col("_seg.segment_type").alias("segment_type"),
                           F.col("_seg.segment_value").alias("segment_value"))
                   .filter(F.col("segment_type").isNotNull() & F.col("segment_value").isNotNull()))
        seg = (stacked.groupBy("segment_type", "segment_value").agg(*metric_agg_exprs())
               .transform(add_rates).filter(F.col("apply_cnt") >= 50))
        dim = spark.createDataFrame(DIM_ROWS, schema=T.StructType([
            T.StructField("segment_type", T.StringType()), T.StructField("segment_value", T.StringType())]))
        out_df = (seg.join(dim, ["segment_type", "segment_value"], "inner")
                  .select("segment_type", "segment_value", "apply_cnt", "default_cnt", "default_rate",
                          "avg_credit_amt", "cash_loan_rate", "annuity_income_ratio",
                          "bureau_active_per_client", "bureau_overdue_client_rate",
                          "instalment_dpd_pos_rate", "instalment_dpd30_rate", "prev_refuse_rate",
                          "bureau_covered_cnt", "due_instalment_cnt", "prev_app_cnt")
                  .orderBy("segment_type", "segment_value"))
        if mode == "baseline":
            out_df.write.mode("overwrite").parquet(str(out_dir))
        else:
            out_df.coalesce(1).write.mode("overwrite").parquet(str(out_dir))
        wall = time.perf_counter() - t0
        metrics = sc.spark_metrics(spark)
        fp = sc.fingerprint(out_dir)
        result.update({
            "status": "SUCCEEDED",
            "wall_time_sec": round(wall, 4),
            "output_dir": str(out_dir),
            "output_rows": fp["rows"],
            "output_parquet_files": fp["file_count"],
            "output_total_files": len(list(out_dir.iterdir())),
            "output_logical_sha256": fp["logical_content_sha256"],
            "stage_count_total": metrics.get("stage_count_total"),
            "stage_count_completed": metrics.get("stage_count_completed"),
            "shuffle_write_bytes_total": metrics.get("shuffle_write_bytes_total"),
            "shuffle_read_bytes_total": metrics.get("shuffle_read_bytes_total"),
            "stages": metrics.get("stages", []),
            "spark_application_id": metrics.get("spark_application_id"),
        })
    except Exception as exc:  # noqa: BLE001
        result["status"] = "FAILED"
        result["error"] = f"{type(exc).__name__}: {exc}"
    finally:
        try:
            spark.stop()
        except Exception:  # noqa: BLE001
            pass
    sc.write_result(args.out, result)
    return 0 if result["status"] == "SUCCEEDED" else 1


if __name__ == "__main__":
    raise SystemExit(main())