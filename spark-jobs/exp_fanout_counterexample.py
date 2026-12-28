#!/usr/bin/env python3
"""T4 counter-example probe: naive direct 1:N join vs pre-aggregated 1:1 join.

Proves the anti-fan-out invariant with real numbers: joining application to any
un-aggregated 1:N child inflates rows and duplicates AMT_CREDIT; joining the
pre-aggregated (1 row per SK_ID_CURR) child leaves 100,000 rows and the exact sum.
"""
from __future__ import annotations

import argparse
import sys
import time
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import spark_common as sc  # noqa: E402

from pyspark.sql import functions as F, types as T  # noqa: E402

D38 = T.DecimalType(38, 2)
CHILDREN = ["bureau", "previous_application", "installments_payments", "channel_events"]


def dstr(v) -> str | None:
    return format(Decimal(v).quantize(Decimal("0.01")), "f") if v is not None else None


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--batch-id", default=sc.DEFAULT_BATCH)
    ap.add_argument("--run-tag", default="RUN1")
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    batch_id, run_tag = args.batch_id, args.run_tag
    t0 = time.time()
    spark = sc.build_spark(f"finrisk-t4-fanout-probe-{run_tag}")
    result: dict = {"experiment": "fanout_counterexample", "batch_id": batch_id, "run_tag": run_tag,
                    "data_origin": sc.ORIGIN, "evidence_label": sc.LABEL, "children": {}}
    try:
        a = sc.read_parquet_dir(spark, sc.DWD_ROOT / "dwd_application" / f"batch_id={batch_id}").select(
            "sk_id_curr", "amt_credit")
        a = a.withColumn("amt_credit", F.col("amt_credit").cast(D38)).cache()
        a_stats = a.agg(F.count(F.lit(1)).alias("rows"), F.sum("amt_credit").alias("amt")).collect()[0]
        truth_rows, truth_amt = int(a_stats["rows"]), Decimal(a_stats["amt"]).quantize(Decimal("0.01"))
        wide = sc.read_parquet_dir(spark, sc.DWD_ROOT / "dwd_client_wide" / f"batch_id={batch_id}").select(
            "sk_id_curr", F.col("amt_credit").cast(D38).alias("amt_credit"))
        w_stats = wide.agg(F.count(F.lit(1)).alias("rows"), F.sum("amt_credit").alias("amt")).collect()[0]
        result["truth"] = {"application_rows": truth_rows, "application_sum_amt_credit": dstr(truth_amt),
                           "dwd_client_wide_rows": int(w_stats["rows"]),
                           "dwd_client_wide_sum_amt_credit": dstr(w_stats["amt"])}
        for child in CHILDREN:
            child_dwd = sc.read_parquet_dir(spark, sc.DWD_ROOT / f"dwd_{child}" / f"batch_id={batch_id}").select("sk_id_curr")
            naive = a.join(child_dwd, "sk_id_curr", "inner").agg(
                F.count(F.lit(1)).alias("rows"), F.sum("amt_credit").alias("amt")).collect()[0]
            n_rows, n_amt = int(naive["rows"]), Decimal(naive["amt"]).quantize(Decimal("0.01"))
            pre_id = {"bureau": "dwd_preagg_bureau", "previous_application": "dwd_preagg_previous_application",
                      "installments_payments": "dwd_preagg_installments_payments",
                      "channel_events": "dwd_preagg_channel_events"}[child]
            preagg = sc.read_parquet_dir(spark, sc.DWD_ROOT / pre_id / f"batch_id={batch_id}").select("sk_id_curr")
            fixed = a.join(preagg, "sk_id_curr", "left").agg(
                F.count(F.lit(1)).alias("rows"), F.sum("amt_credit").alias("amt")).collect()[0]
            f_rows, f_amt = int(fixed["rows"]), Decimal(fixed["amt"]).quantize(Decimal("0.01"))
            result["children"][child] = {
                "child_rows": int(child_dwd.count()),
                "naive_join_rows": n_rows,
                "naive_join_sum_amt_credit": dstr(n_amt),
                "naive_row_inflation_x": round(n_rows / truth_rows, 4),
                "naive_amt_inflation_x": round(float(n_amt / truth_amt), 4),
                "naive_amt_overstatement": dstr(n_amt - truth_amt),
                "naive_rows_inflated": n_rows > truth_rows,
                "naive_amt_inflated": n_amt > truth_amt,
                "preagg_join_rows": f_rows,
                "preagg_join_sum_amt_credit": dstr(f_amt),
                "preagg_rows_equal_truth": f_rows == truth_rows,
                "preagg_sum_amt_diff": dstr(f_amt - truth_amt),
                "preagg_amt_equal_truth": f_amt == truth_amt,
            }
        result["status"] = "SUCCEEDED"
    except Exception as exc:  # noqa: BLE001
        result["status"] = "FAILED"
        result["error"] = f"{type(exc).__name__}: {exc}"
    finally:
        try:
            spark.stop()
        except Exception:  # noqa: BLE001
            pass
    result["duration_sec"] = round(time.time() - t0, 2)
    sc.write_result(args.out, result)
    return 0 if result["status"] == "SUCCEEDED" else 1


if __name__ == "__main__":
    raise SystemExit(main())