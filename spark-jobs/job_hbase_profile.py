#!/usr/bin/env python3
"""FinRisk-BigData-Platform | T4 HBase client profile snapshot job.

1. PySpark reads dwd_client_wide (batch partition) and derives one profile row per
   customer: RowKey = salt_bucket(0..15) + ":" + SK_ID_CURR (salt = int(sha256(sk)[:8],16) % 16),
   column family `cf` (single family, VERSIONS=1).
2. Writes a replayable local buffer Parquet under warehouse_hdfs/hbase_profile/ (git-ignored).
3. After spark.stop(), uploads rows to HBase REST (fin-hbase:8085) with idempotent PUT
   (same RowKey overwrites the snapshot for the batch) using a small thread pool.
   If HBase is unreachable the buffer stays on disk for a later replay (degraded bypass).
"""
from __future__ import annotations

import argparse
import base64
import http.client
import json
import queue
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import spark_common as sc  # noqa: E402

from pyspark.sql import functions as F  # noqa: E402

TABLE = "risk:client_profile_snapshot"
HBASE_HOST = "fin-hbase"
HBASE_REST_PORT = 8085
NULL_TOKEN = "__NULL__"
CF_FIELDS = [
    "batch_id", "data_origin", "evidence_label", "stat_date", "target", "age_band", "income_band",
    "education_segment", "region_rating_segment", "amt_credit", "employment_sentinel_flag",
    "clean_days_employed", "active_account_cnt", "bureau_covered_flag", "bureau_has_overdue",
    "prev_app_cnt", "prev_refused_cnt", "due_instalment_cnt", "due_dpd_pos_cnt", "due_dpd30_cnt",
    "channel_event_cnt",
]


def b64(s: str) -> str:
    return base64.b64encode(s.encode("utf-8")).decode("ascii")


def put_row(conn: http.client.HTTPConnection, rowkey: str, cells: dict[str, str]) -> int:
    body = json.dumps({"Row": [{"key": b64(rowkey),
                                "Cell": [{"column": b64(f"cf:{k}"), "$": b64(v)} for k, v in cells.items()]}]})
    conn.request("PUT", f"/{TABLE}/{rowkey}", body=body.encode("utf-8"),
                 headers={"Content-Type": "application/json", "Accept": "application/json"})
    resp = conn.getresponse()
    resp.read()
    return resp.status


def upload_buffer(buffer_dir: Path, threads: int = 8, batch_size: int = 2000) -> dict:
    import pyarrow.parquet as pq

    files = sorted(buffer_dir.glob("*.parquet"))
    q: queue.Queue = queue.Queue(maxsize=batch_size * threads)
    stats = {"ok": 0, "failed": 0, "errors": [], "max_threads": threads}
    lock = threading.Lock()

    def worker():
        conn = http.client.HTTPConnection(HBASE_HOST, HBASE_REST_PORT, timeout=30)
        while True:
            item = q.get()
            if item is None:
                break
            rowkey, cells = item
            try:
                status = put_row(conn, rowkey, cells)
                if status != 200:
                    status = put_row(conn, rowkey, cells)
                with lock:
                    if status == 200:
                        stats["ok"] += 1
                    else:
                        stats["failed"] += 1
                        if len(stats["errors"]) < 5:
                            stats["errors"].append(f"HTTP {status} for salt bucket {rowkey.split(':')[0]}")
            except Exception as exc:  # noqa: BLE001
                try:
                    conn.close()
                except Exception:  # noqa: BLE001
                    pass
                conn = http.client.HTTPConnection(HBASE_HOST, HBASE_REST_PORT, timeout=30)
                with lock:
                    stats["failed"] += 1
                    if len(stats["errors"]) < 5:
                        stats["errors"].append(f"{type(exc).__name__}: {exc}")
            finally:
                q.task_done()
        conn.close()

    t0 = time.time()
    workers = [threading.Thread(target=worker, daemon=True) for _ in range(threads)]
    for w in workers:
        w.start()
    for f in files:
        pf = pq.ParquetFile(f)
        for batch in pf.iter_batches(batch_size=batch_size):
            cols = batch.to_pydict()
            rowkeys = cols["rowkey"]
            n = len(rowkeys)
            cell_cols = {k: cols[k] for k in CF_FIELDS}
            for i in range(n):
                cells = {}
                for k in CF_FIELDS:
                    v = cell_cols[k][i]
                    if v is not None:
                        cells[k] = str(v)
                q.put((rowkeys[i], cells))
    q.join()
    for _ in workers:
        q.put(None)
    for w in workers:
        w.join()
    elapsed = time.time() - t0
    return {**stats, "elapsed_sec": round(elapsed, 2),
            "rows_per_sec": round(stats["ok"] / elapsed, 1) if elapsed > 0 else None}


def main() -> int:
    ap = argparse.ArgumentParser(description="T4 HBase client profile snapshot job")
    ap.add_argument("--batch-id", default=sc.DEFAULT_BATCH)
    ap.add_argument("--stat-date", default=sc.DEFAULT_STAT_DATE)
    ap.add_argument("--run-tag", default="RUN1")
    ap.add_argument("--out", required=True)
    ap.add_argument("--upload-threads", type=int, default=8)
    ap.add_argument("--skip-upload", action="store_true")
    args = ap.parse_args()
    batch_id, stat_date, run_tag = args.batch_id, args.stat_date, args.run_tag
    t0 = time.time()
    spark = None
    errors: list[str] = []
    result: dict = {"job": "spark_hbase_profile", "batch_id": batch_id, "stat_date": stat_date,
                    "run_tag": run_tag, "data_origin": sc.ORIGIN, "evidence_label": sc.LABEL,
                    "hbase_table": TABLE, "cf_fields": CF_FIELDS, "null_token": NULL_TOKEN}
    try:
        spark = sc.build_spark(f"finrisk-t4-hbase-{run_tag}")
        dwd_dir = sc.DWD_ROOT / "dwd_client_wide" / f"batch_id={batch_id}"
        if not (dwd_dir / "_SUCCESS").is_file():
            raise RuntimeError(f"missing DWD wide partition: {dwd_dir}")
        wide = sc.read_parquet_dir(spark, dwd_dir)
        salt = (F.conv(F.substring(F.sha2(F.col("sk_id_curr"), 256), 1, 8), 16, 10).cast("bigint") % 16)
        profile = (
            wide.select(
                F.concat(salt.cast("string"), F.lit(":"), F.col("sk_id_curr")).alias("rowkey"),
                salt.cast("int").alias("salt_bucket"),
                F.lit(batch_id).alias("batch_id"),
                F.lit(sc.ORIGIN).alias("data_origin"),
                F.lit(sc.LABEL).alias("evidence_label"),
                F.lit(stat_date).alias("stat_date"),
                F.col("target").cast("string").alias("target"),
                F.col("age_band").alias("age_band"),
                F.col("income_band").alias("income_band"),
                F.col("education_segment").alias("education_segment"),
                F.col("region_rating_segment").alias("region_rating_segment"),
                F.col("amt_credit").cast("string").alias("amt_credit"),
                F.col("employment_sentinel_flag").cast("string").alias("employment_sentinel_flag"),
                F.coalesce(F.col("clean_days_employed").cast("string"), F.lit(NULL_TOKEN)).alias("clean_days_employed"),
                F.col("active_account_cnt").cast("string").alias("active_account_cnt"),
                F.col("bureau_covered_flag").cast("string").alias("bureau_covered_flag"),
                F.col("bureau_has_overdue").cast("string").alias("bureau_has_overdue"),
                F.col("prev_app_cnt").cast("string").alias("prev_app_cnt"),
                F.col("prev_refused_cnt").cast("string").alias("prev_refused_cnt"),
                F.col("due_instalment_cnt").cast("string").alias("due_instalment_cnt"),
                F.col("due_dpd_pos_cnt").cast("string").alias("due_dpd_pos_cnt"),
                F.col("due_dpd30_cnt").cast("string").alias("due_dpd30_cnt"),
                F.col("channel_event_cnt").cast("string").alias("channel_event_cnt"),
            )
            .withColumn("age_band", F.coalesce(F.col("age_band"), F.lit(NULL_TOKEN)))
            .withColumn("region_rating_segment", F.coalesce(F.col("region_rating_segment"), F.lit(NULL_TOKEN)))
        )
        app_id = spark.sparkContext.applicationId
        staging_root = sc.new_staging_root(f"hbase_{run_tag}")
        staging = staging_root / "client_profile_snapshot"
        sc.write_staged_parquet(profile, staging)
        salt_dist_df = sc.read_parquet_dir(spark, staging).groupBy("salt_bucket").count().orderBy("salt_bucket")
        salt_dist = {int(r["salt_bucket"]): int(r["count"]) for r in salt_dist_df.collect()}
        spark.stop()
        spark = None
        fp = sc.fingerprint(staging, exclude_cols=("rowkey", "salt_bucket"))
        target = sc.WAREHOUSE / "hbase_profile" / "client_profile_snapshot" / f"batch_id={batch_id}"
        manifest = {
            "manifest_version": "hbase_profile_buffer_manifest.v1", "layer": "HBASE_PROFILE_BUFFER",
            "table": "client_profile_snapshot", "hbase_table": TABLE, "batch_id": batch_id,
            "stat_date": stat_date, "data_origin": sc.ORIGIN, "evidence_label": sc.LABEL, "run_tag": run_tag,
            "spark_application_id": app_id, "rows": fp["rows"], "file_count": fp["file_count"],
            "logical_content_sha256": fp["logical_content_sha256"], "columns": fp["columns"],
            "salt_buckets": 16, "salt_distribution": salt_dist,
            "rowkey_rule": "salt_bucket(0..15) + ':' + SK_ID_CURR ; salt = int(sha256(sk_id_curr)[:8],16) % 16",
            "cf_fields": CF_FIELDS, "null_token": NULL_TOKEN,
        }
        pub = sc.publish_partition(staging, target, manifest)
        result.update({
            "spark_application_id": app_id, "status": "FAILED",
            "rows": fp["rows"], "logical_content_sha256": fp["logical_content_sha256"],
            "salt_distribution": salt_dist, "buffer_target": pub["target"],
            "replaced_existing_partition": pub["replaced_existing_partition"],
            "buffer_fingerprint": {k: fp[k] for k in ("rows", "file_count", "logical_content_sha256")},
        })
        if args.skip_upload:
            result["upload"] = {"skipped": True}
            result["status"] = "SUCCEEDED"
        else:
            up = upload_buffer(target, threads=args.upload_threads)
            result["upload"] = up
            if up["failed"] != 0 or up["ok"] != fp["rows"]:
                errors.append(f"HBase upload incomplete: ok={up['ok']} failed={up['failed']} expected={fp['rows']}")
            else:
                result["status"] = "SUCCEEDED"
    except Exception as exc:  # noqa: BLE001
        import traceback
        traceback.print_exc()
        errors.append(f"{type(exc).__name__}: {str(exc)[:700]}")
        result["status"] = "FAILED"
    finally:
        if spark is not None:
            try:
                spark.stop()
            except Exception:  # noqa: BLE001
                pass
    result["errors"] = errors
    result["duration_sec"] = round(time.time() - t0, 2)
    sc.write_result(args.out, result)
    sc.log("hbase", "job finished", status=result.get("status"), errors=errors)
    return 0 if result.get("status") == "SUCCEEDED" else 1


if __name__ == "__main__":
    raise SystemExit(main())