#!/usr/bin/env python3
"""FinRisk-BigData-Platform | T4 shared Spark / Parquet / warehouse helpers.

Runs inside fin-etl (PySpark 3.5.3 + pyarrow 18.1.0). All data-plane paths live
under /warehouse_hdfs (host: warehouse_hdfs/, git-ignored). Derby / spark state
is confined to /warehouse_hdfs/_state so the repo and container root stay clean.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import shutil
import uuid
from decimal import Decimal
from pathlib import Path
from typing import Any

# NOTE: pyarrow is imported lazily inside fingerprint() so the Spark phase (JVM + PySpark
# client) never carries pyarrow's ~100MB+ RSS at the same time as the driver heap.

WAREHOUSE = Path(os.environ.get("FIN_WAREHOUSE", "/warehouse_hdfs"))
ODS_ROOT = WAREHOUSE / "ods"
DWD_ROOT = WAREHOUSE / "dwd"
DWS_ROOT = WAREHOUSE / "dws"
ADS_ROOT = WAREHOUSE / "ads"
STATE_ROOT = WAREHOUSE / "_state"
STAGING_ROOT = STATE_ROOT / "_staging"
TRASH_ROOT = STATE_ROOT / "_trash"
LOG_DIR = Path(os.environ.get("FIN_LOG_DIR", "/logs"))

ORIGIN = os.environ.get("FIN_DATA_ORIGIN", "SYNTHETIC_HOME_CREDIT_SEED42").strip() or "SYNTHETIC_HOME_CREDIT_SEED42"
LABEL = os.environ.get("FIN_EVIDENCE_LABEL", "模拟").strip() or "模拟"
CORE_ONLY = os.environ.get("FIN_CORE_ONLY", "0").strip().lower() in ("1", "true", "yes", "on")
META_COLUMNS = ["batch_id", "data_origin", "evidence_label"]
DEFAULT_BATCH = "T2-20261228-SEED42"
DEFAULT_STAT_DATE = "2026-12-28"


def utc_now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def utc_now_iso() -> str:
    return utc_now().isoformat()


def ensure_state_layout() -> None:
    for p in (STAGING_ROOT, TRASH_ROOT, STATE_ROOT / "derby", STATE_ROOT / "spark-tmp",
              STATE_ROOT / "spark-warehouse", DWD_ROOT, DWS_ROOT, ADS_ROOT):
        p.mkdir(parents=True, exist_ok=True)


def log(stage: str, msg: str, **fields: Any) -> None:
    rec = {"ts": utc_now_iso(), "stage": stage, "batch_id": DEFAULT_BATCH,
           "data_origin": ORIGIN, "evidence_label": LABEL, "msg": msg}
    rec.update(fields)
    print(json.dumps(rec, ensure_ascii=False, default=str), flush=True)


def json_safe(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {str(k): json_safe(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [json_safe(v) for v in obj]
    if isinstance(obj, Decimal):
        return format(obj, "f")
    if isinstance(obj, (dt.datetime, dt.date)):
        return obj.isoformat()
    if isinstance(obj, bytes):
        return obj.decode("utf-8", "replace")
    return obj


def build_spark(app_name: str, overrides: dict[str, str] | None = None):
    """Create the SparkSession. Master/driver memory are supplied by spark-submit."""
    from pyspark.sql import SparkSession

    ensure_state_layout()
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.ui.enabled", "true")
    )
    for k, v in (overrides or {}).items():
        builder = builder.config(k, v)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_parquet_dir(spark, path: Path | str):
    """Read Parquet data files only (manifest.json / _SUCCESS live beside them)."""
    return spark.read.parquet(str(Path(path) / "*.parquet"))


def write_staged_parquet(df, staging_dir: Path) -> None:
    if staging_dir.exists():
        shutil.rmtree(staging_dir)
    df.coalesce(1).write.mode("overwrite").parquet(str(staging_dir))
    # Spark writes hidden .*.crc files; drop them so the partition stays clean.
    for crc in staging_dir.glob(".*.crc"):
        crc.unlink()


def fingerprint(dir_path: Path | str, exclude_cols: tuple[str, ...] = (),
                sum_columns: tuple[str, ...] = (), batch_size: int = 20000) -> dict[str, Any]:
    """Order-independent row-level logical SHA-256 + exact Decimal sums via pyarrow.

    Streams Parquet in batches: each row is canonicalised to one string and replaced by its
    SHA-256 digest immediately, so memory stays flat (~33 bytes/row) instead of holding the
    whole table plus every canonical line in RAM. The final hash is computed over the sorted
    per-row digests, which is deterministic and independent of file/row order.
    """
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    d = Path(dir_path)
    files = sorted(d.glob("*.parquet"))
    if not files:
        raise FileNotFoundError(f"no parquet files under {dir_path}")
    digests: list[bytes] = []
    sums_dec: dict[str, Decimal] = {}
    columns: list[str] | None = None
    rows = 0
    for f in files:
        pf = pq.ParquetFile(f)
        file_cols = [c for c in pf.schema_arrow.names if c not in exclude_cols]
        if columns is None:
            columns = list(file_cols)
        if pf.metadata.num_row_groups == 0:
            continue
        for batch in pf.iter_batches(batch_size=batch_size):
            rows += batch.num_rows
            names = batch.schema.names
            parts = []
            for name in file_cols:
                col = batch.column(names.index(name))
                if pa.types.is_null(col.type):
                    s = pa.array(["\\N"] * col.length, type=pa.string())
                else:
                    s = pc.fill_null(pc.cast(col, pa.string()), "\\N")
                parts.append(s)
            joined = pc.binary_join_element_wise(*parts, "\x1f")
            digests.extend(hashlib.sha256(ln.encode("utf-8")).digest() for ln in joined.to_pylist())
            for c in sum_columns:
                if c in file_cols:
                    val = pc.sum(batch.column(names.index(c))).as_py()
                    if val is not None:
                        sums_dec[c] = sums_dec.get(c, Decimal("0")) + Decimal(val)
    digests.sort()
    h = hashlib.sha256()
    for dg in digests:
        h.update(dg)
    sums: dict[str, str] = {}
    for c in sum_columns:
        if columns is not None and c in columns:
            sums[c] = format(sums_dec.get(c, Decimal("0")).quantize(Decimal("0.01")), "f")
    return {
        "rows": rows,
        "logical_content_sha256": h.hexdigest(),
        "hash_exclude_columns": list(exclude_cols),
        "columns": columns or [],
        "column_count": len(columns or []),
        "file_count": len(files),
        "amount_sums": sums,
    }


def publish_partition(staging_dir: Path, target_dir: Path, manifest: dict[str, Any]) -> dict[str, Any]:
    """Write manifest + _SUCCESS into staging, then atomically rename staging -> target."""
    target_dir.parent.mkdir(parents=True, exist_ok=True)
    TRASH_ROOT.mkdir(parents=True, exist_ok=True)
    replaced = target_dir.exists()
    trash = TRASH_ROOT / f"{target_dir.name}__{uuid.uuid4().hex[:8]}"
    (staging_dir / "_SUCCESS").write_text("", encoding="utf-8")
    manifest = dict(manifest)
    manifest["replaced_existing_partition"] = replaced
    manifest["published_at"] = utc_now_iso()
    (staging_dir / "manifest.json").write_text(
        json.dumps(json_safe(manifest), ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    if replaced:
        os.rename(target_dir, trash)
    try:
        os.rename(staging_dir, target_dir)
    except Exception:
        if replaced and trash.exists() and not target_dir.exists():
            os.rename(trash, target_dir)
        raise
    if trash.exists():
        shutil.rmtree(trash, ignore_errors=True)
    return {"target": str(target_dir), "replaced_existing_partition": replaced,
            "published_at": manifest["published_at"], "manifest_path": str(target_dir / "manifest.json")}


def new_staging_root(run_tag: str) -> Path:
    root = STAGING_ROOT / f"{run_tag}_{uuid.uuid4().hex[:8]}"
    root.mkdir(parents=True, exist_ok=True)
    return root


def spark_metrics(spark) -> dict[str, Any]:
    """Collect real Stage / Shuffle metrics from the live Spark REST API (local[2])."""
    import urllib.request

    sc = spark.sparkContext
    web = sc.uiWebUrl
    app_id = sc.applicationId
    out: dict[str, Any] = {"spark_application_id": app_id, "ui_url": web, "stages": []}
    if not web:
        return out
    try:
        with urllib.request.urlopen(f"{web}/api/v1/applications/{app_id}/stages", timeout=15) as r:
            stages = json.loads(r.read().decode("utf-8"))
        rows = []
        for s in stages:
            rows.append({
                "stageId": s.get("stageId"),
                "name": s.get("name"),
                "status": s.get("status"),
                "attemptId": s.get("attemptId"),
                "numTasks": s.get("numTasks"),
                "shuffleWriteBytes": s.get("shuffleWriteBytes"),
                "shuffleReadBytes": s.get("shuffleReadBytes"),
                "inputRecords": s.get("inputRecords"),
                "outputRecords": s.get("outputRecords"),
                "outputBytes": s.get("outputBytes"),
                "executorRunTime": s.get("executorRunTime"),
            })
        out["stages"] = rows
        out["stage_count_total"] = len(rows)
        out["stage_count_completed"] = sum(1 for x in rows if x["status"] == "COMPLETE")
        out["shuffle_write_bytes_total"] = sum(int(x["shuffleWriteBytes"] or 0) for x in rows)
        out["shuffle_read_bytes_total"] = sum(int(x["shuffleReadBytes"] or 0) for x in rows)
    except Exception as exc:  # noqa: BLE001
        out["error"] = f"{type(exc).__name__}: {exc}"
    return out


def write_result(path: str | Path, payload: dict[str, Any]) -> None:
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(json_safe(payload), ensure_ascii=False, indent=2) + "\n", encoding="utf-8")