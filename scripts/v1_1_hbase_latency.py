#!/usr/bin/env python3
"""Measure single-customer HBase REST point-lookup latency (P50/P95/P99).

Runs inside fin-etl on the real Kaggle batch. Samples rowkeys from the
published dwd_client_wide partition, issues one GET per key over a persistent
HTTP connection, validates HTTP 200 + governance cells, and records wall-clock
latency per lookup in milliseconds.
"""
from __future__ import annotations

import argparse
import base64
import glob
import http.client
import json
import os
import random
import statistics
import time
from pathlib import Path

import pyarrow.parquet as pq

TABLE = os.environ.get("FIN_HBASE_TABLE", "risk:client_profile_snapshot")
HOST = os.environ.get("FIN_HBASE_HOST", "fin-hbase")
PORT = int(os.environ.get("FIN_HBASE_PORT", "8085"))
ORIGIN = os.environ.get("FIN_DATA_ORIGIN", "KAGGLE_HOME_CREDIT")
LABEL = os.environ.get("FIN_EVIDENCE_LABEL", "实测")


def pct(values: list[float], p: float) -> float:
    """Nearest-rank percentile on sorted values."""
    if not values:
        return 0.0
    ordered = sorted(values)
    k = max(0, min(len(ordered) - 1, int(round((p / 100.0) * (len(ordered) - 1)))))
    return ordered[k]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--batch-id", default="KAGGLE-20261229-HC100K")
    ap.add_argument("--sample", type=int, default=500)
    ap.add_argument("--warmup", type=int, default=10)
    ap.add_argument("--seed", type=int, default=20261229)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()

    wide_dir = Path(f"/warehouse_hdfs/dwd/dwd_client_wide/batch_id={args.batch_id}")
    files = sorted(glob.glob(str(wide_dir / "*.parquet")))
    if not files:
        raise SystemExit(f"no DWD wide parquet under {wide_dir}")
    sk_ids: list[str] = []
    for f in files:
        tbl = pq.ParquetFile(f).read(columns=["sk_id_curr"])
        sk_ids.extend(tbl.column("sk_id_curr").to_pylist())

    rng = random.Random(args.seed)
    n = min(args.sample, len(sk_ids))
    sampled = rng.sample(sk_ids, n)
    rowkeys = []
    for sk in sampled:
        salt = int(__import__("hashlib").sha256(str(sk).encode("utf-8")).hexdigest()[:8], 16) % 16
        rowkeys.append(f"{salt}:{sk}")

    conn = http.client.HTTPConnection(HOST, PORT, timeout=30)
    for rk in rowkeys[: args.warmup]:
        conn.request("GET", f"/{TABLE}/{rk}", headers={"Accept": "application/json"})
        resp = conn.getresponse()
        resp.read()
        if resp.status != 200:
            raise SystemExit(f"warmup GET failed: HTTP {resp.status}")

    lat_ms: list[float] = []
    failed = 0
    label_bad = 0
    for rk in rowkeys:
        t0 = time.perf_counter_ns()
        conn.request("GET", f"/{TABLE}/{rk}", headers={"Accept": "application/json"})
        resp = conn.getresponse()
        body = resp.read().decode("utf-8", "replace")
        elapsed_ms = (time.perf_counter_ns() - t0) / 1_000_000.0
        if resp.status != 200:
            failed += 1
            lat_ms.append(elapsed_ms)
            continue
        payload = json.loads(body)
        cells = {}
        for cell in payload["Row"][0]["Cell"]:
            col = base64.b64decode(cell["column"]).decode("utf-8")
            val = base64.b64decode(cell["$"]).decode("utf-8")
            fam, qual = col.split(":", 1)
            if fam == "cf":
                cells[qual] = val
        if cells.get("data_origin") != ORIGIN or cells.get("evidence_label") != LABEL:
            label_bad += 1
        lat_ms.append(elapsed_ms)
    conn.close()

    result = {
        "check": "hbase_single_customer_point_lookup_latency",
        "table": TABLE,
        "batch_id": args.batch_id,
        "data_origin": ORIGIN,
        "evidence_label": LABEL,
        "rows_total": len(sk_ids),
        "sample_size": n,
        "warmup": min(args.warmup, n),
        "seed": args.seed,
        "http_failures": failed,
        "label_mismatches": label_bad,
        "latency_ms": {
            "min": round(min(lat_ms), 3),
            "p50": round(pct(lat_ms, 50), 3),
            "p95": round(pct(lat_ms, 95), 3),
            "p99": round(pct(lat_ms, 99), 3),
            "max": round(max(lat_ms), 3),
            "mean": round(statistics.fmean(lat_ms), 3),
        },
        "measured_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "status": "SUCCEEDED" if failed == 0 and label_bad == 0 else "FAILED",
    }
    Path(args.out).write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({k: result[k] for k in ("status", "sample_size", "latency_ms", "http_failures", "label_mismatches")},
                     ensure_ascii=False))
    return 0 if result["status"] == "SUCCEEDED" else 1


if __name__ == "__main__":
    raise SystemExit(main())