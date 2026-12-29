#!/usr/bin/env python3
"""T4 HBase snapshot verification (runs inside fin-etl).

Samples N customers from dwd_client_wide (fixed seed), rebuilds the expected RowKey and
cf fields, reads them back over HBase REST (Accept: application/json) and compares every
cf field. Also checks the mandatory governance cells (batch_id / data_origin / evidence_label).
"""
from __future__ import annotations

import argparse
import base64
import glob
import hashlib
import http.client
import json
import os
import random
from pathlib import Path

import pyarrow.parquet as pq

TABLE = "risk:client_profile_snapshot"
HOST, PORT = "fin-hbase", 8085
NULL_TOKEN = "__NULL__"
CF_FIELDS = [
    "batch_id", "data_origin", "evidence_label", "stat_date", "target", "age_band", "income_band",
    "education_segment", "region_rating_segment", "amt_credit", "employment_sentinel_flag",
    "clean_days_employed", "active_account_cnt", "bureau_covered_flag", "bureau_has_overdue",
    "prev_app_cnt", "prev_refused_cnt", "due_instalment_cnt", "due_dpd_pos_cnt", "due_dpd30_cnt",
    "channel_event_cnt",
]
ORIGIN = os.environ.get("FIN_DATA_ORIGIN", "SYNTHETIC_HOME_CREDIT_SEED42")
LABEL = os.environ.get("FIN_EVIDENCE_LABEL", "模拟")


def cell_str(v) -> str:
    if v is None:
        return NULL_TOKEN
    if isinstance(v, bool):
        return "1" if v else "0"
    return str(v)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--batch-id", default="T2-20261228-SEED42")
    ap.add_argument("--stat-date", default="2026-12-28")
    ap.add_argument("--sample", type=int, default=25)
    ap.add_argument("--seed", type=int, default=20261228)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    wide_dir = Path(f"/warehouse_hdfs/dwd/dwd_client_wide/batch_id={args.batch_id}")
    files = sorted(glob.glob(str(wide_dir / "*.parquet")))
    if not files:
        raise SystemExit(f"no DWD wide parquet under {wide_dir}")
    rows: list[dict] = []
    for f in files:
        rows.extend(pq.ParquetFile(f).read().to_pylist())
    rng = random.Random(args.seed)
    sample_idx = sorted(rng.sample(range(len(rows)), min(args.sample, len(rows))))
    conn = http.client.HTTPConnection(HOST, PORT, timeout=30)
    samples = []
    mismatches_total = 0
    labels_ok = True
    for i in sample_idx:
        r = rows[i]
        sk = r["sk_id_curr"]
        salt = int(hashlib.sha256(sk.encode("utf-8")).hexdigest()[:8], 16) % 16
        rowkey = f"{salt}:{sk}"
        expected = {
            "batch_id": args.batch_id, "data_origin": ORIGIN, "evidence_label": LABEL,
            "stat_date": args.stat_date, "target": cell_str(r["target"]),
            "age_band": cell_str(r["age_band"]), "income_band": cell_str(r["income_band"]),
            "education_segment": cell_str(r["education_segment"]),
            "region_rating_segment": cell_str(r["region_rating_segment"]),
            "amt_credit": cell_str(r["amt_credit"]),
            "employment_sentinel_flag": cell_str(r["employment_sentinel_flag"]),
            "clean_days_employed": cell_str(r["clean_days_employed"]),
            "active_account_cnt": cell_str(r["active_account_cnt"]),
            "bureau_covered_flag": cell_str(r["bureau_covered_flag"]),
            "bureau_has_overdue": cell_str(r["bureau_has_overdue"]),
            "prev_app_cnt": cell_str(r["prev_app_cnt"]),
            "prev_refused_cnt": cell_str(r["prev_refused_cnt"]),
            "due_instalment_cnt": cell_str(r["due_instalment_cnt"]),
            "due_dpd_pos_cnt": cell_str(r["due_dpd_pos_cnt"]),
            "due_dpd30_cnt": cell_str(r["due_dpd30_cnt"]),
            "channel_event_cnt": cell_str(r["channel_event_cnt"]),
        }
        conn.request("GET", f"/{TABLE}/{rowkey}", headers={"Accept": "application/json"})
        resp = conn.getresponse()
        body = resp.read().decode("utf-8", "replace")
        actual: dict[str, str] = {}
        if resp.status == 200:
            payload = json.loads(body)
            for cell in payload["Row"][0]["Cell"]:
                col = base64.b64decode(cell["column"]).decode("utf-8")
                val = base64.b64decode(cell["$"]).decode("utf-8")
                fam, qual = col.split(":", 1)
                if fam == "cf":
                    actual[qual] = val
        bad = [k for k in CF_FIELDS if expected.get(k) != actual.get(k)]
        if resp.status != 200:
            bad = ["__http_" + str(resp.status) + "__"] + bad
        if expected["batch_id"] != actual.get("batch_id") or expected["data_origin"] != actual.get("data_origin") \
                or expected["evidence_label"] != actual.get("evidence_label"):
            labels_ok = False
        mismatches_total += len(bad)
        samples.append({"rowkey": rowkey, "salt_bucket": salt, "http_status": resp.status,
                        "fields_compared": len(CF_FIELDS), "fields_matched": len(CF_FIELDS) - len([b for b in bad if not b.startswith("__http")]),
                        "mismatch_fields": bad,
                        "batch_id": actual.get("batch_id"), "data_origin": actual.get("data_origin"),
                        "evidence_label": actual.get("evidence_label")})
    conn.close()
    result = {
        "check": "hbase_client_profile_snapshot", "table": TABLE, "batch_id": args.batch_id,
        "dwd_client_wide_rows": len(rows), "sample_size": len(samples), "sample_seed": args.seed,
        "cf_fields_per_row": len(CF_FIELDS), "mismatch_fields_total": mismatches_total,
        "labels_ok_in_samples": labels_ok, "samples": samples,
        "status": "SUCCEEDED" if mismatches_total == 0 and labels_ok else "FAILED",
    }
    Path(args.out).write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"status": result["status"], "sample_size": len(samples),
                      "mismatch_fields_total": mismatches_total, "labels_ok": labels_ok}, ensure_ascii=False))
    return 0 if result["status"] == "SUCCEEDED" else 1


if __name__ == "__main__":
    raise SystemExit(main())