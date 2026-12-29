#!/usr/bin/env python3
"""FinRisk-BigData-Platform | v1.1.0-real Kaggle Home Credit deterministic slicer.

Reads the four official Kaggle Home Credit Default Risk CSV files from
``data/raw/home_credit/`` (never committed; git-ignored) and builds a
deterministic, value-preserving core-only slice under
``warehouse_hdfs/landing/home_credit/<batch_id>/``:

  * application_train.csv -> application.csv (N lowest SK_ID_CURR, ascending)
  * bureau.csv / previous_application.csv / installments_payments.csv
    filtered to ``SK_ID_CURR in S`` (no synthetic business values)
  * manifest.json (labelled KAGGLE_HOME_CREDIT / 实测, no channel_events)
  * logs/v1_1_kaggle_manifest.json (raw file bytes/rows/SHA-256 + slice stats)

Only column ordering is normalised to the committed schema contract (real
application_train groups AVG/MODE/MEDI per feature; the schema groups all
_AVG then _MODE then _MEDI). Every business value is copied verbatim.
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import json
import time
from decimal import Decimal, ROUND_HALF_UP, getcontext
from pathlib import Path
from typing import Any

getcontext().prec = 38
ROOT = Path(__file__).resolve().parents[1]
SCHEMA_PATH = ROOT / "governance" / "schemas" / "home_credit_schema.json"
TABLE_ORDER = ["application", "bureau", "previous_application", "installments_payments"]
RAW_FILENAMES = {
    "application": "application_train.csv",
    "bureau": "bureau.csv",
    "previous_application": "previous_application.csv",
    "installments_payments": "installments_payments.csv",
}
DATA_ORIGIN = "KAGGLE_HOME_CREDIT"
EVIDENCE_LABEL = "实测"
DEFAULT_N = 100_000


def now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def canonical_json(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def schema_hash(schema: dict) -> str:
    core = {
        name: [
            {k: c[k] for k in ("name", "kaggle_dtype", "sql_type", "nullable")}
            | ({"enum": c["enum"]} if "enum" in c else {})
            for c in schema["tables"][name]["columns"]
        ]
        for name in TABLE_ORDER
    }
    return hashlib.sha256(canonical_json(core).encode("utf-8")).hexdigest()


def count_lines(path: Path) -> int:
    rows = 0
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            rows += chunk.count(b"\n")
    # header is first line; handle a missing trailing newline conservatively
    with open(path, "rb") as fh:
        fh.seek(0, 2)
        if fh.tell() > 0:
            fh.seek(-1, 2)
            if fh.read(1) != b"\n":
                rows += 1
    return max(0, rows - 1)


def choose_application_ids(path: Path, header: list[str], n: int) -> tuple[list[int], int, int]:
    """First pass: scan SK_ID_CURR only, pick N lowest ids ascending."""
    idx = header.index("SK_ID_CURR")
    ids: list[int] = []
    raw_rows = 0
    with open(path, "r", encoding="utf-8", newline="") as fh:
        rd = csv.reader(fh)
        next(rd)
        for rec in rd:
            raw_rows += 1
            ids.append(int(rec[idx]))
    unique_dup = raw_rows - len(set(ids))
    if unique_dup:
        raise RuntimeError(f"application_train has {unique_dup} duplicate SK_ID_CURR rows")
    ids.sort()
    if len(ids) < n:
        raise RuntimeError(f"application_train has only {len(ids)} rows < requested N={n}")
    return ids[:n], raw_rows, unique_dup


def order_indices(real_header: list[str], schema_cols: list[dict]) -> list[int]:
    pos = {name: i for i, name in enumerate(real_header)}
    return [pos[c["name"]] for c in schema_cols]


def write_filtered_table(
    *,
    table: str,
    src: Path,
    dst: Path,
    schema: dict,
    selected_ids: set[int] | None,
    prev_ids: set[int] | None,
    chunk: int = 100_000,
) -> dict[str, Any]:
    tschema = schema["tables"][table]
    cols = tschema["columns"]
    names = [c["name"] for c in cols]
    nullable = {c["name"]: bool(c["nullable"]) for c in cols}
    amount_fields = list(tschema.get("amount_fields", []))
    with open(src, "r", encoding="utf-8", newline="") as fh:
        rd = csv.reader(fh)
        header = next(rd)
        if set(header) != set(names):
            raise RuntimeError(f"{table}: CSV header set mismatch vs schema")
        idx_map = order_indices(header, cols)
        id_idx = header.index("SK_ID_CURR")
        prev_idx = header.index("SK_ID_PREV") if "SK_ID_PREV" in header else None
        out_idx = {n: names.index(n) for n in names}
        amount_out_idx = {f: out_idx[f] for f in amount_fields}

        sums = {f: Decimal("0.00") for f in amount_fields}
        sums_raw_exact = {f: Decimal("0.00") for f in amount_fields}
        scale2 = Decimal("0.01")
        null_counts = {n: 0 for n in names}
        nonnullable_nulls = {n: 0 for n in names if not nullable[n]}
        raw_rows = kept = dropped = 0
        distinct_curr: set[int] = set()
        install_prev_ids: set[int] = set()
        orphan_rows = 0
        orphan_prev_ids: set[int] = set()
        key_set: set[int] | None = None
        seen_sig: dict[int, tuple] | None = None
        conflict_keys: set[int] = set()
        dup_rows = 0
        conflict_extra_rows = 0
        nonpositive_inst = 0
        negative_pay = 0
        if table == "installments_payments":
            key_set = set()
            seen_sig = {}
            amt_inst_i = names.index("amt_instalment") if "amt_instalment" in names else names.index("AMT_INSTALMENT")
            amt_pay_i = names.index("amt_payment") if "amt_payment" in names else names.index("AMT_PAYMENT")
            days_entry_i = names.index("days_entry_payment") if "days_entry_payment" in names else names.index("DAYS_ENTRY_PAYMENT")

        dst.parent.mkdir(parents=True, exist_ok=True)
        with open(dst, "w", encoding="utf-8", newline="") as out_fh:
            wr = csv.writer(out_fh, lineterminator="\n")
            wr.writerow(names)
            for rec in rd:
                raw_rows += 1
                if selected_ids is not None:
                    try:
                        keep = int(rec[id_idx]) in selected_ids
                    except (ValueError, IndexError):
                        keep = False
                    if not keep:
                        dropped += 1
                        continue
                kept += 1
                cur_val = rec[id_idx]
                try:
                    distinct_curr.add(int(cur_val))
                except ValueError:
                    pass
                out_rec = [rec[i] for i in idx_map]
                wr.writerow(out_rec)
                for j, n in enumerate(names):
                    if out_rec[j] == "":
                        null_counts[n] += 1
                        if n in nonnullable_nulls:
                            nonnullable_nulls[n] += 1
                for f, j in amount_out_idx.items():
                    raw = out_rec[j]
                    if raw != "":
                        dv = Decimal(raw)
                        sums_raw_exact[f] += dv
                        # DECIMAL(18,2) storage contract: canonical per-row half-up rounding to 2 dp.
                        sums[f] += dv.quantize(scale2, rounding=ROUND_HALF_UP)
                if prev_ids is not None and prev_idx is not None:
                    try:
                        pv = int(rec[prev_idx])
                    except ValueError:
                        pv = None
                    install_prev_ids.add(pv)  # type: ignore[arg-type]
                    if pv not in prev_ids:
                        orphan_rows += 1
                        if pv is not None:
                            orphan_prev_ids.add(pv)
                if key_set is not None:
                    try:
                        key = (
                            (int(rec[header.index("SK_ID_PREV")]) & 0x7FFFFFFF) << 48
                        ) | (
                            (int(rec[header.index("NUM_INSTALMENT_NUMBER")]) & 0xFFFFFF) << 24
                        ) | (int(float(rec[header.index("NUM_INSTALMENT_VERSION")])) & 0xFFFFFF)
                    except ValueError:
                        key = None
                    if key is not None:
                        if key in key_set:
                            dup_rows += 1
                            sig = (out_rec[days_entry_i], out_rec[amt_inst_i], out_rec[amt_pay_i])
                            if seen_sig.get(key) != sig:
                                conflict_keys.add(key)
                                conflict_extra_rows += 1
                        else:
                            key_set.add(key)
                            seen_sig[key] = (out_rec[days_entry_i], out_rec[amt_inst_i], out_rec[amt_pay_i])
                    raw_inst = out_rec[amt_inst_i]
                    if raw_inst == "" or Decimal(raw_inst) <= 0:
                        nonpositive_inst += 1
                    raw_pay = out_rec[amt_pay_i]
                    if raw_pay != "" and Decimal(raw_pay) < 0:
                        negative_pay += 1
        result: dict[str, Any] = {
            "raw_rows": raw_rows,
            "rows": kept,
            "dropped_not_in_selection": dropped,
            "bytes": dst.stat().st_size,
            "file_sha256": sha256_file(dst),
            "content_sha256": "",  # filled by caller optional
            "amount_sums": {f: f"{v.quantize(Decimal('0.01')):.2f}" for f, v in sums.items()},
            "amount_sums_raw_exact": {f: f"{v:.10f}" for f, v in sums_raw_exact.items()},
            "amount_quantization": "per-row ROUND_HALF_UP to DECIMAL(18,2) canonical storage scale",
            "distinct_sk_id_curr": len(distinct_curr),
            "null_counts": {k: v for k, v in null_counts.items() if v > 0},
            "nonnullable_null_counts": {k: v for k, v in nonnullable_nulls.items() if v > 0},
            "schema_columns": len(names),
            "source_header_order_normalized": header != names,
        }
        if key_set is not None:
            result["natural_key_duplicate_extra_rows"] = dup_rows
            result["natural_key_distinct"] = len(key_set)
            result["natural_key_conflict_groups"] = len(conflict_keys)
            result["natural_key_conflict_extra_rows"] = conflict_extra_rows
            result["amt_instalment_nonpositive_or_null_rows"] = nonpositive_inst
            result["amt_payment_negative_rows"] = negative_pay
        if prev_ids is not None:
            result["orphan_sk_id_prev_rows"] = orphan_rows
            result["orphan_sk_id_prev_distinct"] = len(orphan_prev_ids)
        return result


def main() -> int:
    ap = argparse.ArgumentParser(description="Prepare deterministic real Kaggle Home Credit slice")
    ap.add_argument("--raw-dir", default=str(ROOT / "data" / "raw" / "home_credit"))
    ap.add_argument("--schema", default=str(SCHEMA_PATH))
    ap.add_argument("--n", type=int, default=DEFAULT_N)
    ap.add_argument("--batch-id", default=None)
    ap.add_argument("--warehouse-landing", default=str(ROOT / "warehouse_hdfs" / "landing" / "home_credit"))
    ap.add_argument("--logs-dir", default=str(ROOT / "logs"))
    ap.add_argument("--out", default=None, help="path for logs/v1_1_kaggle_manifest.json")
    args = ap.parse_args()
    t0 = time.time()
    raw_dir = Path(args.raw_dir)
    schema = json.loads(Path(args.schema).read_text(encoding="utf-8"))
    if args.batch_id:
        batch_id = args.batch_id
    else:
        batch_id = f"KAGGLE-20261229-HC{args.n // 1000}K"
    landing_dir = Path(args.warehouse_landing) / batch_id
    landing_dir.mkdir(parents=True, exist_ok=True)
    logs_dir = Path(args.logs_dir)
    logs_dir.mkdir(parents=True, exist_ok=True)
    out_path = Path(args.out) if args.out else logs_dir / "v1_1_kaggle_manifest.json"

    raw_sources: dict[str, Any] = {}
    for table in TABLE_ORDER:
        p = raw_dir / RAW_FILENAMES[table]
        if not p.is_file():
            raise FileNotFoundError(f"missing raw Kaggle CSV: {p}")
        raw_sources[table] = {
            "raw_file": RAW_FILENAMES[table],
            "bytes": p.stat().st_size,
            "raw_rows": count_lines(p),
            "sha256": sha256_file(p),
        }

    app_src = raw_dir / RAW_FILENAMES["application"]
    with open(app_src, "r", encoding="utf-8", newline="") as fh:
        header = next(csv.reader(fh))
    selected_ids_list, raw_app_rows, app_dup = choose_application_ids(app_src, header, args.n)
    selected_ids = set(selected_ids_list)
    if raw_sources["application"]["raw_rows"] != raw_app_rows:
        raw_sources["application"]["raw_rows"] = raw_app_rows

    tables: dict[str, Any] = {}
    tables["application"] = write_filtered_table(
        table="application", src=app_src, dst=landing_dir / "application.csv",
        schema=schema, selected_ids=selected_ids, prev_ids=None,
    )
    prev_src = raw_dir / RAW_FILENAMES["previous_application"]
    prev_dst = landing_dir / "previous_application.csv"
    tables["bureau"] = write_filtered_table(
        table="bureau", src=raw_dir / RAW_FILENAMES["bureau"], dst=landing_dir / "bureau.csv",
        schema=schema, selected_ids=selected_ids, prev_ids=None,
    )
    tables["previous_application"] = write_filtered_table(
        table="previous_application", src=prev_src, dst=prev_dst,
        schema=schema, selected_ids=selected_ids, prev_ids=None,
    )
    prev_ids: set[int] = set()
    with open(prev_dst, "r", encoding="utf-8", newline="") as fh:
        rd = csv.reader(fh)
        hdr = next(rd)
        pi = hdr.index("SK_ID_PREV")
        for rec in rd:
            prev_ids.add(int(rec[pi]))
    tables["installments_payments"] = write_filtered_table(
        table="installments_payments", src=raw_dir / RAW_FILENAMES["installments_payments"],
        dst=landing_dir / "installments_payments.csv", schema=schema,
        selected_ids=selected_ids, prev_ids=prev_ids,
    )
    for t in TABLE_ORDER:
        tables[t]["raw_file"] = RAW_FILENAMES[t]
        tables[t]["raw_rows"] = raw_sources[t]["raw_rows"]

    total_rows = sum(tables[t]["rows"] for t in TABLE_ORDER)
    main_files = {t: tables[t]["file_sha256"] for t in TABLE_ORDER}
    input_manifest_hash = hashlib.sha256(
        canonical_json({"tables": main_files, "core_only": True}).encode("utf-8")
    ).hexdigest()
    real_quality = {
        "core_only": True,
        "channel_events_included": False,
        "source_missing_value_policy": "preserve raw NULL values verbatim for nullable columns; no imputation",
        "orphan_policy": (
            "preserve real installments rows whose SK_ID_PREV is absent from previous_application; "
            "counted here and explicitly declared as pre-existing real-data exceptions for GOV-CON-001"
        ),
        "application_null_counts": tables["application"]["null_counts"],
        "application_nonnullable_null_counts": tables["application"]["nonnullable_null_counts"],
        "missing_by_table": {t: tables[t]["null_counts"] for t in TABLE_ORDER},
        "nonnullable_missing_by_table": {t: tables[t]["nonnullable_null_counts"] for t in TABLE_ORDER},
        "installments_orphan_sk_id_prev": {
            "rows": tables["installments_payments"].get("orphan_sk_id_prev_rows", 0),
            "distinct_sk_id_prev": tables["installments_payments"].get("orphan_sk_id_prev_distinct", 0),
            "previous_application_rows_in_slice": len(prev_ids),
            "declared_exclusion_for_gov_con_001": tables["installments_payments"].get("orphan_sk_id_prev_rows", 0),
        },
        "installments_natural_key_duplicate_extra_rows": tables["installments_payments"].get(
            "natural_key_duplicate_extra_rows", 0),
        "installments_natural_key_conflict_groups": tables["installments_payments"].get(
            "natural_key_conflict_groups", 0),
        "installments_natural_key_conflict_extra_rows": tables["installments_payments"].get(
            "natural_key_conflict_extra_rows", 0),
        "accuracy_exceptions": {
            "amt_instalment_nonpositive_rows": tables["installments_payments"].get(
                "amt_instalment_nonpositive_or_null_rows", 0),
            "amt_payment_negative_rows": tables["installments_payments"].get(
                "amt_payment_negative_rows", 0),
            "policy": "real Home Credit zero AMT_INSTALMENT rows preserved verbatim; "
                      "declared to GOV-ACC-002 and never silently altered",
        },
        "installments_natural_key_duplicate_policy": (
            "real Home Credit raw ODS retains natural-key collisions verbatim; DWD deterministic "
            "dedupe (tie-break xxhash64 of full row) resolves them and audit counts are reported"
        ),
        "application_duplicate_sk_id_curr_rows": app_dup,
    }
    manifest = {
        "manifest_version": "kaggle_real_source_manifest.v1",
        "batch_id": batch_id,
        "data_origin": DATA_ORIGIN,
        "evidence_label": EVIDENCE_LABEL,
        "core_only": True,
        "channel_events_included": False,
        "dataset": "Kaggle Home Credit Default Risk (application_train.csv + 3 core tables)",
        "schema_path": "governance/schemas/home_credit_schema.json",
        "schema_hash": schema_hash(schema),
        "slice_rule": {
            "criterion": "application_train.SK_ID_CURR ASC deterministic first N; child tables filtered by SK_ID_CURR in S; business values untouched",
            "requested_n": args.n,
            "actual_application_rows": tables["application"]["rows"],
            "raw_application_rows": raw_app_rows,
            "selected_sk_id_curr_min": selected_ids_list[0] if selected_ids_list else None,
            "selected_sk_id_curr_max": selected_ids_list[-1] if selected_ids_list else None,
            "deterministic": True,
        },
        "tables": tables,
        "raw_sources": raw_sources,
        "real_data_quality": real_quality,
        "total_rows_four_tables": total_rows,
        "input_manifest_hash": input_manifest_hash,
        "generated_at": now_iso(),
        "elapsed_seconds": round(time.time() - t0, 3),
    }
    (landing_dir / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    manifest_out = {
        **manifest,
        "landing_dir": str(landing_dir),
        "landing_manifest_path": str(landing_dir / "manifest.json"),
        "raw_dir": str(raw_dir),
        "raw_csv_total_bytes": sum(v["bytes"] for v in raw_sources.values()),
        "raw_csv_total_rows": sum(v["raw_rows"] for v in raw_sources.values()),
        "slice_total_rows": total_rows,
        "slice_total_bytes": sum(tables[t]["bytes"] for t in TABLE_ORDER),
    }
    out_path.write_text(json.dumps(manifest_out, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({
        "status": "OK", "batch_id": batch_id, "landing_dir": str(landing_dir),
        "raw_total_rows": manifest_out["raw_csv_total_rows"],
        "slice_total_rows": total_rows,
        "table_rows": {t: tables[t]["rows"] for t in TABLE_ORDER},
        "nonnullable_missing": {t: tables[t]["nonnullable_null_counts"] for t in TABLE_ORDER if tables[t]["nonnullable_null_counts"]},
        "orphan_sk_id_prev_rows": real_quality["installments_orphan_sk_id_prev"]["rows"],
        "installments_dup_rows": real_quality["installments_natural_key_duplicate_extra_rows"],
        "installments_conflict_groups": real_quality["installments_natural_key_conflict_groups"],
        "out": str(out_path), "elapsed_seconds": manifest["elapsed_seconds"],
    }, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())