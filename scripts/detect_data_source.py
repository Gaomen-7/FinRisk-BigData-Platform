#!/usr/bin/env python3
"""FinRisk-BigData-Platform | T2 data-source detector.

Scans a user-configured read-only directory for Kaggle Home Credit CSV files,
validates the four table headers against governance/schemas/home_credit_schema.json
and emits a source_manifest (SHA-256, file size, row count, schema hash).

Exit codes:
  0  valid Kaggle four-table set found and manifest written/printed
  10 no candidate CSV set found (caller may fall back to seed=42 generator)
  11 candidate files found but header/schema validation failed
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from home_credit_common import (  # noqa: E402
    TABLE_ORDER,
    canonical_json,
    column_names,
    load_schema,
    schema_hash,
    sha256_file,
)

ACCEPTED_NAMES = {
    "application": ["application_train.csv", "application.csv"],
    "bureau": ["bureau.csv"],
    "previous_application": ["previous_application.csv"],
    "installments_payments": ["installments_payments.csv"],
}


def detect(csv_dir: Path, schema: dict) -> dict:
    files: dict[str, dict] = {}
    missing: list[str] = []
    invalid: list[str] = []
    for table in TABLE_ORDER:
        found = None
        for name in ACCEPTED_NAMES[table]:
            cand = csv_dir / name
            if cand.is_file():
                found = cand
                break
        if found is None:
            missing.append(table)
            continue
        expected = column_names(schema, table)
        with open(found, "r", encoding="utf-8", newline="") as fh:
            reader = csv.reader(fh)
            header = next(reader, [])
            rows = sum(1 for _ in reader)
        header_ok = header == expected
        if not header_ok:
            invalid.append(table)
        files[table] = {
            "path": str(found),
            "filename": found.name,
            "sha256": sha256_file(found),
            "bytes": found.stat().st_size,
            "rows": rows,
            "header_equal_contract": header_ok,
            "header_order_equal": header == expected,
            "expected_columns": len(expected),
            "actual_columns": len(header),
        }
    found_valid = not missing and not invalid and len(files) == 4
    manifest = {
        "manifest_version": "source_manifest.v1",
        "detected_at": dt.datetime.now(dt.timezone.utc).isoformat(),
        "data_origin": "KAGGLE_HOME_CREDIT" if found_valid else None,
        "evidence_label": "实测" if found_valid else None,
        "schema_path": "governance/schemas/home_credit_schema.json",
        "schema_hash": schema_hash(schema),
        "csv_dir": str(csv_dir),
        "found": found_valid,
        "missing_tables": missing,
        "invalid_header_tables": invalid,
        "files": files,
    }
    manifest["input_manifest_hash"] = __import__("hashlib").sha256(
        canonical_json({k: v.get("sha256") for k, v in files.items()}).encode("utf-8")
    ).hexdigest()
    return manifest


def main() -> int:
    parser = argparse.ArgumentParser(description="Detect Kaggle Home Credit CSV files and build source_manifest")
    parser.add_argument("--csv-dir", required=True, help="Read-only directory containing Home Credit CSV files")
    parser.add_argument("--manifest-out", default=None, help="Optional path to write source_manifest JSON")
    parser.add_argument("--schema", default=None, help="Optional schema JSON path override")
    args = parser.parse_args()

    schema = load_schema(args.schema)
    csv_dir = Path(args.csv_dir)
    if not csv_dir.is_dir():
        manifest = {
            "manifest_version": "source_manifest.v1",
            "found": False,
            "data_origin": None,
            "evidence_label": None,
            "csv_dir": str(csv_dir),
            "missing_tables": TABLE_ORDER,
            "invalid_header_tables": [],
            "files": {},
            "reason": "csv_dir_not_found",
        }
        code = 10
    else:
        manifest = detect(csv_dir, schema)
        code = 0 if manifest["found"] else (11 if manifest["invalid_header_tables"] else 10)

    text = json.dumps(manifest, ensure_ascii=False, indent=2)
    if args.manifest_out:
        out = Path(args.manifest_out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(text + "\n", encoding="utf-8")
    print(text)
    return code


if __name__ == "__main__":
    raise SystemExit(main())