#!/usr/bin/env python3
"""FinRisk-BigData-Platform | T2 acceptance orchestrator (runs on Docker host).

Steps:
  1. detect_data_source.py scans configured read-only CSV dir (if any). No valid Kaggle set
     -> deterministic seed=42 generator (>=100,000 applications by default).
  2. Optional full determinism re-generation into a second directory and compare per-table
     content SHA-256 (seed=42 twice identical; different seed changes hash).
  3. Run load_t2_sources.py inside fin-etl twice with the SAME batch_id (RUN1 / RUN2).
  4. Compare row counts / Decimal amount sums / Mongo docs / PG ledger across both runs.
  5. Write logs/t2_acceptance.json evidence.

Exit code 0 only when all T2 checks pass.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
PY = sys.executable


def run(cmd: list[str], timeout: int = 900, cwd: Path | None = None) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace",
                          timeout=timeout, cwd=str(cwd or ROOT))


def git_head() -> str:
    r = run(["git", "rev-parse", "HEAD"], timeout=30)
    return r.stdout.strip() if r.returncode == 0 else ""


def load_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def key_summary(manifest: dict) -> dict:
    return {
        "batch_id": manifest.get("batch_id"),
        "seed": manifest.get("seed"),
        "data_origin": manifest.get("data_origin"),
        "evidence_label": manifest.get("evidence_label"),
        "schema_hash": manifest.get("schema_hash"),
        "input_manifest_hash": manifest.get("input_manifest_hash"),
        "applications": manifest.get("applications"),
        "tables": {
            t: {
                "file": v.get("file"),
                "rows": v.get("rows"),
                "bytes": v.get("bytes"),
                "file_sha256": v.get("file_sha256"),
                "content_sha256": v.get("content_sha256"),
                "amount_sums": v.get("amount_sums", {}),
            }
            for t, v in manifest.get("tables", {}).items()
        },
        "channel_events": {
            k: manifest.get("channel_events", {}).get(k)
            for k in ("file", "rows", "bytes", "file_sha256", "content_sha256")
        },
    }


def main() -> int:
    ap = argparse.ArgumentParser(description="T2 acceptance orchestrator")
    ap.add_argument("--batch-id", default="T2-20261228-SEED42")
    ap.add_argument("--applications", type=int, default=100000)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--csv-dir", default=os.environ.get("HOME_CREDIT_CSV_DIR", ""),
                    help="Optional read-only local Kaggle CSV directory")
    ap.add_argument("--input-dir", default=None)
    ap.add_argument("--drill-sandbox", default=None)
    ap.add_argument("--evidence-out", default=str(ROOT / "logs" / "t2_acceptance.json"))
    ap.add_argument("--skip-determinism-check", action="store_true")
    ap.add_argument("--reuse-input", action="store_true", help="Reuse existing input dir/manifest if present")
    ap.add_argument("--chunk-size", type=int, default=5000)
    args = ap.parse_args()

    input_dir = Path(args.input_dir) if args.input_dir else (ROOT / "warehouse_hdfs" / "landing" / "home_credit" / args.batch_id)
    drill_dir = Path(args.drill_sandbox) if args.drill_sandbox else (ROOT / "warehouse_hdfs" / "drill_sandbox" / "t2_faults")
    evidence_path = Path(args.evidence_out)
    started_at = dt.datetime.now(dt.timezone.utc).isoformat()
    errors: list[str] = []
    evidence: dict[str, Any] = {
        "evidence_version": "t2_acceptance.v1",
        "generated_at": started_at,
        "repo_root": str(ROOT),
        "git_head": git_head(),
        "batch_id": args.batch_id,
        "requested_applications": args.applications,
        "seed": args.seed,
    }

    # ---- 1. detect source ----
    detect_out = ROOT / "logs" / "t2_source_detection.json"
    detection: dict[str, Any] = {
        "csv_dir": args.csv_dir or None,
        "found": False,
        "reason": "csv_dir_not_configured" if not args.csv_dir else "not_run",
    }
    if args.csv_dir:
        if Path(args.csv_dir).is_dir():
            r = run([PY, str(ROOT / "scripts" / "detect_data_source.py"),
                     "--csv-dir", args.csv_dir, "--manifest-out", str(detect_out)], timeout=300)
            try:
                det = load_json(detect_out)
            except Exception:
                det = {"found": False, "reason": f"detector_exit_{r.returncode}"}
            detection = {
                "csv_dir": args.csv_dir,
                "found": bool(det.get("found")),
                "exit_code": r.returncode,
                "data_origin": det.get("data_origin"),
                "evidence_label": det.get("evidence_label"),
                "reason": "valid_kaggle_csv" if det.get("found") else "csv_invalid_or_incomplete",
                "manifest": det,
            }
        else:
            detection["reason"] = "csv_dir_not_found"
    evidence["source_detection"] = detection

    if detection["found"]:
        errors.append("KAGGLE_HOME_CREDIT path detected but T2 live loader expects a prepared loader manifest; "
                      "this environment has no local Kaggle CSV so synthetic fallback is the active path")
        evidence["passed"] = False
        evidence["errors"] = errors
        evidence_path.write_text(json.dumps(evidence, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        print(json.dumps({"passed": False, "errors": errors}, ensure_ascii=False))
        return 1

    # ---- 2. generate deterministic synthetic data ----
    manifest_path = input_dir / "manifest.json"
    if not (args.reuse_input and manifest_path.is_file()):
        if input_dir.exists():
            shutil.rmtree(input_dir)
        gen_cmd = [PY, str(ROOT / "scripts" / "generate_home_credit.py"),
                   "--output-dir", str(input_dir), "--batch-id", args.batch_id,
                   "--applications", str(args.applications), "--seed", str(args.seed),
                   "--drill-sandbox", str(drill_dir)]
        gen = run(gen_cmd, timeout=1800)
        gen_log_lines = [ln for ln in (gen.stdout or "").splitlines() if ln.strip()]
        evidence["generator"] = {
            "cmd": gen_cmd,
            "exit_code": gen.returncode,
            "stdout_line_count": len(gen_log_lines),
            "first_line": gen_log_lines[0] if gen_log_lines else "",
            "last_line": gen_log_lines[-1] if gen_log_lines else "",
            "stderr_tail": (gen.stderr or "")[-800:],
            "elapsed_line": next((ln for ln in gen_log_lines if "rows_total=" in ln), ""),
        }
        if gen.returncode != 0:
            errors.append(f"generator failed exit={gen.returncode}: {(gen.stderr or '')[-500:]}")
    if manifest_path.is_file():
        manifest = load_json(manifest_path)
    else:
        manifest = {}
    if not manifest:
        errors.append("input manifest.json missing; cannot continue")
        evidence["passed"] = False
        evidence["errors"] = errors
        evidence_path.write_text(json.dumps(evidence, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        print(json.dumps({"passed": False, "errors": errors}, ensure_ascii=False))
        return 1

    evidence["data_origin"] = manifest.get("data_origin")
    evidence["evidence_label"] = manifest.get("evidence_label")
    evidence["source_manifest_path"] = str(manifest_path)
    evidence["source_manifest"] = key_summary(manifest)

    # label protocol checks
    if manifest.get("data_origin") != "SYNTHETIC_HOME_CREDIT_SEED42" or manifest.get("evidence_label") != "模拟":
        errors.append("generator manifest label protocol violated")
    if manifest.get("seed") != args.seed:
        errors.append("generator manifest seed mismatch")
    app_rows = manifest.get("tables", {}).get("application", {}).get("rows", 0)
    if int(app_rows) < 100000:
        errors.append(f"application rows {app_rows} < 100000 requirement")
    first_line = evidence.get("generator", {}).get("first_line", "")
    last_line = evidence.get("generator", {}).get("last_line", "")
    if evidence.get("generator") and not ("SYNTHETIC_HOME_CREDIT_SEED42" in first_line and "模拟" in first_line
                                          and "SYNTHETIC_HOME_CREDIT_SEED42" in last_line and "模拟" in last_line):
        errors.append("generator first/last log line missing data_origin/evidence_label")

    # git ignore check for inputs
    ign = run(["git", "check-ignore", "-q", str(input_dir / "application.csv")], timeout=30)
    evidence["gitignore_csv_blocked"] = ign.returncode == 0
    if ign.returncode != 0:
        errors.append("generated CSV is not ignored by .gitignore")

    # drill sandbox summary
    sb_manifest_path = drill_dir / "drill_fault_manifest.json"
    if sb_manifest_path.is_file():
        sb = load_json(sb_manifest_path)
        evidence["drill_sandbox"] = {
            "path": str(drill_dir),
            "sandbox_only": sb.get("sandbox_only"),
            "data_origin": sb.get("data_origin"),
            "evidence_label": sb.get("evidence_label"),
            "files": sorted(p.name for p in drill_dir.iterdir() if p.is_file()),
            "fault_case_count": len(sb.get("fault_cases", [])),
            "loaded_into_main_batch": False,
        }
    else:
        errors.append("drill sandbox manifest missing")

    # ---- 3. determinism check (full second generation) ----
    if not args.skip_determinism_check:
        det2_dir = ROOT / "warehouse_hdfs" / "_t2_determinism_check" / args.batch_id
        if det2_dir.exists():
            shutil.rmtree(det2_dir)
        g2 = run([PY, str(ROOT / "scripts" / "generate_home_credit.py"),
                  "--output-dir", str(det2_dir), "--batch-id", args.batch_id,
                  "--applications", str(args.applications), "--seed", str(args.seed)], timeout=1800)
        det_ok = False
        detail: dict[str, Any] = {"exit_code": g2.returncode, "second_dir": str(det2_dir)}
        if g2.returncode == 0 and (det2_dir / "manifest.json").is_file():
            m2 = load_json(det2_dir / "manifest.json")
            table_keys = ["application", "bureau", "previous_application", "installments_payments"]
            table_eq = {
                t: manifest["tables"][t]["content_sha256"] == m2["tables"][t]["content_sha256"]
                for t in table_keys
            }
            ev_eq = manifest["channel_events"]["content_sha256"] == m2["channel_events"]["content_sha256"]
            det_ok = all(table_eq.values()) and ev_eq
            detail.update({"table_content_equal": table_eq, "channel_events_content_equal": ev_eq,
                           "manifest_hash_equal": manifest.get("input_manifest_hash") == m2.get("input_manifest_hash")})
        else:
            detail["stderr_tail"] = (g2.stderr or "")[-500:]
        evidence["determinism"] = {"checked": True, "same_seed_twice_identical": det_ok, **detail}
        if not det_ok:
            errors.append("determinism re-generation content hash mismatch")
        shutil.rmtree(det2_dir, ignore_errors=True)
        # different seed must change content hash (small scale probe to save time)
        diff_dir = ROOT / "warehouse_hdfs" / "_t2_determinism_check" / "seed43_probe"
        if diff_dir.exists():
            shutil.rmtree(diff_dir)
        g3 = run([PY, str(ROOT / "scripts" / "generate_home_credit.py"),
                  "--output-dir", str(diff_dir), "--batch-id", args.batch_id,
                  "--applications", "300", "--seed", "43"], timeout=300)
        seed_changes = False
        if g3.returncode == 0:
            m3 = load_json(diff_dir / "manifest.json")
            seed_changes = m3["tables"]["application"]["content_sha256"] != manifest["tables"]["application"]["content_sha256"]
        evidence["determinism"]["different_seed_changes_hash"] = seed_changes
        if not seed_changes:
            errors.append("different seed did not change content hash")
        shutil.rmtree(diff_dir, ignore_errors=True)
    else:
        evidence["determinism"] = {"checked": False}

    # ---- 4. run loader twice inside fin-etl (same batch_id) ----
    try:
        rel = input_dir.resolve().relative_to((ROOT / "warehouse_hdfs").resolve())
        container_input = "/warehouse_hdfs/" + rel.as_posix()
    except ValueError:
        errors.append(f"input dir must be under {ROOT / 'warehouse_hdfs'} to be visible in fin-etl")
        container_input = ""

    run_results: dict[str, Any] = {}
    for tag in ("RUN1", "RUN2"):
        out_host = ROOT / "logs" / f"t2_load_result_{tag}.json"
        if out_host.exists():
            out_host.unlink()
        cmd = ["docker", "exec", "-e", "PYTHONIOENCODING=utf-8", "fin-etl", "python",
               "/scripts/load_t2_sources.py", "--input-dir", container_input,
               "--batch-id", args.batch_id, "--run-tag", tag, "--chunk-size", str(args.chunk_size),
               "--result-out", f"/logs/t2_load_result_{tag}.json"]
        p = run(cmd, timeout=1800)
        run_results[tag] = {"exit_code": p.returncode, "stdout_tail": (p.stdout or "")[-1500:],
                            "stderr_tail": (p.stderr or "")[-800:]}
        if out_host.is_file():
            run_results[tag]["result"] = load_json(out_host)
        else:
            errors.append(f"{tag}: loader result file missing (exit={p.returncode})")
    evidence["runs"] = run_results

    r1 = run_results.get("RUN1", {}).get("result")
    r2 = run_results.get("RUN2", {}).get("result")
    if r1 and r2:
        if not r1.get("passed") or not r2.get("passed"):
            errors.append(f"loader not passed: run1={r1.get('passed')} run2={r2.get('passed')} "
                          f"errors1={r1.get('errors')} errors2={r2.get('errors')}")
        # rerun consistency
        tables = ["application", "bureau", "previous_application", "installments_payments"]
        rows_equal = all(
            r1["mssql_reconciliation"][t]["loaded_rows"] == r2["mssql_reconciliation"][t]["loaded_rows"]
            and r1["mssql_reconciliation"][t]["loaded_rows"] == r1["mssql_reconciliation"][t]["input_rows"]
            for t in tables
        )
        amounts_equal = all(
            r1["mssql_reconciliation"][t]["amounts"][f]["db_sum"] == r2["mssql_reconciliation"][t]["amounts"][f]["db_sum"]
            and r1["mssql_reconciliation"][t]["amounts"][f]["diff"] == "0.00"
            and r2["mssql_reconciliation"][t]["amounts"][f]["diff"] == "0.00"
            for t in tables for f in r1["mssql_reconciliation"][t]["amounts"]
        )
        mongo_equal = (
            r1["mongo_reconciliation"]["loaded_docs"] == r2["mongo_reconciliation"]["loaded_docs"]
            and r1["mongo_reconciliation"]["loaded_docs"] == r1["mongo_reconciliation"]["input_docs"]
            and r2["mongo_reconciliation"]["loaded_docs"] == r2["mongo_reconciliation"]["input_docs"]
            and r1["mongo_reconciliation"]["distinct_event_ids"] == r1["mongo_reconciliation"]["loaded_docs"]
            and r2["mongo_reconciliation"]["distinct_event_ids"] == r2["mongo_reconciliation"]["loaded_docs"]
        )
        pg_equal = (
            r1["pg"]["status"] == "SUCCEEDED" and r2["pg"]["status"] == "SUCCEEDED"
            and r1["pg"]["rows_written"] == r2["pg"]["rows_written"]
            and r1["pg"]["run_id"] != r2["pg"]["run_id"]
        )
        rerun = {
            "row_counts_consistent": rows_equal,
            "amount_sums_consistent": amounts_equal,
            "mongo_docs_consistent": mongo_equal,
            "pg_two_attempts_tracked": pg_equal,
            "rows_by_table_run1": {t: r1["mssql_reconciliation"][t]["loaded_rows"] for t in tables},
            "rows_by_table_run2": {t: r2["mssql_reconciliation"][t]["loaded_rows"] for t in tables},
            "credit_amount_run1": r1["amount_reconciliation"]["credit_amount"],
            "credit_amount_run2": r2["amount_reconciliation"]["credit_amount"],
            "repayment_amount_run1": r1["amount_reconciliation"]["repayment_amount"],
            "repayment_amount_run2": r2["amount_reconciliation"]["repayment_amount"],
        }
        evidence["rerun_consistency"] = rerun
        if not rows_equal:
            errors.append("rerun row counts inconsistent")
        if not amounts_equal:
            errors.append("rerun amount sums inconsistent or non-zero diff")
        if not mongo_equal:
            errors.append("rerun mongo docs inconsistent")
        if not pg_equal:
            errors.append("rerun PG ledger attempts not tracked properly")
        credit = r2["amount_reconciliation"]["credit_amount"]
        repay = r2["amount_reconciliation"]["repayment_amount"]
        if credit["diff"] != "0.00" or repay["diff"] != "0.00":
            errors.append("credit/repayment fixed-point diff not 0.00")
        evidence["reconciliation_summary"] = {
            "tables": {
                t: {
                    "input_rows": r2["mssql_reconciliation"][t]["input_rows"],
                    "loaded_rows": r2["mssql_reconciliation"][t]["loaded_rows"],
                    "row_diff": r2["mssql_reconciliation"][t]["row_diff"],
                    "all_amount_diffs_zero": all(a["diff"] == "0.00" for a in r2["mssql_reconciliation"][t]["amounts"].values()),
                    "amount_sums_db": {f: a["db_sum"] for f, a in r2["mssql_reconciliation"][t]["amounts"].items()},
                }
                for t in tables
            },
            "mongo": {
                k: r2["mongo_reconciliation"][k] for k in (
                    "database", "collection", "input_docs", "loaded_docs", "row_diff", "distinct_event_ids",
                    "unique_index_name", "unique_index_ok", "orphan_sk_id_curr", "label_mismatch_docs")
            },
            "pg": r2["pg"],
            "credit_amount": credit,
            "repayment_amount": repay,
        }
    else:
        errors.append("missing RUN1/RUN2 loader results")

    evidence["finished_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
    evidence["errors"] = errors
    evidence["passed"] = len(errors) == 0
    evidence_path.parent.mkdir(parents=True, exist_ok=True)
    evidence_path.write_text(json.dumps(evidence, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"passed": evidence["passed"], "errors": errors, "evidence": str(evidence_path)},
                     ensure_ascii=False, indent=2))
    return 0 if evidence["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())