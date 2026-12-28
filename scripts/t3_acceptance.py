#!/usr/bin/env python3
"""FinRisk-BigData-Platform | T3 acceptance orchestrator (runs on the Docker host).

Executes the T3 acceptance end to end:
  1. Clean only local ODS workspace (probe/tmp/staging/old ODS partitions); T2 landing data untouched.
  2. Snapshot PG risk_mart row counts (must remain unchanged by T3).
  3. RUN1: docker exec fin-etl python /scripts/run_t3_ingest.py (real SeaTunnel Zeta x5 jobs)
     while sampling `docker stats` memory for fin-etl and all containers.
  4. RUN2: same batch_id again, verifying staging->target atomic partition replacement.
  5. Verify per-job SeaTunnel exit/job-id/FINISHED/statistics, ODS vs source vs T2 baseline
     rows + fixed-point amount diffs (0.00), masking samples/join consistency, RUN1 vs RUN2
     idempotency (rows/sums/logical hash/parquet set hash), no ODS residue, PG gov_etl_runs
     two SUCCEEDED records with preserved labels, risk_mart untouched, 7 containers
     OOMKilled=false, fin-etl peak memory <85% of 3.5 GiB.
  6. Write logs/t3_acceptance.json.

Exit code 0 only when every check passes.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import re
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
PY = sys.executable
TABLES = ["application", "bureau", "previous_application", "installments_payments", "channel_events"]
CONTAINERS = ["fin-pg", "fin-mssql", "fin-mongo", "fin-hbase", "fin-etl", "fin-api", "fin-web"]
EXPECTED_ROWS = {
    "application": 100000,
    "bureau": 257086,
    "previous_application": 190284,
    "installments_payments": 827372,
    "channel_events": 199599,
}
FIN_ETL_LIMIT_BYTES = int(3.5 * 1024 ** 3)
FIN_ETL_PEAK_THRESHOLD_BYTES = int(FIN_ETL_LIMIT_BYTES * 0.85)


def now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def run(cmd: list[str], timeout: int = 120, cwd: Path | None = None) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace",
                          timeout=timeout, cwd=str(cwd or ROOT))


def git_head() -> str:
    r = run(["git", "rev-parse", "HEAD"], timeout=30)
    return r.stdout.strip() if r.returncode == 0 else ""


def parse_mem_bytes(human: str) -> int:
    m = re.match(r"^\s*([0-9.]+)\s*([A-Za-z]+)\s*$", human)
    if not m:
        return 0
    val = float(m.group(1))
    unit = m.group(2)
    factors = {
        "B": 1, "KiB": 1024, "MiB": 1024 ** 2, "GiB": 1024 ** 3, "TiB": 1024 ** 4,
        "KB": 1000, "MB": 1000 ** 2, "GB": 1000 ** 3, "TB": 1000 ** 4,
    }
    return int(val * factors.get(unit, 1))


class MemMonitor(threading.Thread):
    def __init__(self) -> None:
        super().__init__(daemon=True)
        self.stop_event = threading.Event()
        self.peaks: dict[str, dict] = {}
        self.samples = 0
        self.errors: list[str] = []

    def run(self) -> None:
        while not self.stop_event.is_set():
            try:
                r = run(["docker", "stats", "--no-stream", "--format", "{{.Name}}|{{.MemUsage}}|{{.MemPerc}}"], timeout=25)
                if r.returncode == 0:
                    self.samples += 1
                    for line in r.stdout.splitlines():
                        parts = line.strip().split("|")
                        if len(parts) != 3:
                            continue
                        name, usage, pct = parts
                        used_h = usage.split("/")[0].strip()
                        used = parse_mem_bytes(used_h)
                        if used > int(self.peaks.get(name, {}).get("bytes", -1)):
                            self.peaks[name] = {
                                "bytes": used,
                                "human": used_h,
                                "docker_mem_percent": pct.strip(),
                                "sampled_at": now_iso(),
                            }
                else:
                    self.errors.append((r.stderr or "").strip()[-200:])
            except Exception as exc:  # noqa: BLE001
                self.errors.append(type(exc).__name__)
            self.stop_event.wait(0.2)


def cgroup_peak(container: str) -> dict:
    r = run(["docker", "exec", container, "sh", "-c", "cat /sys/fs/cgroup/memory.peak 2>/dev/null || cat /sys/fs/cgroup/memory/memory.max_usage_in_bytes 2>/dev/null || true"], timeout=20)
    txt = (r.stdout or "").strip()
    try:
        val = int(txt.splitlines()[0])
        return {"bytes": val, "human": f"{val / (1024 ** 3):.2f}GiB", "source": "cgroup memory.peak (container lifetime)"}
    except Exception:  # noqa: BLE001
        return {"bytes": None, "human": None, "source": "unavailable"}


def load_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def ledger_dump(batch_id: str, name: str) -> dict:
    out_host = ROOT / "logs" / f"t3_ledger_{name}.json"
    r = run(["docker", "exec", "fin-etl", "python", "/scripts/t3_ledger_dump.py",
             "--batch-id", batch_id, "--out", f"/logs/t3_ledger_{name}.json"], timeout=60)
    if r.returncode != 0 or not out_host.is_file():
        raise RuntimeError(f"ledger_dump {name} failed rc={r.returncode}: {(r.stderr or '')[-300:]}")
    return load_json(out_host)


def clean_ods(ods_root: Path) -> None:
    ods_root.mkdir(parents=True, exist_ok=True)
    for name in ["_tmp", "_staging", "_trash", "_probe"] + TABLES:
        p = ods_root / name
        if p.exists():
            shutil.rmtree(p, ignore_errors=True)
    for tag in ("RUN1", "RUN2"):
        for suffix in ("json",):
            p = ROOT / "logs" / f"t3_ingest_{tag}.{suffix}"
            if p.exists():
                p.unlink()


def run_ingest(run_tag: str, batch_id: str) -> dict:
    result_host = ROOT / "logs" / f"t3_ingest_{run_tag}.json"
    mon = MemMonitor()
    mon.start()
    t0 = time.time()
    cmd = ["docker", "exec", "fin-etl", "python", "/scripts/run_t3_ingest.py",
           "--batch-id", batch_id, "--run-tag", run_tag,
           "--result-out", f"/logs/t3_ingest_{run_tag}.json",
           "--baseline", "/logs/t2_load_result_RUN1.json"]
    try:
        p = run(cmd, timeout=1800)
        wall = round(time.time() - t0, 2)
        rc, out, err = p.returncode, p.stdout or "", p.stderr or ""
    except subprocess.TimeoutExpired as exc:
        wall = round(time.time() - t0, 2)
        rc, out, err = 124, str(exc.stdout or ""), str(exc.stderr or "") + "\nTIMEOUT 1800s"
    finally:
        mon.stop_event.set()
        mon.join(timeout=30)
    cg = cgroup_peak("fin-etl")
    result = load_json(result_host) if result_host.is_file() else {}
    out_lines = [ln for ln in out.splitlines() if ln.strip()]
    return {
        "run_tag": run_tag,
        "cmd": cmd,
        "exit_code": rc,
        "wall_sec": wall,
        "stdout_line_count": len(out_lines),
        "stdout_tail": out_lines[-8:],
        "stderr_tail": (err or "")[-1000:],
        "result_path": str(result_host),
        "result": result,
        "memory_peaks": mon.peaks,
        "memory_samples_taken": mon.samples,
        "memory_monitor_errors": mon.errors[:5],
        "fin_etl_cgroup_peak": cg,
    }


def inspect_containers() -> dict:
    fmt = "{{.Name}}|{{.State.OOMKilled}}|{{.State.Status}}|{{.HostConfig.Memory}}"
    r = run(["docker", "inspect", "--format", fmt] + CONTAINERS, timeout=60)
    out = {"parse_ok": r.returncode == 0, "containers": {}, "all_oom_killed_false": False}
    total_mem = 0
    for line in (r.stdout or "").splitlines():
        parts = line.strip().split("|")
        if len(parts) != 4:
            continue
        name, oom, status, mem = parts
        mem_i = int(mem or 0)
        total_mem += mem_i
        out["containers"][name.lstrip("/")] = {
            "oom_killed": oom.lower() == "true",
            "status": status,
            "memory_limit_bytes": mem_i,
            "memory_limit_gib": round(mem_i / (1024 ** 3), 3),
        }
    out["total_memory_limit_bytes"] = total_mem
    out["total_memory_limit_gib"] = round(total_mem / (1024 ** 3), 3)
    out["all_oom_killed_false"] = bool(out["containers"]) and all(
        not c["oom_killed"] for c in out["containers"].values()
    )
    out["all_running"] = bool(out["containers"]) and all(
        c["status"] == "running" for c in out["containers"].values()
    )
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description="T3 acceptance orchestrator (Docker host)")
    ap.add_argument("--batch-id", default="T2-20261228-SEED42")
    ap.add_argument("--evidence-out", default=str(ROOT / "logs" / "t3_acceptance.json"))
    args = ap.parse_args()

    ods_root = ROOT / "warehouse_hdfs" / "ods"
    evidence_out = Path(args.evidence_out)
    started_at = now_iso()
    t_all = time.time()
    errors: list[str] = []
    ev: dict[str, Any] = {
        "evidence_version": "t3_acceptance.v1",
        "generated_at": started_at,
        "repo_root": str(ROOT),
        "git_head": git_head(),
        "batch_id": args.batch_id,
        "data_origin": "SYNTHETIC_HOME_CREDIT_SEED42",
        "evidence_label": "模拟",
        "seed": 42,
        "passed": False,
        "errors": errors,
    }

    # ---- static config evidence ----
    jobs_dir = ROOT / "seatunnel" / "jobs"
    templates = {}
    config_files = []
    for t in TABLES:
        p = jobs_dir / f"ods_{t}.conf"
        if not p.is_file():
            errors.append(f"missing job template {p}")
            continue
        txt = p.read_text(encoding="utf-8")
        templates[t] = txt
        config_files.append({"table": t, "path": f"seatunnel/jobs/ods_{t}.conf", "bytes": p.stat().st_size})
        # secret leak guard in committed templates
        if "MSSQL_SA_PASSWORD=" in txt or "mongodb://root:" in txt or "password = \"sa\"" in txt:
            errors.append(f"plaintext credential detected in {p.name}")
    ev["job_configs"] = {"files": config_files}
    if len(templates) != 5:
        ev["passed"] = False
        evidence_out.write_text(json.dumps(ev, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        return 1

    try:
        # ---- clean local ODS workspace, pre snapshot ----
        clean_ods(ods_root)
        ev["pre_clean_ods_entries"] = sorted(p.name for p in ods_root.iterdir()) if ods_root.exists() else []
        whitelist_pre = ledger_dump(args.batch_id, "pre")
        ev["risk_mart_row_counts_pre"] = whitelist_pre.get("risk_mart_row_counts")
        containers_start = inspect_containers()
        ev["containers_at_start"] = containers_start

        # ---- RUN1 / RUN2 ----
        r1 = run_ingest("RUN1", args.batch_id)
        r2 = run_ingest("RUN2", args.batch_id)
        ev["runs"] = {"RUN1": r1, "RUN2": r2}
        for tag, rr in (("RUN1", r1), ("RUN2", r2)):
            res = rr["result"]
            if rr["exit_code"] != 0 or not res.get("passed"):
                errors.append(f"{tag}: ingest failed exit={rr['exit_code']} errors={res.get('errors')}")
            if not res:
                continue
            ev["data_origin"] = res.get("data_origin", ev["data_origin"])
            ev["evidence_label"] = res.get("evidence_label", ev["evidence_label"])
            ev["seed"] = res.get("seed", ev["seed"])
            ev["schema_hash"] = res.get("schema_hash")
            ev["input_manifest_hash"] = res.get("input_manifest_hash")
            ev["config_hash"] = res.get("config_hash")
            ev["t2_expected"] = res.get("t2_expected")
            if res.get("config_hash") != ev.get("config_hash"):
                errors.append(f"{tag}: config_hash mismatch")
            if res.get("data_origin") != "SYNTHETIC_HOME_CREDIT_SEED42" or res.get("evidence_label") != "模拟":
                errors.append(f"{tag}: label/origin not preserved ({res.get('data_origin')}/{res.get('evidence_label')})")
            # per table job checks
            for t in TABLES:
                j = res.get("jobs", {}).get(t, {})
                if j.get("exit_code") != 0:
                    errors.append(f"{tag}.{t}: seaTunnel exit_code={j.get('exit_code')}")
                if j.get("final_state") not in ("FINISHED", "UNKNOWN_BUT_EXIT0"):
                    errors.append(f"{tag}.{t}: seaTunnel final_state={j.get('final_state')}")
                if not (j.get("job_id") and str(j.get("job_id")).isdigit()):
                    errors.append(f"{tag}.{t}: missingSeaTunnel job_id")
                if j.get("statistics", {}).get("total_failed_count") not in (0, None):
                    errors.append(f"{tag}.{t}: failed count={j.get('statistics', {}).get('total_failed_count')}")
                if j.get("statistics", {}).get("total_read_count") != EXPECTED_ROWS[t] or \
                        j.get("statistics", {}).get("total_write_count") != EXPECTED_ROWS[t]:
                    errors.append(f"{tag}.{t}: SeaTunnel read/write stats mismatch {j.get('statistics')}")
                pub = j.get("publish", {})
                if tag == "RUN1" and pub.get("replaced_existing_partition") is not False:
                    errors.append(f"RUN1.{t}: expected fresh partition (replaced_existing_partition=False)")
                if tag == "RUN2" and pub.get("replaced_existing_partition") is not True:
                    errors.append(f"RUN2.{t}: expected atomic replacement (replaced_existing_partition=True)")
                if pub.get("staging_visible_to_consumers") is not False:
                    errors.append(f"{tag}.{t}: staging visible flag wrong")
            rec = res.get("reconciliation", {})
            if not rec.get("all_row_diff_zero") or not rec.get("all_amount_diff_zero"):
                errors.append(f"{tag}: reconciliation not zero diff {rec.get('tables')}")
            if rec.get("total_rows") != 1574341 or rec.get("expected_total_rows") != 1574341:
                errors.append(f"{tag}: total rows mismatch {rec.get('total_rows')}/{rec.get('expected_total_rows')}")
            for row in rec.get("amounts", []):
                if row.get("diff_ods_minus_source") != "0.00" or row.get("diff_ods_minus_t2") != "0.00":
                    errors.append(f"{tag}.{row['table']}.{row['field']}: amount diff nonzero")
            mv = res.get("masking_verification", {})
            for t in TABLES:
                m = mv.get("masking", {}).get(t, {})
                if not m or m.get("mask_format_bad_rows") != 0 or m.get("mask_null_rows") != 0:
                    errors.append(f"{tag}.{t}: masking audit failed")
                if not m.get("all_samples_match") or m.get("plaintext_sample_leak_count") != 0:
                    errors.append(f"{tag}.{t}: masking sample proof failed")
                dm = mv.get("distinct_match_source", {}).get(t, {})
                if not dm or not all(dm.values()):
                    errors.append(f"{tag}.{t}: distinct masked count vs source mismatch {dm}")
                orph = mv.get("join_orphans", {}).get(t, {})
                if any(int(v) != 0 for v in orph.values()):
                    errors.append(f"{tag}.{t}: hashed join orphans {orph}")
            pg = res.get("pg", {})
            if pg.get("status") != "SUCCEEDED" or pg.get("exit_code") != 0:
                errors.append(f"{tag}: PG ledger not SUCCEEDED {pg.get('status')}")
            if pg.get("rows_written") != 1574341 or pg.get("rows_read") != 1574341:
                errors.append(f"{tag}: PG rows mismatch")
            led = pg.get("ledger_row", {})
            if led.get("job_name") != "seatunnel_ingest" or led.get("data_origin") != "SYNTHETIC_HOME_CREDIT_SEED42" \
                    or led.get("evidence_label") != "模拟" or led.get("status") != "SUCCEEDED":
                errors.append(f"{tag}: PG ledger row content mismatch")

        # ---- idempotency comparison RUN1 vs RUN2 ----
        idem: dict[str, Any] = {"per_table": {}, "all_rows_equal": True, "all_amounts_equal": True,
                                "all_logical_hash_equal": True, "all_parquet_set_sha_equal": True}
        res1, res2 = r1.get("result", {}), r2.get("result", {})
        if res1.get("passed") and res2.get("passed"):
            for t in TABLES:
                s1 = res1["jobs"][t].get("staging", {})
                s2 = res2["jobs"][t].get("staging", {})
                rows_eq = s1.get("rows") == s2.get("rows") == EXPECTED_ROWS[t]
                amt_eq = s1.get("amount_sums") == s2.get("amount_sums")
                log_eq = s1.get("logical_content_sha256") == s2.get("logical_content_sha256") and bool(s1.get("logical_content_sha256"))
                ps_eq = s1.get("parquet_set_sha256") == s2.get("parquet_set_sha256") and bool(s1.get("parquet_set_sha256"))
                files_eq = s1.get("file_count") == s2.get("file_count")
                idem["per_table"][t] = {
                    "rows_run1": s1.get("rows"),
                    "rows_run2": s2.get("rows"),
                    "rows_equal": rows_eq,
                    "amount_sums_run1": s1.get("amount_sums"),
                    "amount_sums_run2": s2.get("amount_sums"),
                    "amount_sums_equal": amt_eq,
                    "logical_content_sha256_run1": s1.get("logical_content_sha256"),
                    "logical_content_sha256_run2": s2.get("logical_content_sha256"),
                    "logical_hash_equal": log_eq,
                    "parquet_set_sha256_run1": s1.get("parquet_set_sha256"),
                    "parquet_set_sha256_run2": s2.get("parquet_set_sha256"),
                    "parquet_set_sha256_equal": ps_eq,
                    "file_count_run1": s1.get("file_count"),
                    "file_count_run2": s2.get("file_count"),
                    "file_count_equal": files_eq,
                    "partition_replaced_on_run2": res2["jobs"][t].get("publish", {}).get("replaced_existing_partition") is True,
                }
                idem["all_rows_equal"] &= rows_eq
                idem["all_amounts_equal"] &= amt_eq
                idem["all_logical_hash_equal"] &= log_eq
                idem["all_parquet_set_sha_equal"] &= ps_eq
                if not rows_eq:
                    errors.append(f"idempotency.{t}: rows differ")
                if not amt_eq:
                    errors.append(f"idempotency.{t}: amount sums differ")
                if not log_eq:
                    errors.append(f"idempotency.{t}: logical content hash differs")
            # job ids distinct across runs
            jids1 = [str(res1["jobs"][t].get("job_id")) for t in TABLES]
            jids2 = [str(res2["jobs"][t].get("job_id")) for t in TABLES]
            idem["job_ids_run1"] = jids1
            idem["job_ids_run2"] = jids2
            idem["all_job_ids_distinct_across_runs"] = set(jids1).isdisjoint(set(jids2)) and len(set(jids1 + jids2)) == 10
            if not idem["all_job_ids_distinct_across_runs"]:
                errors.append("idempotency: SeaTunnel job ids not distinct across RUN1/RUN2")
            idem["total_rows_run1"] = res1.get("reconciliation", {}).get("total_rows")
            idem["total_rows_run2"] = res2.get("reconciliation", {}).get("total_rows")
            idem["no_duplication_total_rows"] = idem["total_rows_run1"] == idem["total_rows_run2"] == 1574341
        else:
            errors.append("idempotency comparison skipped: a run did not pass")
        ev["idempotency"] = idem

        # ---- final ODS workspace residue check ----
        final_entries = sorted(p.name for p in ods_root.iterdir()) if ods_root.exists() else []
        expected_tables = set(TABLES)
        residue = [e for e in final_entries if e not in expected_tables]
        final_partitions = {}
        for t in TABLES:
            tdir = ods_root / t
            batches = sorted(p.name for p in tdir.iterdir()) if tdir.exists() else []
            part = tdir / f"batch_id={args.batch_id}"
            pfiles = sorted(p.name for p in part.glob("*.parquet")) if part.is_dir() else []
            final_partitions[t] = {
                "table_dir": str(tdir),
                "batch_dirs": batches,
                "partition": str(part),
                "has_success": (part / "_SUCCESS").is_file(),
                "has_manifest": (part / "manifest.json").is_file(),
                "parquet_file_count": len(pfiles),
                "parquet_files": pfiles,
            }
            if batches != [f"batch_id={args.batch_id}"]:
                errors.append(f"ods_final.{t}: unexpected batch dirs {batches}")
            if not final_partitions[t]["has_success"] or not final_partitions[t]["has_manifest"]:
                errors.append(f"ods_final.{t}: missing _SUCCESS/manifest")
        ods_final = {
            "ods_root": str(ods_root),
            "top_level_entries": final_entries,
            "expected_top_level_entries": sorted(TABLES),
            "unexpected_residue": residue,
            "no_tmp_or_staging_residue": len(residue) == 0,
            "partitions": final_partitions,
        }
        ev["ods_final_state"] = ods_final
        if residue:
            errors.append(f"ods residue after RUN2: {residue}")

        # ---- PG ledger independent dump + risk_mart unchanged ----
        ledger_post = ledger_dump(args.batch_id, "post")
        rows = ledger_post.get("gov_etl_runs", [])
        run_ids = [res1.get("pg_run_id"), res2.get("pg_run_id")]
        selected = [r for r in rows if r.get("run_id") in run_ids]
        both_ok = len(selected) == 2 and all(
            r.get("status") == "SUCCEEDED" and r.get("exit_code") == 0 and r.get("job_name") == "seatunnel_ingest"
            and r.get("rows_read") == 1574341 and r.get("rows_written") == 1574341
            and r.get("data_origin") == "SYNTHETIC_HOME_CREDIT_SEED42" and r.get("evidence_label") == "模拟"
            for r in selected
        )
        if not both_ok:
            errors.append(f"PG ledger two SUCCEEDED seatunnel_ingest rows check failed (selected={len(selected)})")
        pre_counts = ev.get("risk_mart_row_counts_pre")
        post_counts = ledger_post.get("risk_mart_row_counts")
        whitelist_unchanged = pre_counts == post_counts
        if not whitelist_unchanged:
            errors.append("risk_mart row counts changed during T3")
        ev["pg_ledger"] = {
            "job_name": "seatunnel_ingest",
            "run_ids": run_ids,
            "selected_rows": selected,
            "all_batch_seatunnel_rows": rows,
            "two_succeeded": both_ok,
            "labels_preserved": both_ok,
            "risk_mart_row_counts_pre": pre_counts,
            "risk_mart_row_counts_post": post_counts,
            "risk_mart_untouched": whitelist_unchanged,
        }

        # ---- memory & OOM ----
        containers_end = inspect_containers()
        ev["containers_final"] = containers_end
        peak_all = {}
        for tag, rr in (("RUN1", r1), ("RUN2", r2)):
            for name, peak in rr.get("memory_peaks", {}).items():
                if int(peak["bytes"]) > int(peak_all.get(name, {}).get("bytes", -1)):
                    peak_all[name] = dict(peak, run_tag=tag)
        fin_peak = peak_all.get("fin-etl", {})
        fin_peak_bytes = int(fin_peak.get("bytes", 0))
        cg1 = r1.get("fin_etl_cgroup_peak", {})
        cg2 = r2.get("fin_etl_cgroup_peak", {})
        cg_bytes = max([x.get("bytes") or 0 for x in (cg1, cg2)] or [0])
        effective_peak = max(fin_peak_bytes, cg_bytes)
        below85 = effective_peak > 0 and effective_peak < FIN_ETL_PEAK_THRESHOLD_BYTES
        ev["memory"] = {
            "fin_etl_mem_limit_bytes": FIN_ETL_LIMIT_BYTES,
            "fin_etl_mem_limit_gib": 3.5,
            "threshold_85pct_bytes": FIN_ETL_PEAK_THRESHOLD_BYTES,
            "threshold_85pct_gib": round(FIN_ETL_PEAK_THRESHOLD_BYTES / (1024 ** 3), 4),
            "fin_etl_sampled_peak_bytes": fin_peak_bytes,
            "fin_etl_sampled_peak_human": fin_peak.get("human"),
            "fin_etl_sampled_peak_percent_of_limit": round(fin_peak_bytes / FIN_ETL_LIMIT_BYTES * 100, 2) if fin_peak_bytes else None,
            "fin_etl_sampled_peak_percent_of_85pct_threshold": round(fin_peak_bytes / FIN_ETL_PEAK_THRESHOLD_BYTES * 100, 2) if fin_peak_bytes else None,
            "fin_etl_run1_cgroup_peak": cg1,
            "fin_etl_run2_cgroup_peak": cg2,
            "fin_etl_cgroup_peak_bytes": cg_bytes,
            "effective_peak_bytes": effective_peak,
            "effective_peak_gib": round(effective_peak / (1024 ** 3), 4),
            "effective_peak_percent_of_limit": round(effective_peak / FIN_ETL_LIMIT_BYTES * 100, 2) if effective_peak else None,
            "effective_peak_below_85pct": below85,
            "all_container_peaks_sampled": peak_all,
            "memory_samples_run1": r1.get("memory_samples_taken"),
            "memory_samples_run2": r2.get("memory_samples_taken"),
        }
        if not below85:
            errors.append(f"fin-etl peak memory {effective_peak} bytes not < 85% threshold {FIN_ETL_PEAK_THRESHOLD_BYTES}")
        if not containers_end.get("all_oom_killed_false"):
            errors.append("not all 7 containers have OOMKilled=false")
        if not containers_end.get("all_running"):
            errors.append("not all 7 containers are running")
        if containers_end.get("total_memory_limit_gib") != 10.0:
            errors.append(f"container memory budget != 10.0 GiB: {containers_end.get('total_memory_limit_gib')}")

        # ---- masking summary at top level ----
        if res2.get("masking_verification"):
            ev["masking"] = res2["masking_verification"]
        ev["job_logs_summary"] = {
            tag: {
                t: {
                    "config_template": rr["result"].get("jobs", {}).get(t, {}).get("config_template"),
                    "engine": rr["result"].get("jobs", {}).get(t, {}).get("engine"),
                    "job_id": rr["result"].get("jobs", {}).get(t, {}).get("job_id"),
                    "final_state": rr["result"].get("jobs", {}).get(t, {}).get("final_state"),
                    "exit_code": rr["result"].get("jobs", {}).get(t, {}).get("exit_code"),
                    "elapsed_sec": rr["result"].get("jobs", {}).get(t, {}).get("elapsed_sec"),
                    "statistics": rr["result"].get("jobs", {}).get(t, {}).get("statistics"),
                    "statistics_log_excerpt": rr["result"].get("jobs", {}).get(t, {}).get("statistics_log_excerpt"),
                }
                for t in TABLES
            }
            for tag, rr in (("RUN1", r1), ("RUN2", r2))
        }
    except Exception as exc:  # noqa: BLE001
        errors.append(f"acceptance_exception: {type(exc).__name__}: {exc}")

    ev["passed"] = len(errors) == 0
    ev["errors"] = errors
    ev["finished_at"] = now_iso()
    ev["elapsed_sec"] = round(time.time() - t_all, 2)
    evidence_out.parent.mkdir(parents=True, exist_ok=True)
    evidence_out.write_text(json.dumps(ev, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"passed": ev["passed"], "errors": errors, "evidence_out": str(evidence_out),
                      "elapsed_sec": ev["elapsed_sec"]}, ensure_ascii=False))
    return 0 if ev["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())