#!/usr/bin/env python3
"""FinRisk-BigData-Platform | T4 acceptance orchestrator (host side, stdlib only).

Runs the complete T4 acceptance sequence and writes logs/t4_acceptance.json:
  * pre-flight: containers / limits / OOM history / ODS fingerprint / PG baseline
  * HBase init (--recreate) + RUN1 + RUN2 of the serial PySpark pipeline in fin-etl
  * independent Decimal recomputation of [METRIC-001]~[METRIC-012] vs Spark outputs
  * RUN1/RUN2 idempotency (rows, amounts, sorted-row logical hash)
  * fan-out counter-example (naive 1:N join vs pre-aggregated 1:1 join)
  * Spark A/B tuning benchmark (Baseline vs Optimized: stage count / shuffle / files / wall)
  * HBase row count + 25 sampled RowKey cf-field verification
  * PG governance checks (staging loaded, risk_mart untouched & empty, ledger rows)
  * memory peak / OOM / Derby residue / ODS untouched / git hygiene
  * full pytest run
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import re
import shutil
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
LOGS = REPO / "logs"
WAREHOUSE = REPO / "warehouse_hdfs"
BATCH = "T2-20261228-SEED42"
STAT_DATE = "2026-12-28"
ORIGIN = "SYNTHETIC_HOME_CREDIT_SEED42"
LABEL = "模拟"
HBASE_TABLE = "risk:client_profile_snapshot"
SPARK_SUBMIT = "/usr/local/lib/python3.10/site-packages/pyspark/bin/spark-submit"
CONTAINERS = ["fin-api", "fin-etl", "fin-hbase", "fin-mongo", "fin-mssql", "fin-pg", "fin-web"]
DWD_TABLES = ["dwd_application", "dwd_bureau", "dwd_previous_application", "dwd_installments_payments",
              "dwd_channel_events", "dwd_preagg_bureau", "dwd_preagg_previous_application",
              "dwd_preagg_installments_payments", "dwd_preagg_channel_events", "dwd_client_wide"]
ADS_TABLES = ["ads_portfolio_risk_d", "dws_risk_segment_d", "ads_recon_check_d"]
MIB = 1024 * 1024
GIB = 1024 * MIB


def now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def run(cmd: list[str], timeout: int = 300, input_text: str | None = None) -> tuple[int, str]:
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, input=input_text)
    return p.returncode, (p.stdout or "") + (p.stderr or "")


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with p.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def snapshot_ods() -> dict:
    out = {}
    for t in ("application", "bureau", "previous_application", "installments_payments", "channel_events"):
        d = WAREHOUSE / "ods" / t / f"batch_id={BATCH}"
        for f in sorted(d.iterdir()):
            if f.is_file():
                out[f"{t}/{f.name}"] = {"size": f.stat().st_size, "sha256": sha256_file(f)}
    return out


def inspect_containers() -> dict:
    rc, out = run(["docker", "inspect", *CONTAINERS])
    data = json.loads(out)
    res = {}
    for c in data:
        name = c["Name"].lstrip("/")
        res[name] = {
            "status": c["State"]["Status"], "running": c["State"]["Running"],
            "oom_killed": bool(c["State"]["OOMKilled"]), "restart_count": int(c["RestartCount"]),
            "memory_limit_bytes": int(c["HostConfig"].get("Memory") or 0),
            "memory_limit_gib": round(int(c["HostConfig"].get("Memory") or 0) / GIB, 3),
            "started_at": c["State"]["StartedAt"],
            "image": c["Config"]["Image"],
        }
    return res


def docker_stats_peak() -> dict:
    rc, out = run(["docker", "stats", "--no-stream", "--format", "{{.Name}}|{{.MemUsage}}|{{.MemPerc}}"], timeout=60)
    res = {}
    for ln in out.strip().splitlines():
        parts = ln.split("|")
        if len(parts) != 3:
            continue
        name, usage, pct = parts
        used = usage.split("/")[0].strip()
        m = re.match(r"([\d.]+)\s*([KMGT]?i?B)", used)
        if not m:
            continue
        val, unit = float(m.group(1)), m.group(2)
        mult = {"B": 1, "KiB": 1024, "KB": 1000, "MiB": MIB, "MB": 1e6, "GiB": GIB, "GB": 1e9, "TiB": 1024 * GIB}.get(unit, 1)
        res[name] = {"bytes": int(val * mult), "human": used, "docker_mem_percent": pct.strip()}
    return res


class MemoryMonitor(threading.Thread):
    """Samples fin-etl cgroup v2 counters every second + other containers via docker stats."""

    def __init__(self, interval: float = 1.0):
        super().__init__(daemon=True)
        self.interval = interval
        self.stop_event = threading.Event()
        self.lock = threading.Lock()
        self.samples = 0
        self.fin_etl = {"peak_current_bytes": 0, "peak_working_set_bytes": 0, "peak_anon_bytes": 0,
                        "peak_inactive_file_bytes": 0, "last_current_bytes": 0, "samples": 0,
                        "first_sample_at": None, "last_sample_at": None}
        self.container_peaks: dict[str, dict] = {}
        self.errors: list[str] = []
        self.timeline: list[list] = []

    def sample(self):
        rc, out = run(["docker", "exec", "fin-etl", "sh", "-c",
                       "cat /sys/fs/cgroup/memory.current /sys/fs/cgroup/memory.peak /sys/fs/cgroup/memory.stat"],
                      timeout=15)
        if rc != 0:
            raise RuntimeError(out[-200:])
        lines = out.strip().splitlines()
        current, peak = int(lines[0]), int(lines[1])
        stat = {}
        for ln in lines[2:]:
            p = ln.split()
            if len(p) == 2:
                stat[p[0]] = int(p[1])
        inactive = stat.get("inactive_file", 0)
        anon = stat.get("anon", 0)
        fileb = stat.get("file", 0)
        working = max(current - inactive, anon)
        ts = now_iso()
        with self.lock:
            self.samples += 1
            fe = self.fin_etl
            fe["samples"] = self.samples
            fe["first_sample_at"] = fe["first_sample_at"] or ts
            fe["last_sample_at"] = ts
            fe["peak_current_bytes"] = max(fe["peak_current_bytes"], current)
            fe["peak_working_set_bytes"] = max(fe["peak_working_set_bytes"], working)
            fe["peak_anon_bytes"] = max(fe["peak_anon_bytes"], anon)
            fe["peak_inactive_file_bytes"] = max(fe["peak_inactive_file_bytes"], inactive)
            fe["last_current_bytes"] = current
            fe["last_cgroup_memory_peak_bytes"] = peak
            fe["last_file_bytes"] = fileb
            if len(self.timeline) < 2000:
                self.timeline.append([ts, current, anon, inactive, working])

    def run(self):
        i = 0
        while not self.stop_event.is_set():
            try:
                self.sample()
                if i % 4 == 0:
                    try:
                        st = docker_stats_peak()
                        with self.lock:
                            for name, d in st.items():
                                cur = self.container_peaks.setdefault(name, {"bytes": 0, "human": "", "docker_mem_percent": ""})
                                if d["bytes"] > cur["bytes"]:
                                    cur.update(d)
                    except Exception as exc:  # noqa: BLE001
                        with self.lock:
                            self.errors.append(f"docker stats: {exc}")
            except Exception as exc:  # noqa: BLE001
                with self.lock:
                    if len(self.errors) < 5:
                        self.errors.append(f"sample: {exc}")
            i += 1
            self.stop_event.wait(self.interval)


def pg_rows(sql: str) -> list[list[str]]:
    rc, out = run(["docker", "exec", "fin-pg", "psql", "-U", "fin_admin", "-d", "fin_gov", "-At", "-F", "|", "-c", sql])
    if rc != 0:
        raise RuntimeError(f"psql failed: {out[:300]}")
    return [ln.split("|") for ln in out.strip().splitlines() if ln.strip()]


def pg_json(sql: str):
    rc, out = run(["docker", "exec", "fin-pg", "psql", "-U", "fin_admin", "-d", "fin_gov", "-At", "-c",
                   f"SELECT COALESCE(json_agg(row_to_json(x)), '[]'::json)::text FROM ({sql}) x"])
    if rc != 0:
        raise RuntimeError(f"psql json failed: {out[:300]}")
    return json.loads(out.strip() or "[]")


def hbase_count() -> int | None:
    rc, out = run(["docker", "exec", "-i", "fin-hbase", "bash", "-c", "/opt/hbase/bin/hbase shell -n"],
                  timeout=300, input_text=f"count '{HBASE_TABLE}', INTERVAL=>100000\nexit\n")
    m = re.findall(r"=>\s*(\d+)", out)
    if m:
        return int(m[-1])
    m = re.findall(r"(\d+)\s+row\(s\)", out)
    return int(m[-1]) if m else None


def run_experiment(script: str, extra_args: list[str], log_name: str, timeout: int = 420) -> int:
    cwd = "/warehouse_hdfs/_state/_cwd"
    cmd_str = (
        f"mkdir -p {cwd} && cd {cwd} && {SPARK_SUBMIT} --master local[2] --driver-memory 1536m "
        "--conf 'spark.driver.extraJavaOptions=-Dderby.system.home=/warehouse_hdfs/_state/derby "
        "-XX:MaxMetaspaceSize=256m -XX:ReservedCodeCacheSize=128m' "
        "--conf spark.local.dir=/warehouse_hdfs/_state/spark-tmp "
        "--conf spark.sql.warehouse.dir=/warehouse_hdfs/_state/spark-warehouse "
        "--conf spark.ui.enabled=true "
        "--conf spark.driver.host=127.0.0.1 "
        "--conf spark.driver.bindAddress=127.0.0.1 "
        f"/spark-jobs/{script} " + " ".join(extra_args) + f" > /logs/{log_name} 2>&1"
    )
    rc, _ = run(["docker", "exec", "fin-etl", "bash", "-c", cmd_str], timeout=timeout)
    return rc


def read_json(path: Path):
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else None


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=str(LOGS / "t4_acceptance.json"))
    ap.add_argument("--skip-pytest", action="store_true")
    args = ap.parse_args()
    t_start = time.time()
    ev: dict = {
        "evidence_version": "t4_acceptance.v1", "generated_at": now_iso(), "repo_root": str(REPO),
        "batch_id": BATCH, "stat_date": STAT_DATE, "data_origin": ORIGIN, "evidence_label": LABEL,
        "passed": False, "errors": [], "checks": [],
    }
    checks: list[dict] = []

    def check(name: str, passed: bool, **details):
        rec = {"name": name, "passed": bool(passed), **details}
        checks.append(rec)
        if not passed:
            ev["errors"].append(f"{name}: {json.dumps(details, ensure_ascii=False, default=str)[:400]}")

    def tail_check(name: str, passed: bool, **details):
        check(name, passed, **details)

    # ---------------- pre-flight ----------------
    rc, head = run(["git", "rev-parse", "HEAD"], )
    ev["git_head_before"] = head.strip() if rc == 0 else None
    rc, st = run(["git", "status", "--porcelain"])
    ev["git_status_before"] = st.strip().splitlines() if rc == 0 else []
    ev["containers_at_start"] = inspect_containers()
    ev["risk_mart_row_counts_pre"] = {
        t: int(pg_rows(f"SELECT count(*) FROM risk_mart.{t}")[0][0]) for t in ADS_TABLES}
    ev["gov_etl_runs_count_pre"] = int(pg_rows("SELECT count(*) FROM public.gov_etl_runs")[0][0])
    ods_pre = snapshot_ods()
    ev["ods_snapshot_pre"] = {"file_count": len(ods_pre), "aggregate_sha256": hashlib.sha256(
        json.dumps(ods_pre, sort_keys=True).encode()).hexdigest()}

    # clean only git-ignored state dirs inside warehouse_hdfs
    for d in (WAREHOUSE / "_state" / "_staging", WAREHOUSE / "_state" / "_trash", WAREHOUSE / "_state" / "bench"):
        if d.exists():
            shutil.rmtree(d, ignore_errors=True)
    for old in LOGS.glob("t4_*.json"):
        old.unlink()

    # ---------------- HBase init ----------------
    hbase_init_json = LOGS / "t4_hbase_init.json"
    rc, out = run([sys.executable, str(REPO / "scripts" / "init_hbase_profile.py"), "--recreate",
                   "--json-out", str(hbase_init_json)], timeout=240)
    ev["hbase_init"] = read_json(hbase_init_json) or {"rc": rc, "out": out[-400:]}
    check("hbase_table_initialized", rc == 0 and (ev["hbase_init"].get("status") == "SUCCEEDED"),
          table=HBASE_TABLE, status=ev["hbase_init"].get("status"))

    # ---------------- RUN1 / RUN2 ----------------
    monitor = MemoryMonitor(interval=1.0)
    monitor.start()
    runs: dict[str, dict] = {}
    stg_run_ids = []
    try:
        for run_tag in ("RUN1", "RUN2"):
            t0 = time.time()
            rc, out = run(["docker", "exec", "fin-etl", "python", "/scripts/run_t4_pipeline.py",
                           "--batch-id", BATCH, "--stat-date", STAT_DATE, "--run-tag", run_tag,
                           "--out", f"/logs/t4_pipeline_{run_tag}.json"], timeout=900)
            dur = round(time.time() - t0, 2)
            pipe = read_json(LOGS / f"t4_pipeline_{run_tag}.json")
            stg_run_ids.append(pipe.get("staging_run_id") if pipe else None)
            ref_rc, ref_out = run(["docker", "exec", "fin-etl", "python", "/scripts/t4_reference_metrics.py",
                                   "--batch-id", BATCH, "--pipeline-result", f"/logs/t4_pipeline_{run_tag}.json",
                                   "--out", f"/logs/t4_reference_{run_tag}.json"], timeout=300)
            ref = read_json(LOGS / f"t4_reference_{run_tag}.json")
            runs[run_tag] = {"tag": run_tag, "rc": rc, "duration_sec": dur, "pipeline": pipe,
                             "reference_rc": ref_rc, "reference": ref,
                             "pipeline_json": f"logs/t4_pipeline_{run_tag}.json",
                             "reference_json": f"logs/t4_reference_{run_tag}.json"}
            check(f"{run_tag}_pipeline_succeeded", rc == 0 and pipe and pipe.get("status") == "SUCCEEDED",
                  rc=rc, status=pipe.get("status") if pipe else None,
                  errors=(pipe or {}).get("errors"))
            check(f"{run_tag}_reference_metrics_succeeded",
                  ref_rc == 0 and ref and ref.get("status") == "SUCCEEDED",
                  rc=ref_rc, status=ref.get("status") if ref else None, errors=(ref or {}).get("errors")[:5])
            if run_tag == "RUN1":
                ev["hbase_count_run1"] = hbase_count()
    finally:
        monitor.stop_event.set()
        monitor.join(timeout=10)
    ev["runs"] = {k: {kk: vv for kk, vv in v.items() if kk not in ("pipeline", "reference")} for k, v in runs.items()}
    pipe1, pipe2 = runs["RUN1"]["pipeline"] or {}, runs["RUN2"]["pipeline"] or {}
    ref1, ref2 = runs["RUN1"]["reference"] or {}, runs["RUN2"]["reference"] or {}

    # ---------------- HBase verification ----------------
    rc, out = run(["docker", "exec", "fin-etl", "python", "/scripts/t4_verify_hbase.py",
                   "--batch-id", BATCH, "--stat-date", STAT_DATE, "--sample", "25",
                   "--out", "/logs/t4_hbase_verify_RUN2.json"], timeout=180)
    hb_verify = read_json(LOGS / "t4_hbase_verify_RUN2.json")
    ev["hbase_verify"] = {k: v for k, v in (hb_verify or {}).items() if k != "samples"}
    ev["hbase_verify"]["sample_rows"] = (hb_verify or {}).get("samples", [])
    hb_count_run2 = hbase_count()
    ev["hbase_count_run2"] = hb_count_run2
    check("hbase_init_recreate_clean", ev.get("hbase_init", {}).get("status") == "SUCCEEDED")
    check("hbase_row_count_equals_profile_clients",
          ev.get("hbase_count_run1") == 100000 and hb_count_run2 == 100000,
          run1=ev.get("hbase_count_run1"), run2=hb_count_run2, target=100000)
    check("hbase_sample_25_rowkeys_cf_match",
          bool(hb_verify) and hb_verify.get("status") == "SUCCEEDED" and hb_verify.get("mismatch_fields_total") == 0
          and hb_verify.get("labels_ok_in_samples") is True,
          sample_size=(hb_verify or {}).get("sample_size"),
          mismatch_fields_total=(hb_verify or {}).get("mismatch_fields_total"),
          labels_ok=(hb_verify or {}).get("labels_ok_in_samples"))

    # ---------------- experiments: fan-out counter-example ----------------
    rc_fan = run_experiment("exp_fanout_counterexample.py",
                            ["--batch-id", BATCH, "--run-tag", "RUN2", "--out", "/logs/t4_fanout_probe.json"],
                            "t4_fanout_probe.log")
    fan = read_json(LOGS / "t4_fanout_probe.json")
    ev["fanout_counterexample"] = fan
    fan_ok = bool(fan) and fan.get("status") == "SUCCEEDED" and all(
        c["naive_rows_inflated"] and c["naive_amt_inflated"] and c["preagg_rows_equal_truth"]
        and c["preagg_amt_equal_truth"] for c in fan.get("children", {}).values()) and len(fan.get("children", {})) == 4
    check("fanout_counterexample_naive_inflated_preagg_exact", rc_fan == 0 and fan_ok,
          rc=rc_fan, children={k: {"naive_rows": v["naive_join_rows"], "naive_sum": v["naive_join_sum_amt_credit"],
                                   "preagg_rows": v["preagg_join_rows"], "preagg_sum": v["preagg_join_sum_amt_credit"]}
                               for k, v in (fan or {}).get("children", {}).items()})

    # ---------------- experiments: A/B tuning benchmark ----------------
    ab = {}
    for mode in ("baseline", "optimized"):
        rc_ab = run_experiment("exp_tuning_ab.py",
                               ["--batch-id", BATCH, "--run-tag", "RUN2", "--mode", mode,
                                "--out", f"/logs/t4_bench_{mode}.json"], f"t4_bench_{mode}.log")
        res = read_json(LOGS / f"t4_bench_{mode}.json")
        ab[mode] = {"rc": rc_ab, "result": res}
    ev["tuning_ab"] = ab
    b_res, o_res = (ab["baseline"]["result"] or {}), (ab["optimized"]["result"] or {})
    ab_ok = (ab["baseline"]["rc"] == 0 and ab["optimized"]["rc"] == 0
             and b_res.get("status") == "SUCCEEDED" and o_res.get("status") == "SUCCEEDED"
             and b_res.get("output_rows") == o_res.get("output_rows")
             and b_res.get("output_logical_sha256") == o_res.get("output_logical_sha256")
             and (o_res.get("output_parquet_files") or 999) < (b_res.get("output_parquet_files") or 0))
    ev["tuning_ab_table"] = [
        {"metric": "Wall time (s)", "baseline": b_res.get("wall_time_sec"), "optimized": o_res.get("wall_time_sec")},
        {"metric": "Spark stages (total)", "baseline": b_res.get("stage_count_total"), "optimized": o_res.get("stage_count_total")},
        {"metric": "Shuffle write (bytes)", "baseline": b_res.get("shuffle_write_bytes_total"), "optimized": o_res.get("shuffle_write_bytes_total")},
        {"metric": "Shuffle read (bytes)", "baseline": b_res.get("shuffle_read_bytes_total"), "optimized": o_res.get("shuffle_read_bytes_total")},
        {"metric": "Output Parquet files", "baseline": b_res.get("output_parquet_files"), "optimized": o_res.get("output_parquet_files")},
        {"metric": "Output rows", "baseline": b_res.get("output_rows"), "optimized": o_res.get("output_rows")},
        {"metric": "Output logical SHA-256", "baseline": b_res.get("output_logical_sha256"), "optimized": o_res.get("output_logical_sha256")},
    ]
    check("tuning_ab_measured_and_equivalent_output", ab_ok,
          baseline={k: b_res.get(k) for k in ("wall_time_sec", "stage_count_total", "shuffle_write_bytes_total",
                                              "output_parquet_files", "output_rows")},
          optimized={k: o_res.get(k) for k in ("wall_time_sec", "stage_count_total", "shuffle_write_bytes_total",
                                               "output_parquet_files", "output_rows")})

    # ---------------- invariants / metrics (RUN2) ----------------
    ev["metrics"] = ref2.get("metrics", {})
    ev["invariants"] = ref2.get("invariants", {})
    ev["reference_audit"] = ref2.get("reference_audit", {})
    ev["spark_portfolio"] = ref2.get("spark_portfolio", {})
    check("independent_recompute_12_metrics_match",
          bool(ref2) and ref2.get("status") == "SUCCEEDED" and len(ref2.get("metrics", {})) == 12
          and all(m.get("pass") for m in ref2.get("metrics", {}).values()),
          failed=[k for k, m in (ref2.get("metrics", {}) or {}).items() if not m.get("pass")])
    check("amount_row_invariants_zero_diff",
          bool(ref2) and all(v.get("pass") for v in (ref2.get("invariants", {}) or {}).values()),
          invariants=ref2.get("invariants"))

    dwd2 = pipe2.get("spark_dwd", {})
    ads2 = pipe2.get("spark_ads", {})
    app_audit = dwd2.get("audits", {}).get("application", {})
    inst_audit = dwd2.get("audits", {}).get("installments_payments", {})
    check("sentinel_365243_null_and_flag_audited",
          app_audit.get("sentinel_rows") == 18005 and app_audit.get("sentinel_flag_rows") == 18005
          and app_audit.get("clean_days_employed_null_rows") == 18005 and app_audit.get("sentinel_leak_rows") == 0
          and inst_audit.get("dpd_formula_bad_rows") == 0 and inst_audit.get("is_due_flag_bad_rows") == 0
          and inst_audit.get("dpd30_without_pos_rows") == 0,
          sentinel_rows=app_audit.get("sentinel_rows"), sentinel_flag_rows=app_audit.get("sentinel_flag_rows"),
          clean_null_rows=app_audit.get("clean_days_employed_null_rows"), sentinel_leak_rows=app_audit.get("sentinel_leak_rows"),
          dpd_formula_bad_rows=inst_audit.get("dpd_formula_bad_rows"))
    seg_info = ads2.get("segments", {})
    seg_ok = bool(seg_info) and seg_info.get("small_buckets_suppressed") == [] and seg_info.get("small_buckets_merged") == [] \
        and all(v["min_apply_cnt"] >= 50 for v in seg_info.get("summary", {}).values()) \
        and sorted(seg_info.get("summary", {}).keys()) == ["AGE_BAND", "EDUCATION", "INCOME_BAND", "REGION_RATING"]
    check("segment_min_sample_50_and_4_allowed_dims", seg_ok,
          min_apply_cnt_by_dim={k: v.get("min_apply_cnt") for k, v in seg_info.get("summary", {}).items()},
          suppressed=seg_info.get("small_buckets_suppressed"), merged=seg_info.get("small_buckets_merged"),
          threshold=seg_info.get("min_sample_threshold"))
    check("dwd_fanout_guard_one_row_per_customer",
          dwd2.get("fanout_guard", {}).get("one_row_per_customer") is True
          and dwd2.get("fanout_guard", {}).get("sum_amt_credit_equal") is True,
          fanout_guard=dwd2.get("fanout_guard"))

    # ---------------- idempotency RUN1 vs RUN2 ----------------
    idem_tables = {}
    all_same = bool(pipe1) and bool(pipe2)
    if pipe1 and pipe2:
        for layer, tables in (("dwd", DWD_TABLES), ("ads", ADS_TABLES)):
            src1 = pipe1.get("spark_dwd" if layer == "dwd" else "spark_ads", {}).get("outputs", {})
            src2 = pipe2.get("spark_dwd" if layer == "dwd" else "spark_ads", {}).get("outputs", {})
            for t in tables:
                a, b = src1.get(t, {}), src2.get(t, {})
                same = all(a.get(k) == b.get(k) for k in ("rows", "logical_content_sha256", "amount_sums", "column_count"))
                idem_tables[t] = {
                    "rows_run1": a.get("rows"), "rows_run2": b.get("rows"),
                    "logical_sha_run1": a.get("logical_content_sha256"), "logical_sha_run2": b.get("logical_content_sha256"),
                    "hash_equal": a.get("logical_content_sha256") == b.get("logical_content_sha256"),
                    "amount_sums_equal": a.get("amount_sums") == b.get("amount_sums"),
                    "hash_exclude_columns": a.get("hash_exclude_columns", []),
                    "same": same,
                }
                all_same = all_same and same
        # hbase replay buffer also deterministic
        hb1 = pipe1.get("spark_hbase_profile", {})
        hb2 = pipe2.get("spark_hbase_profile", {})
        ev["idempotency_hbase_buffer"] = {
            "rows_run1": hb1.get("rows"), "rows_run2": hb2.get("rows"),
            "logical_sha_run1": hb1.get("logical_content_sha256"), "logical_sha_run2": hb2.get("logical_content_sha256"),
            "same": hb1.get("rows") == hb2.get("rows") and hb1.get("logical_content_sha256") == hb2.get("logical_content_sha256"),
        }
        all_same = all_same and ev["idempotency_hbase_buffer"]["same"]
    ev["idempotency"] = {"tables": idem_tables, "all_same": all_same,
                         "note": "ADS/DWS logical hash excludes volatile as_of_ts (publication timestamp); "
                                 "as_of_ts differs per run by design and is excluded from the row-level hash."}
    check("run1_run2_idempotent_rows_amounts_logical_hash", all_same,
          differing=[k for k, v in idem_tables.items() if not v["same"]])
    check("run1_run2_hbase_count_stable", ev.get("hbase_count_run1") == hb_count_run2 == 100000)

    # ---------------- PG checks ----------------
    mart_tables = [r[0] for r in pg_rows(
        "SELECT table_name FROM information_schema.tables WHERE table_schema='risk_mart' ORDER BY 1")]
    mart_counts = {t: int(pg_rows(f"SELECT count(*) FROM risk_mart.{t}")[0][0]) for t in ADS_TABLES}
    stg_info = {}
    for t in ADS_TABLES:
        stg_name = f"{t}_stg"
        cnt = int(pg_rows(f"SELECT count(*) FROM risk_staging.{stg_name}")[0][0])
        has_apply = bool(pg_rows(f"SELECT count(*) FROM information_schema.columns WHERE table_schema='risk_staging' "
                                 f"AND table_name='{stg_name}' AND column_name='apply_cnt'")[0][0] != "0")
        min_apply = None
        if has_apply:
            min_apply = int(pg_rows(f"SELECT COALESCE(min(apply_cnt),0) FROM risk_staging.{stg_name}")[0][0])
        run_ids = [r[0] for r in pg_rows(f"SELECT DISTINCT run_id::text FROM risk_staging.{stg_name}")]
        stg_info[t] = {"staging_table": f"risk_staging.{stg_name}", "rows": cnt, "distinct_run_ids": len(run_ids),
                       "min_apply_cnt": min_apply}
    seg_dims = [r[0] for r in pg_rows("SELECT DISTINCT segment_type FROM risk_staging.dws_risk_segment_d_stg ORDER BY 1")]
    seg_bad_cnt = int(pg_rows("SELECT count(*) FROM risk_staging.dws_risk_segment_d_stg WHERE apply_cnt < 50")[0][0])
    recon_fail = int(pg_rows("SELECT count(*) FROM risk_staging.ads_recon_check_d_stg WHERE recon_status <> 'PASS'")[0][0])
    stg_no_skid = int(pg_rows("SELECT count(*) FROM information_schema.columns WHERE table_schema IN ('risk_staging','risk_mart') "
                              "AND (column_name ILIKE '%sk_id%' OR column_name ILIKE '%customer_id%')")[0][0])
    # ledger rows for T4 runs
    ledger_ids = []
    for p in (pipe1, pipe2):
        for job in ("spark_dwd", "spark_ads", "spark_hbase_profile"):
            rid = (p.get(job) or {}).get("gov_etl_run_id")
            if rid:
                ledger_ids.append(rid)
    ledger = pg_json(
        "SELECT run_id::text, batch_id, job_name, status, exit_code, rows_read, rows_written, data_origin, "
        "evidence_label, quality_status, config_hash, started_at::text, finished_at::text "
        f"FROM public.gov_etl_runs WHERE run_id IN ({','.join(chr(39)+i+chr(39) for i in ledger_ids) or 'NULL'}) "
        "ORDER BY started_at")
    ev["pg"] = {
        "risk_mart_tables": mart_tables, "risk_mart_row_counts_after": mart_counts,
        "staging": stg_info, "staging_segment_dims": seg_dims,
        "staging_segment_rows_below_50": seg_bad_cnt, "staging_recon_non_pass_rows": recon_fail,
        "skid_like_columns_in_whitelist_or_staging": stg_no_skid,
        "ledger_rows": ledger,
    }
    check("risk_mart_exactly_3_tables_and_untouched_by_t4",
          sorted(mart_tables) == sorted(ADS_TABLES) and all(v == 0 for v in mart_counts.values()),
          tables=mart_tables, counts=mart_counts)
    check("staging_loaded_with_expected_rows",
          all(stg_info[t]["rows"] == ads2.get("outputs", {}).get(t, {}).get("rows") and stg_info[t]["distinct_run_ids"] == 1
              for t in ADS_TABLES),
          staging=stg_info)
    check("staging_dws_min_apply_cnt_50_only_4_dims",
          seg_dims == ["AGE_BAND", "EDUCATION", "INCOME_BAND", "REGION_RATING"] and seg_bad_cnt == 0,
          dims=seg_dims, below_50=seg_bad_cnt)
    check("staging_recon_all_pass", recon_fail == 0, non_pass_rows=recon_fail)
    check("no_customer_identifiers_in_whitelist_or_staging", stg_no_skid == 0, skid_like_columns=stg_no_skid)
    check("gov_etl_runs_recorded_6_jobs_succeeded",
          len(ledger) == 6 and all(r["status"] == "SUCCEEDED" for r in ledger)
          and sorted(r["job_name"] for r in ledger) == sorted(["spark_dwd", "spark_ads", "spark_hbase_profile"] * 2)
          and all(r["data_origin"] == ORIGIN and r["evidence_label"] == LABEL for r in ledger),
          rows=len(ledger), statuses=[r["status"] for r in ledger])
    # risk_ro isolation: can read risk_mart (empty ok), denied on risk_staging
    rc_ro1, out_ro1 = run(["docker", "exec", "fin-pg", "psql", "-U", "risk_ro", "-d", "fin_gov", "-At", "-c",
                           "SELECT count(*) FROM risk_mart.ads_portfolio_risk_d"])
    rc_ro2, out_ro2 = run(["docker", "exec", "fin-pg", "psql", "-U", "risk_ro", "-d", "fin_gov", "-At", "-c",
                           "SELECT count(*) FROM risk_staging.ads_portfolio_risk_d_stg"])
    ro_stg_denied = rc_ro2 != 0 and ("permission denied" in out_ro2 or "does not exist" in out_ro2)
    ev["role_isolation"] = {"risk_ro_can_read_risk_mart": rc_ro1 == 0, "risk_ro_staging_denied": ro_stg_denied,
                            "risk_ro_staging_error": out_ro2.strip()[:200]}
    check("risk_ro_cannot_read_staging_schema", rc_ro1 == 0 and ro_stg_denied)

    # ---------------- memory / OOM ----------------
    containers_end = inspect_containers()
    limits = {n: c["memory_limit_bytes"] for n, c in containers_end.items()}
    etl_limit = limits.get("fin-etl", 0)
    threshold = int(etl_limit * 0.85)
    fe = monitor.fin_etl
    effective_peak = max(fe["peak_working_set_bytes"], fe["peak_anon_bytes"])
    ev["memory"] = {
        "fin_etl_mem_limit_bytes": etl_limit, "fin_etl_mem_limit_gib": round(etl_limit / GIB, 3),
        "threshold_85pct_bytes": threshold, "threshold_85pct_gib": round(threshold / GIB, 3),
        "monitor_samples": fe["samples"], "monitor_window": [fe["first_sample_at"], fe["last_sample_at"]],
        "fin_etl_sampled_peak_working_set_bytes": fe["peak_working_set_bytes"],
        "fin_etl_sampled_peak_working_set_gib": round(fe["peak_working_set_bytes"] / GIB, 3),
        "fin_etl_sampled_peak_working_set_percent_of_limit": round(fe["peak_working_set_bytes"] / etl_limit * 100, 2) if etl_limit else None,
        "fin_etl_sampled_peak_anon_bytes": fe["peak_anon_bytes"],
        "fin_etl_sampled_peak_current_incl_file_cache_bytes": fe["peak_current_bytes"],
        "fin_etl_cgroup_memory_peak_lifetime_bytes": fe.get("last_cgroup_memory_peak_bytes"),
        "fin_etl_cgroup_memory_peak_lifetime_note":
            "cgroup v2 memory.peak is container-lifetime high-watermark (read-only inside container) and "
            "includes reclaimable page cache (file pages); it was already saturated at the container limit "
            "before T4 acceptance started, so the T4 window is judged by sampled working set (current - inactive_file, "
            "same definition as docker stats) and anon peak.",
        "effective_peak_bytes": effective_peak,
        "effective_peak_gib": round(effective_peak / GIB, 3),
        "effective_peak_percent_of_limit": round(effective_peak / etl_limit * 100, 2) if etl_limit else None,
        "effective_peak_below_85pct": effective_peak < threshold,
        "all_container_peaks_sampled": monitor.container_peaks,
        "containers_at_end": {n: {k: c[k] for k in ("status", "running", "oom_killed", "restart_count", "memory_limit_gib")}
                              for n, c in containers_end.items()},
        "container_limits": limits,
        "monitor_errors": monitor.errors,
        "sample_timeline_fields": ["ts", "current_bytes", "anon_bytes", "inactive_file_bytes", "working_set_bytes"],
        "sample_timeline": monitor.timeline,
    }
    oom_any = any(c["oom_killed"] for c in containers_end.values()) or any(
        c["oom_killed"] for c in ev["containers_at_start"].values())
    check("fin_etl_memory_peak_below_85pct_of_limit", effective_peak < threshold,
          effective_peak_bytes=effective_peak, threshold_bytes=threshold,
          percent=ev["memory"]["effective_peak_percent_of_limit"])
    check("no_container_oom_killed_and_all_running",
          not oom_any and all(c["status"] == "running" for c in containers_end.values()),
          oom_any=oom_any, statuses={n: c["status"] for n, c in containers_end.items()})

    # ---------------- Derby residue / state dir ----------------
    rc, derby_out = run(["docker", "exec", "fin-etl", "sh", "-c",
                         "for p in /metastore_db /derby.log /tmp/metastore_db /tmp/derby.log "
                         "/warehouse_hdfs/metastore_db /warehouse_hdfs/derby.log "
                         "/warehouse_hdfs/_state/_cwd/metastore_db /warehouse_hdfs/_state/_cwd/derby.log "
                         "/spark-warehouse; do [ -e \"$p\" ] && echo \"FOUND $p\"; done; "
                         "echo '---STATE---'; ls -la /warehouse_hdfs/_state; echo '---DERBY---'; ls -la /warehouse_hdfs/_state/derby; "
                         "echo '---CWD---'; ls -la /warehouse_hdfs/_state/_cwd"])
    found = [ln[6:] for ln in derby_out.splitlines() if ln.startswith("FOUND ")]
    host_residue = [str(p) for p in (REPO / "metastore_db", REPO / "derby.log", REPO / "spark-warehouse") if p.exists()]
    ev["derby_residue"] = {"container_forbidden_found": found, "host_repo_forbidden_found": host_residue,
                           "state_dir_listing": derby_out[-2500:]}
    check("no_metastore_db_or_derby_log_residue", not found and not host_residue, found=found, host=host_residue)

    # ---------------- ODS untouched & warehouse git hygiene ----------------
    ods_post = snapshot_ods()
    ev["ods_untouched"] = {"same": ods_pre == ods_post, "file_count": len(ods_post),
                           "aggregate_sha256": hashlib.sha256(json.dumps(ods_post, sort_keys=True).encode()).hexdigest()}
    check("ods_partitions_untouched_by_t4", ods_pre == ods_post)
    rc_ign, out_ign = run(["git", "check-ignore", "warehouse_hdfs"])
    rc_ls, out_ls = run(["git", "ls-files", "warehouse_hdfs"])
    rc_st, out_st = run(["git", "status", "--porcelain", "--", "warehouse_hdfs"])
    ev["git_hygiene"] = {"warehouse_gitignored": rc_ign == 0 and out_ign.strip() == "warehouse_hdfs",
                         "tracked_warehouse_files": [x for x in out_ls.strip().splitlines() if x],
                         "status_warehouse": out_st.strip()}
    check("warehouse_hdfs_gitignored_and_untracked",
          rc_ign == 0 and not out_ls.strip() and not out_st.strip())
    # governance labels on every manifest
    labels_ok = True
    label_details = {}
    for p in (pipe1, pipe2):
        for job in ("spark_dwd", "spark_ads"):
            for t, o in (p.get(job, {}).get("outputs", {}) or {}).items():
                ok = o.get("data_origin") == ORIGIN and o.get("evidence_label") == LABEL
                labels_ok = labels_ok and ok
                if not ok:
                    label_details[t] = [o.get("data_origin"), o.get("evidence_label")]
    ev["governance_labels"] = {"all_outputs_synthetic_label": labels_ok, "bad": label_details}
    check("all_outputs_labelled_synthetic_mock", labels_ok)
    # data-lineage columns present in dwd_client_wide and staged rows
    stg_labels = pg_rows("SELECT DISTINCT data_origin, evidence_label FROM risk_staging.ads_portfolio_risk_d_stg")
    check("staging_rows_carry_origin_and_label", stg_labels == [[ORIGIN, LABEL]], rows=stg_labels)

    # ---------------- pytest ----------------
    # The pytest suite validates this evidence file, so publish the pre-pytest evidence first,
    # then run the suite and rewrite the file with the real pytest result.
    ev["checks"] = checks
    ev["passed"] = all(c["passed"] for c in checks) and not ev["errors"]
    ev["pytest"] = {"status": "pending_in_acceptance_run", "rc": 0, "passed_count": 0, "failed_count": 0}
    Path(args.out).write_text(json.dumps(ev, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    if not args.skip_pytest:
        p = subprocess.run([sys.executable, "-m", "pytest", "-q"], cwd=str(REPO), capture_output=True, text=True,
                           timeout=600)
        out = (p.stdout or "") + (p.stderr or "")
        m_pass = re.search(r"(\d+)\s+passed", out)
        m_fail = re.search(r"(\d+)\s+failed", out)
        ev["pytest"] = {"status": "completed", "rc": p.returncode,
                        "passed_count": int(m_pass.group(1)) if m_pass else 0,
                        "failed_count": int(m_fail.group(1)) if m_fail else 0, "tail": out.strip().splitlines()[-6:]}
        check("pytest_full_suite_green", p.returncode == 0 and ev["pytest"]["failed_count"] == 0,
              rc=p.returncode, passed_count=ev["pytest"]["passed_count"], failed_count=ev["pytest"]["failed_count"],
              tail=ev["pytest"]["tail"])

    ev["checks"] = checks
    ev["passed"] = all(c["passed"] for c in checks) and not ev["errors"]
    ev["finished_at"] = now_iso()
    ev["elapsed_sec"] = round(time.time() - t_start, 2)
    Path(args.out).write_text(json.dumps(ev, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    print(json.dumps({"passed": ev["passed"], "checks_total": len(checks),
                      "checks_failed": [c["name"] for c in checks if not c["passed"]],
                      "errors": ev["errors"][:10], "elapsed_sec": ev["elapsed_sec"]}, ensure_ascii=False))
    return 0 if ev["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())