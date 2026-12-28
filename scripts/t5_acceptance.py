#!/usr/bin/env python3
"""T5 governance acceptance on the host (stdlib only, drives docker exec / psql).

Covers: main gate+publish, idempotent rerun, sandbox fault-injection drills (run inside fin-etl),
Last-Good hash invariants, risk_ro isolation probes, recon report, memory/OOM checks, workspace hashing,
evidence JSON at logs/t5_acceptance.json, and a final pytest run recorded into the same evidence file.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import re
import subprocess
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LOGS = ROOT / "logs"
WAREHOUSE = ROOT / "warehouse_hdfs"
sys.path.insert(0, str(ROOT / "scripts"))

BATCH = "T2-20261228-SEED42"
STAT = "2026-12-28"
ORIGIN = "SYNTHETIC_HOME_CREDIT_SEED42"
LABEL = "模拟"
CONTAINERS = ["fin-api", "fin-etl", "fin-hbase", "fin-mongo", "fin-mssql", "fin-pg", "fin-web"]
MART_TABLES = ["ads_portfolio_risk_d", "dws_risk_segment_d", "ads_recon_check_d"]
STG_TABLES = ["ads_portfolio_risk_d_stg", "dws_risk_segment_d_stg", "ads_recon_check_d_stg"]
GIB = 1024 ** 3

pm = subprocess.run  # alias


def now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def run(cmd, *, input_text=None, timeout=1800):
    p = pm(cmd, input=input_text, text=True, capture_output=True, encoding="utf-8", errors="replace",
           timeout=timeout)
    return p.returncode, p.stdout, p.stderr


def psql(sql: str, user: str | None = None):
    if user is None:
        cmd = ["docker", "exec", "-i", "fin-pg", "bash", "-c",
               'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At -F"|"']
        return run(cmd, input_text=sql)
    cmd = ["docker", "exec", "fin-pg", "psql", "-U", user, "-d", "fin_gov", "-At", "-t", "-c", sql]
    return run(cmd, timeout=60)


def psql_json(sql: str):
    rc, out, err = psql(sql)
    if rc != 0:
        raise RuntimeError(f"psql failed rc={rc}: {err}")
    text = out.strip()
    return json.loads(text) if text else None


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with p.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def snapshot_tree(base: Path, subdirs: list[str]) -> dict:
    entries = {}
    for sub in subdirs:
        root = base / sub
        if not root.exists():
            continue
        for p in sorted(root.rglob("*")):
            if not p.is_file():
                continue
            rel = p.relative_to(base).as_posix()
            if "drill_sandbox" in rel.split("/"):
                continue
            entries[rel] = sha256_file(p)
    joined = "\n".join(f"{k}:{v}" for k, v in sorted(entries.items()))
    return {
        "file_count": len(entries),
        "tree_sha256": hashlib.sha256(joined.encode()).hexdigest(),
        "by_dir": {sub: sum(1 for k in entries if k.startswith(sub + "/")) for sub in subdirs},
    }


def mart_snapshot() -> dict:
    tables = {}
    for t in MART_TABLES:
        tables[t] = psql_json(f"""
            SELECT json_build_object(
              'rows', count(*),
              'md5_including_as_of_ts', COALESCE(md5(string_agg(to_jsonb(x)::text, '|' ORDER BY to_jsonb(x)::text)), ''),
              'max_as_of_ts', max(as_of_ts),
              'origins', COALESCE(json_agg(DISTINCT data_origin), '[]'::json),
              'labels', COALESCE(json_agg(DISTINCT evidence_label), '[]'::json)
            ) FROM risk_mart.{t} x WHERE stat_date = '{STAT}'
        """)
    combined = hashlib.sha256(json.dumps(tables, sort_keys=True, default=str).encode()).hexdigest()
    return {"tables": tables, "combined_sha256": combined}


def staging_snapshot() -> dict:
    out = {}
    for t in STG_TABLES:
        out[t] = psql_json(f"""
            SELECT json_build_object(
              'rows', count(*),
              'md5', COALESCE(md5(string_agg(to_jsonb(x)::text, '|' ORDER BY to_jsonb(x)::text)), '')
            ) FROM risk_staging.{t} x
        """)
    out["combined_sha256"] = hashlib.sha256(json.dumps({k: v for k, v in out.items()}, sort_keys=True).encode()).hexdigest()
    return out


def containers_status() -> dict:
    rc, out, err = run(["docker", "inspect", "--format",
                        "{{.Name}}|{{.State.Status}}|{{.State.OOMKilled}}|{{.RestartCount}}|{{.HostConfig.Memory}}"]
                       + CONTAINERS)
    res = {}
    for line in out.strip().splitlines():
        parts = line.strip().split("|")
        if len(parts) != 5:
            continue
        name = parts[0].lstrip("/")
        res[name] = {"status": parts[1], "oom_killed": parts[2].lower() == "true",
                     "restart_count": int(parts[3]), "memory_limit_bytes": int(parts[4]),
                     "memory_limit_gib": round(int(parts[4]) / GIB, 3)}
    return res


class MemoryMonitor(threading.Thread):
    def __init__(self, interval=0.8):
        super().__init__(daemon=True)
        self.interval = interval
        self.stop_event = threading.Event()
        self.samples = []
        self.errors = []
        self.peak_working_set = 0
        self.peak_current = 0
        self.peak_anon = 0
        self.limit_bytes = None

    def run(self):
        while not self.stop_event.is_set():
            try:
                rc, out, err = run(["docker", "exec", "fin-etl", "bash", "-c",
                                    "cat /sys/fs/cgroup/memory.current; echo @@; cat /sys/fs/cgroup/memory.stat"],
                                   timeout=10)
                if rc == 0 and "@@" in out:
                    cur_part, stat_part = out.split("@@", 1)
                    cur = int(cur_part.strip())
                    kv = {}
                    for line in stat_part.strip().splitlines():
                        bits = line.split()
                        if len(bits) == 2:
                            kv[bits[0]] = int(bits[1])
                    anon = kv.get("anon", 0)
                    inactive_file = kv.get("inactive_file", 0)
                    ws = max(0, cur - inactive_file)
                    self.samples.append([now(), cur, anon, inactive_file, ws])
                    self.peak_current = max(self.peak_current, cur)
                    self.peak_anon = max(self.peak_anon, anon)
                    self.peak_working_set = max(self.peak_working_set, ws)
            except Exception as exc:
                self.errors.append(f"{type(exc).__name__}: {exc}")
            self.stop_event.wait(self.interval)


def main() -> int:
    started = time.time()
    checks = []
    errors = []

    def add(name, ok, detail=None):
        checks.append({"name": name, "ok": bool(ok), "detail": detail})
        if not ok:
            errors.append(f"{name}: {detail}")
        print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" :: {detail}" if not ok else ""), flush=True)

    LOGS.mkdir(exist_ok=True)
    evidence_path = LOGS / "t5_acceptance.json"
    git_rc, git_head, _ = run(["git", "rev-parse", "HEAD"])
    _, git_status, _ = run(["git", "status", "--short"])
    containers_start = containers_status()
    add("containers_running_at_start", all(c["status"] == "running" for c in containers_start.values())
        and len(containers_start) == 7, containers_start)

    pre_mart = mart_snapshot()
    pre_counts = {t: pre_mart["tables"][t]["rows"] for t in MART_TABLES}
    add("baseline_risk_mart_empty_pre_publish",
        pre_counts == {"ads_portfolio_risk_d": 0, "dws_risk_segment_d": 0, "ads_recon_check_d": 0}, pre_counts)
    pre_staging = staging_snapshot()
    pre_stg_counts = {"ads_portfolio_risk_d_stg": pre_staging["ads_portfolio_risk_d_stg"]["rows"],
                      "dws_risk_segment_d_stg": pre_staging["dws_risk_segment_d_stg"]["rows"],
                      "ads_recon_check_d_stg": pre_staging["ads_recon_check_d_stg"]["rows"]}
    add("baseline_staging_rows_1_18_6",
        pre_stg_counts == {"ads_portfolio_risk_d_stg": 1, "dws_risk_segment_d_stg": 18,
                           "ads_recon_check_d_stg": 6}, pre_stg_counts)
    warehouse_pre = snapshot_tree(WAREHOUSE, ["landing", "ods", "dwd", "dws", "ads"])
    add("baseline_ods_files_15", warehouse_pre["by_dir"].get("ods") == 15, warehouse_pre)

    monitor = MemoryMonitor()
    monitor.start()
    time.sleep(1.0)

    # DDL idempotent apply
    rc, out, err = run(["docker", "exec", "fin-etl", "python", "/scripts/pipeline_tool.py", "init-ddl",
                        "--ddl", "/scripts/sql/governance_ddl.sql"])
    add("governance_ddl_idempotent_apply", rc == 0, {"rc": rc, "out": out[-300:], "err": err[-300:]})

    # ---------- MAIN RUN1 ----------
    run1_tag = "T5_MAIN_RUN1"
    rc1, out1, err1 = run(["docker", "exec", "fin-etl", "bash", "/scripts/run_pipeline.sh",
                           "--batch-id", BATCH, "--stat-date", STAT,
                           "--run-tag", run1_tag, "--out", f"/logs/t5_pipeline_{run1_tag}.json"], timeout=900)
    add("main_run1_exit_zero", rc1 == 0, {"rc": rc1, "out_tail": out1[-500:], "err_tail": err1[-500:]})
    pipe1 = json.loads((LOGS / f"t5_pipeline_{run1_tag}.json").read_text(encoding="utf-8"))
    gate1 = json.loads((LOGS / f"t5_gate_{run1_tag}.json").read_text(encoding="utf-8"))
    pub1 = json.loads((LOGS / f"t5_publish_{run1_tag}.json").read_text(encoding="utf-8"))
    rules1 = gate1.get("rules", [])
    required_keys = {"rule_id", "dimension", "severity", "passed", "observed_value", "threshold", "sample_evidence_hash"}
    all_fields = (len(rules1) == 24 and all(required_keys.issubset(r.keys()) for r in rules1)
                  and all(r["sample_evidence_hash"] for r in rules1)
                  and len({r["rule_id"] for r in rules1}) == 24)
    p0_rules1 = [r for r in rules1 if r["severity"] == "P0"]
    p1_rules1 = [r for r in rules1 if r["severity"] == "P1"]
    add("main_run1_gate_24_rules_all_fields", all_fields, {"rule_count": len(rules1)})
    add("main_run1_23_p0_all_pass",
        len(p0_rules1) == 23 and all(r["passed"] for r in p0_rules1),
        [r["rule_id"] for r in p0_rules1 if not r["passed"]])
    add("main_run1_p1_recorded_pass",
        len(p1_rules1) == 1 and p1_rules1[0]["rule_id"] == "GOV-TIM-001" and p1_rules1[0]["passed"]
        and gate1.get("quality_status") == "PASS" and gate1.get("exit_code") == 0,
        {"p1": p1_rules1[0] if p1_rules1 else None, "quality_status": gate1.get("quality_status")})
    add("main_run1_gate_exit_0_quality_PASS",
        gate1.get("exit_code") == 0 and gate1.get("quality_status") == "PASS"
        and gate1.get("failed_rule_ids") == [], gate1.get("failed_rule_ids"))

    gate1_run_id = gate1["run_id"]
    qr1 = psql_json(f"""
        SELECT json_build_object(
          'rows', count(*), 'distinct_rules', count(DISTINCT rule_id),
          'null_observed', count(*) FILTER (WHERE observed_value IS NULL OR observed_value = ''),
          'null_threshold', count(*) FILTER (WHERE threshold IS NULL OR threshold = ''),
          'null_hash', count(*) FILTER (WHERE sample_evidence_hash IS NULL OR sample_evidence_hash = ''),
          'passed_rows', count(*) FILTER (WHERE passed),
          'passed_p0', count(*) FILTER (WHERE passed AND severity='P0'),
          'p0_total', count(*) FILTER (WHERE severity='P0'),
          'distinct_origin', array_agg(DISTINCT data_origin),
          'distinct_label', array_agg(DISTINCT evidence_label)
        ) FROM public.gov_quality_results WHERE run_id='{gate1_run_id}'
    """)
    add("main_run1_quality_results_db_24",
        qr1["rows"] == 24 and qr1["distinct_rules"] == 24 and qr1["null_observed"] == 0
        and qr1["null_threshold"] == 0 and qr1["null_hash"] == 0 and qr1["passed_p0"] == 23
        and qr1["p0_total"] == 23 and qr1["distinct_origin"] == [ORIGIN] and qr1["distinct_label"] == [LABEL], qr1)

    ledger1 = psql_json(f"""
        SELECT COALESCE(json_agg(row_to_json(t) ORDER BY job_name), '[]'::json) FROM (
          SELECT run_id::text, job_name, status, exit_code, quality_status, failed_rule_ids,
                 rows_written, target_watermark, error_summary, batch_id
          FROM public.gov_etl_runs
          WHERE run_id IN ('{pipe1["run_id"]}'::uuid, '{gate1_run_id}'::uuid, '{pub1["run_id"]}'::uuid)
        ) t
    """)
    led1_by_job = {r["job_name"]: r for r in ledger1}
    add("main_run1_ledger_states",
        led1_by_job.get("run_pipeline", {}).get("status") == "SUCCEEDED"
        and led1_by_job.get("run_pipeline", {}).get("exit_code") == 0
        and led1_by_job.get("run_pipeline", {}).get("quality_status") == "PASS"
        and led1_by_job.get("run_pipeline", {}).get("failed_rule_ids") == []
        and led1_by_job.get("quality_gate", {}).get("status") == "SUCCEEDED"
        and led1_by_job.get("quality_gate", {}).get("exit_code") == 0
        and led1_by_job.get("publish_pg", {}).get("status") == "SUCCEEDED"
        and led1_by_job.get("publish_pg", {}).get("rows_written") == 25
        and led1_by_job.get("publish_pg", {}).get("target_watermark") is not None, led1_by_job)
    add("main_run1_publish_status_SUCCEEDED",
        pub1.get("publish_status") == "SUCCEEDED"
        and (pub1["rows_portfolio"], pub1["rows_segment"], pub1["rows_recon"]) == (1, 18, 6),
        {k: pub1.get(k) for k in ("publish_status", "rows_portfolio", "rows_segment", "rows_recon")})

    mart_run1 = mart_snapshot()
    counts1 = {t: mart_run1["tables"][t]["rows"] for t in MART_TABLES}
    add("main_run1_risk_mart_rows_1_18_6",
        counts1 == {"ads_portfolio_risk_d": 1, "dws_risk_segment_d": 18, "ads_recon_check_d": 6}, counts1)
    add("main_run1_risk_mart_labels",
        all(mart_run1["tables"][t]["origins"] == [ORIGIN] and mart_run1["tables"][t]["labels"] == [LABEL]
            for t in MART_TABLES), mart_run1["tables"])
    as_ofs = {t: mart_run1["tables"][t]["max_as_of_ts"] for t in MART_TABLES}
    add("main_run1_as_of_ts_matches_publish_journal",
        len(set(as_ofs.values())) == 1 and pub1.get("as_of_ts") is not None, as_ofs)

    # risk_ro live probe
    probes = {}
    for t, expected in zip(MART_TABLES, (1, 18, 6)):
        rc, out, err = psql(f"SELECT count(*) FROM risk_mart.{t};", user="risk_ro")
        probes[f"select_{t}"] = {"rc": rc, "stdout": out.strip(), "stderr": err.strip()[-300:],
                                 "ok": rc == 0 and out.strip() == str(expected)}
    denied_targets = [
        ("select_public_gov_etl_runs", "SELECT count(*) FROM public.gov_etl_runs;"),
        ("select_staging_portfolio", "SELECT count(*) FROM risk_staging.ads_portfolio_risk_d_stg;"),
        ("select_staging_dws", "SELECT count(*) FROM risk_staging.dws_risk_segment_d_stg;"),
        ("select_public_recon_function", "SELECT * FROM public.gov_recon_report('2026-12-28');"),
        ("update_mart_table", "UPDATE risk_mart.ads_portfolio_risk_d SET apply_cnt = apply_cnt;"),
        ("select_gov_publish_journal", "SELECT count(*) FROM public.gov_publish_journal;"),
    ]
    for name, sql in denied_targets:
        rc, out, err = psql(sql, user="risk_ro")
        probes[name] = {"rc": rc, "denied": rc != 0, "stderr": err.strip()[-300:]}
    grants = psql_json("""
        SELECT json_agg(json_build_object('schema', table_schema, 'table', table_name, 'privilege', privilege_type)
                        ORDER BY table_schema, table_name, privilege_type)
        FROM information_schema.role_table_grants WHERE grantee='risk_ro'
    """)
    role_cfg = psql_json("""
        SELECT json_build_object('rolsuper', rolsuper, 'rolcreatedb', rolcreatedb, 'rolbypassrls', rolbypassrls,
                                 'rolconfig', rolconfig)
        FROM pg_roles WHERE rolname='risk_ro'
    """)
    cfg_map = {str(x).split("=")[0]: str(x).split("=")[1] for x in (role_cfg.get("rolconfig") or []) if "=" in str(x)}
    grants_ok = (len(grants) == 3 and all(g["schema"] == "risk_mart" and g["privilege"] == "SELECT" for g in grants)
                 and sorted(g["table"] for g in grants) == sorted(MART_TABLES))
    probes["grants"] = {"list": grants, "ok": grants_ok}
    probes["role_config"] = {"config": cfg_map, "rolsuper": role_cfg["rolsuper"],
                             "rolcreatedb": role_cfg["rolcreatedb"], "rolbypassrls": role_cfg["rolbypassrls"]}
    role_ok = (not role_cfg["rolsuper"] and not role_cfg["rolcreatedb"] and not role_cfg["rolbypassrls"]
               and cfg_map.get("default_transaction_read_only") in ("on", "true", "1")
               and cfg_map.get("statement_timeout") in ("5s", "5000ms")
               and cfg_map.get("lock_timeout") in ("2s", "2000ms"))
    probes["role_config"]["ok"] = role_ok
    add("main_run1_risk_ro_select_whitelist_counts",
        all(probes[f"select_{t}"]["ok"] for t in MART_TABLES),
        {t: probes[f"select_{t}"] for t in MART_TABLES})
    add("main_run1_risk_ro_denied_public_staging_and_writes",
        all(probes[n]["denied"] for n, _ in denied_targets), {n: probes[n] for n, _ in denied_targets})
    add("main_run1_risk_ro_grants_exactly_3_select", grants_ok and role_ok, {"grants": grants, "config": cfg_map})

    recon_report = psql_json(f"""
        SELECT COALESCE(json_agg(row_to_json(r) ORDER BY r.source_system, r.recon_rule_code), '[]'::json)
        FROM public.gov_recon_report('{STAT}'::date) r
    """)
    needed = {"stat_date", "source_system", "recon_rule_code", "source_cnt", "target_cnt", "cnt_diff",
              "source_amt", "target_amt", "amt_diff", "recon_status", "data_origin", "evidence_label", "as_of_ts"}
    add("main_run1_recon_report_queryable_6_rows",
        len(recon_report) == 6 and all(needed.issubset(r.keys()) for r in recon_report),
        {"rows": len(recon_report), "sample": recon_report[0] if recon_report else None})

    # ---------- MAIN RUN2 idempotency ----------
    run2_tag = "T5_MAIN_RUN2"
    rc2, out2, err2 = run(["docker", "exec", "fin-etl", "bash", "/scripts/run_pipeline.sh",
                           "--batch-id", BATCH, "--stat-date", STAT,
                           "--run-tag", run2_tag, "--out", f"/logs/t5_pipeline_{run2_tag}.json"], timeout=900)
    add("main_run2_exit_zero", rc2 == 0, {"rc": rc2, "out_tail": out2[-500:], "err_tail": err2[-500:]})
    pipe2 = json.loads((LOGS / f"t5_pipeline_{run2_tag}.json").read_text(encoding="utf-8"))
    gate2 = json.loads((LOGS / f"t5_gate_{run2_tag}.json").read_text(encoding="utf-8"))
    pub2 = json.loads((LOGS / f"t5_publish_{run2_tag}.json").read_text(encoding="utf-8"))
    gate2_run_id = gate2["run_id"]
    add("main_run2_gate_passed_24",
        gate2.get("exit_code") == 0 and gate2.get("quality_status") == "PASS"
        and gate2.get("counts", {}).get("passed") == 24, gate2.get("counts"))
    mart_run2 = mart_snapshot()
    add("main_run2_publish_idempotent_skip",
        pub2.get("publish_status") == "SKIPPED_IDEMPOTENT" and pub2.get("idempotent_skip") is True
        and (pub2["rows_portfolio"], pub2["rows_segment"], pub2["rows_recon"]) == (1, 18, 6), pub2)
    add("main_run2_risk_mart_hash_unchanged_including_as_of_ts",
        mart_run2["combined_sha256"] == mart_run1["combined_sha256"],
        {"run1": mart_run1["combined_sha256"], "run2": mart_run2["combined_sha256"], "tables": mart_run2["tables"]})
    qr2 = psql_json(f"SELECT json_build_object('rows', count(*), 'distinct_rules', count(DISTINCT rule_id)) "
                    f"FROM public.gov_quality_results WHERE run_id='{gate2_run_id}'")
    add("main_run2_quality_results_second_24_rows", qr2 == {"rows": 24, "distinct_rules": 24}, qr2)
    ledger2 = psql_json(f"""
        SELECT COALESCE(json_agg(row_to_json(t)), '[]'::json) FROM (
          SELECT run_id::text, job_name, status, exit_code, quality_status, rows_written, target_watermark, error_summary
          FROM public.gov_etl_runs
          WHERE run_id IN ('{pipe2["run_id"]}'::uuid, '{gate2_run_id}'::uuid, '{pub2["run_id"]}'::uuid)
        ) t
    """)
    led2_by_job = {r["job_name"]: r for r in ledger2}
    add("main_run2_two_attempts_tracked_in_ledger",
        led2_by_job.get("run_pipeline", {}).get("status") == "SUCCEEDED"
        and led2_by_job.get("quality_gate", {}).get("status") == "SUCCEEDED"
        and led2_by_job.get("publish_pg", {}).get("status") == "SUCCEEDED"
        and (led2_by_job.get("publish_pg", {}).get("error_summary") or "").find("SKIPPED_IDEMPOTENT") >= 0,
        led2_by_job)
    journal = psql_json(f"""
        SELECT COALESCE(json_agg(row_to_json(t) ORDER BY started_at), '[]'::json) FROM (
          SELECT publish_id::text, run_id::text, batch_id, status, rows_portfolio, rows_segment, rows_recon,
                 as_of_ts, content_sha256_before, content_sha256_after, started_at, finished_at
          FROM public.gov_publish_journal WHERE stat_date='{STAT}' AND batch_id='{BATCH}'
        ) t
    """)
    add("main_run2_publish_journal_succeeded_then_skipped",
        [j["status"] for j in journal][-2:] == ["SUCCEEDED", "SKIPPED_IDEMPOTENT"]
        and journal[-1]["as_of_ts"] == journal[-2]["as_of_ts"]
        and journal[-1]["content_sha256_after"] == journal[-2]["content_sha256_after"], journal[-2:])
    warehouse_after_main = snapshot_tree(WAREHOUSE, ["landing", "ods", "dwd", "dws", "ads"])
    add("main_runs_warehouse_parquet_manifest_untouched",
        warehouse_after_main["tree_sha256"] == warehouse_pre["tree_sha256"],
        {"pre": warehouse_pre, "after": warehouse_after_main})
    staging_after_main = staging_snapshot()
    add("main_runs_staging_untouched",
        staging_after_main["combined_sha256"] == pre_staging["combined_sha256"], staging_after_main)

    # ---------- DRILLS ----------
    rc_d, out_d, err_d = run(["docker", "exec", "fin-etl", "python", "/scripts/t5_drill_runner.py",
                              "--batch-id", BATCH, "--stat-date", STAT, "--out", "/logs/t5_drills.json"],
                             timeout=1800)
    drills = json.loads((LOGS / "t5_drills.json").read_text(encoding="utf-8"))
    add("drills_runner_exit_zero_all_ok", rc_d == 0 and drills.get("all_ok") is True,
        {"rc": rc_d, "all_ok": drills.get("all_ok"), "out_tail": out_d[-500:], "err_tail": err_d[-400:]})
    drill_list = drills.get("drills", [])
    add("drills_count_14_cover_all_dimensions",
        len(drill_list) == 14 and {d["expected_rule_id"] for d in drill_list if d["expected_rule_id"]} >= {
            "GOV-COM-001", "GOV-UNQ-001", "GOV-CON-001", "GOV-CON-003", "GOV-ACC-003", "GOV-ACC-004",
            "GOV-SEC-001", "GOV-SEC-002", "GOV-SEC-003", "GOV-TIM-001", "GOV-TIM-002", "GOV-TIM-003",
            "GOV-TIM-004"},
        [{"name": d["name"], "expected": d["expected_rule_id"], "actual_exit": d["actual_exit_code"],
          "failed": d["failed_rule_ids"], "ok": d["ok"]} for d in drill_list])
    for d in drill_list:
        if d["expected_exit_code"] == 2:
            add(f"drill_{d['name']}_exit2_blocked_expected_rule",
                d["actual_exit_code"] == 2 and d["ok"] and d["matched_expected_rule"]
                and d["quality_status"] == "BLOCKED" and d["expected_rule_id"] in d["failed_rule_ids"]
                and d["quality_results_rows"] == 24 and d["publish_journal_rows_for_drill"] == 0,
                {"exit": d["actual_exit_code"], "failed": d["failed_rule_ids"], "ok": d["ok"],
                 "quality_rows": d["quality_results_rows"]})
        elif d["expected_rule_id"] == "GOV-TIM-001":
            add("drill_P1_SLA_WARN_exit0_warn_degraded",
                d["actual_exit_code"] == 0 and d["ok"] and d["quality_status"] == "WARN"
                and d["failed_p1_rule_ids"] == ["GOV-TIM-001"] and d["failed_p0_rule_ids"] == []
                and d["pipeline_status"] == "DEGRADED", d)
        else:
            add("drill_INFRA_DB_PORT_exit1_failed_no_publish",
                d["actual_exit_code"] == 1 and d["ok"] and d["pipeline_status"] == "FAILED"
                and d["mart_unchanged"] and d["quality_results_rows"] == 0, d)
    add("drills_every_mart_unchanged",
        all(d["mart_unchanged"] for d in drill_list)
        and all(d["mart_before"]["combined_sha256"] == d["mart_after"]["combined_sha256"] for d in drill_list)
        and len({d["mart_before"]["combined_sha256"] for d in drill_list}) == 1,
        [{"name": d["name"], "before": d["mart_before"]["combined_sha256"],
          "after": d["mart_after"]["combined_sha256"]} for d in drill_list if not d["mart_unchanged"]])
    drill_ledger = psql_json("""
        SELECT json_build_object(
          'drill_run_rows', count(*) FILTER (WHERE job_name='run_pipeline_drill'),
          'drill_quality_gate_rows', count(*) FILTER (WHERE job_name='quality_gate_drill'),
          'drill_quality_blocked', count(*) FILTER (WHERE job_name='quality_gate_drill' AND status='QUALITY_BLOCKED' AND exit_code=2),
          'drill_quality_warn', count(*) FILTER (WHERE job_name='quality_gate_drill' AND status='DEGRADED' AND quality_status='WARN' AND exit_code=0),
          'drill_pipeline_blocked', count(*) FILTER (WHERE job_name='run_pipeline_drill' AND status='QUALITY_BLOCKED' AND exit_code=2),
          'drill_pipeline_failed', count(*) FILTER (WHERE job_name='run_pipeline_drill' AND status='FAILED' AND exit_code=1),
          'drill_publish_pg_rows', count(*) FILTER (WHERE job_name='publish_pg' AND batch_id LIKE 'DRILL-%'),
          'drill_quality_result_rows', (SELECT count(*) FROM public.gov_quality_results WHERE batch_id LIKE 'DRILL-%')
        ) FROM public.gov_etl_runs WHERE batch_id LIKE 'DRILL-%'
    """)
    add("drills_ledger_distinct_drill_rows",
        drill_ledger["drill_run_rows"] == 14 and drill_ledger["drill_quality_gate_rows"] == 13
        and drill_ledger["drill_quality_blocked"] == 12 and drill_ledger["drill_quality_warn"] == 1
        and drill_ledger["drill_pipeline_blocked"] == 12 and drill_ledger["drill_pipeline_failed"] == 1
        and drill_ledger["drill_publish_pg_rows"] == 0 and drill_ledger["drill_quality_result_rows"] == 312,
        drill_ledger)
    add("drills_distinct_ledger_batch_ids_no_main_mix",
        all(d["drill_ledger_batch_id"].startswith("DRILL-") and d["drill_ledger_batch_id"] != BATCH for d in drill_list)
        and len({d["drill_ledger_batch_id"] for d in drill_list}) == 14, None)

    mart_final = mart_snapshot()
    add("final_risk_mart_unchanged_by_drills_and_equals_run1",
        mart_final["combined_sha256"] == mart_run1["combined_sha256"]
        and mart_final["combined_sha256"] == mart_run2["combined_sha256"],
        {"run1": mart_run1["combined_sha256"], "final": mart_final["combined_sha256"]})
    warehouse_final = snapshot_tree(WAREHOUSE, ["landing", "ods", "dwd", "dws", "ads"])
    add("final_warehouse_parquet_manifest_unchanged",
        warehouse_final["tree_sha256"] == warehouse_pre["tree_sha256"],
        {"pre": warehouse_pre, "final": warehouse_final})
    staging_final = staging_snapshot()
    add("final_main_staging_unchanged",
        staging_final["combined_sha256"] == pre_staging["combined_sha256"], staging_final)

    # ---------- resource / containers ----------
    monitor.stop_event.set()
    monitor.join(timeout=10)
    containers_end = containers_status()
    fin_etl_limit = containers_end.get("fin-etl", {}).get("memory_limit_bytes", 3758096384)
    threshold_bytes = int(fin_etl_limit * 0.85)
    peak = monitor.peak_working_set
    add("memory_fin_etl_effective_peak_below_85pct",
        peak < threshold_bytes,
        {"peak_working_set_bytes": peak, "peak_gib": round(peak / GIB, 3),
         "limit_bytes": fin_etl_limit, "threshold_bytes": threshold_bytes,
         "peak_pct": round(peak * 100.0 / fin_etl_limit, 2)})
    add("containers_running_no_oom_after_all",
        len(containers_end) == 7 and all(c["status"] == "running" and not c["oom_killed"] for c in containers_end.values()),
        containers_end)

    # docs verifier
    rc_v, out_v, err_v = run([sys.executable, str(ROOT / "scripts/verify_governance_docs.py")])
    docs_verify = json.loads(out_v.strip()) if out_v.strip().startswith("{") else {"raw": out_v[-500:]}
    add("verify_governance_docs_ok", rc_v == 0 and docs_verify.get("ok") is True, docs_verify)

    memory_evidence = {
        "fin_etl_mem_limit_bytes": fin_etl_limit,
        "fin_etl_mem_limit_gib": round(fin_etl_limit / GIB, 3),
        "threshold_85pct_bytes": threshold_bytes,
        "threshold_85pct_gib": round(threshold_bytes / GIB, 3),
        "monitor_samples": len(monitor.samples),
        "peak_current_incl_file_cache_bytes": monitor.peak_current,
        "peak_anon_bytes": monitor.peak_anon,
        "effective_peak_working_set_bytes": peak,
        "effective_peak_working_set_gib": round(peak / GIB, 3),
        "effective_peak_working_set_percent_of_limit": round(peak * 100.0 / fin_etl_limit, 2),
        "effective_peak_below_85pct": peak < threshold_bytes,
        "monitor_errors": monitor.errors[:10],
        "containers_at_end": containers_end,
        "sample_timeline": monitor.samples[:: max(1, len(monitor.samples) // 120)] if monitor.samples else [],
    }

    evidence = {
        "evidence_version": "t5-governance-acceptance-v1",
        "generated_at": now(),
        "repo_root": str(ROOT),
        "batch_id": BATCH,
        "stat_date": STAT,
        "data_origin": ORIGIN,
        "evidence_label": LABEL,
        "passed": False,
        "errors": errors,
        "checks": checks,
        "git_head_before": git_head.strip(),
        "git_status_before": git_status.splitlines()[:80],
        "containers_at_start": containers_start,
        "risk_mart_pre": pre_mart,
        "staging_pre": pre_staging,
        "warehouse_pre": warehouse_pre,
        "warehouse_after_main": warehouse_after_main,
        "warehouse_final": warehouse_final,
        "main_run1": {
            "run_tag": run1_tag, "pipeline": pipe1, "publish": pub1,
            "gate": {k: gate1.get(k) for k in ("result_version", "run_id", "gate_status", "quality_status",
                                                "ledger_status", "exit_code", "failed_rule_ids",
                                                "failed_p0_rule_ids", "failed_p1_rule_ids", "counts",
                                                "duration_sec", "data_origin", "evidence_label")},
            "rules": rules1,
            "quality_results_db": qr1, "ledger_rows": ledger1, "risk_mart": mart_run1,
        },
        "main_run2_idempotent": {
            "run_tag": run2_tag, "pipeline": pipe2, "publish": pub2,
            "gate": {k: gate2.get(k) for k in ("run_id", "quality_status", "exit_code", "failed_rule_ids", "counts")},
            "quality_results_db": qr2, "ledger_rows": ledger2, "risk_mart": mart_run2,
            "journal_entries": journal,
        },
        "risk_ro_probes": probes,
        "recon_report": {"rows": len(recon_report), "sample": recon_report},
        "drills": {
            "count": len(drill_list), "all_ok": drills.get("all_ok"),
            "summary": [{"name": d["name"], "desc": d["desc"], "expected_rule_id": d["expected_rule_id"],
                         "expected_exit_code": d["expected_exit_code"], "actual_exit_code": d["actual_exit_code"],
                         "failed_rule_ids": d["failed_rule_ids"], "quality_status": d["quality_status"],
                         "pipeline_status": d["pipeline_status"], "ok": d["ok"],
                         "matched_expected_rule": d["matched_expected_rule"],
                         "drill_ledger_batch_id": d["drill_ledger_batch_id"],
                         "quality_results_rows": d["quality_results_rows"],
                         "publish_journal_rows_for_drill": d["publish_journal_rows_for_drill"],
                         "mart_unchanged": d["mart_unchanged"],
                         "expected_rule_observed": d["expected_rule_observed"],
                         "ledger_rows": d["ledger_rows"],
                         "mart_before_sha256": d["mart_before"]["combined_sha256"],
                         "mart_after_sha256": d["mart_after"]["combined_sha256"],
                         "duration_sec": d["duration_sec"]} for d in drill_list],
            "full": drills,
        },
        "drill_ledger_summary": drill_ledger,
        "risk_mart_final": mart_final,
        "staging_final": staging_final,
        "memory": memory_evidence,
        "pytest": {"status": "pending_post_update"},
        "finished_at": None,
        "elapsed_sec": None,
    }
    # Preliminary write so evidence-contract tests can read it during the pytest run below.
    evidence["passed"] = not errors
    evidence_path.write_text(json.dumps(evidence, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")

    # Run full pytest suite and record result, then rewrite final evidence.
    pt_rc, pt_out, pt_err = run([sys.executable, "-m", "pytest", "-q"], timeout=600)
    tail = (pt_out + "\n" + pt_err).strip().splitlines()[-8:]
    m_pass = re.search(r"(\d+) passed", pt_out)
    m_fail = re.search(r"(\d+) failed", pt_out)
    evidence["pytest"] = {
        "status": "completed", "rc": pt_rc,
        "passed_count": int(m_pass.group(1)) if m_pass else None,
        "failed_count": int(m_fail.group(1)) if m_fail else 0,
        "tail": tail,
    }
    if pt_rc != 0:
        evidence["errors"].append(f"pytest failed rc={pt_rc}: {tail[-2:]}")
        evidence["passed"] = False
    evidence["finished_at"] = now()
    evidence["elapsed_sec"] = round(time.time() - started, 2)
    evidence_path.write_text(json.dumps(evidence, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    print(json.dumps({"passed": evidence["passed"], "errors": evidence["errors"],
                      "checks": len(checks), "checks_failed": sum(1 for c in checks if not c["ok"]),
                      "pytest": evidence["pytest"], "elapsed_sec": evidence["elapsed_sec"]},
                     ensure_ascii=False), flush=True)
    return 0 if evidence["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())