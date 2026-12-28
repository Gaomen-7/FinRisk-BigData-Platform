#!/usr/bin/env python3
"""FinRisk-BigData-Platform | T1 live acceptance runner.

Runs infrastructure contract checks + functional smokes inside the 7 containers and writes
logs/t1_infra_acceptance.json. Must be executed on the Docker host (PowerShell/bash/python)
after `docker compose -f docker/docker-compose.yml up -d --build` converges.

Covered smokes:
  fin-etl  : Java 17, PySpark 3.5.3 range(5).count()==5 + no /metastore_db|/derby.log, SeaTunnel Zeta version + FakeSource->Console job
  fin-hbase: Master UI 16010 + REST 8085 version/cluster + create/put/get/delete loop + Thrift 9090 TCP
  fin-pg   : 3 whitelist tables, gov_etl_runs, risk_ro attributes, SELECT allowed, public/write blocked
  fin-mssql: sqlcmd SELECT @@VERSION + host TCP 1434
  fin-mongo: authenticated ping + host TCP 27018
  fin-api  : /health + /healthz 200
  fin-web  : /health + /healthz + /api/health reverse proxy 200
  host TCP : all 8 published loopback ports reachable
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import check_infra  # noqa: E402

LOG_PATH = ROOT / "logs" / "t1_infra_acceptance.json"
HOST_PORTS = [5433, 1434, 27018, 16010, 9090, 8085, 8001, 8081]


def run_cmd(cmd: list[str], timeout: int = 180) -> dict[str, Any]:
    try:
        proc = subprocess.run(
            cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout
        )
        return {"cmd": cmd, "exit_code": proc.returncode, "stdout": proc.stdout, "stderr": proc.stderr}
    except subprocess.TimeoutExpired as exc:
        return {"cmd": cmd, "exit_code": 124, "stdout": exc.stdout or "", "stderr": f"TIMEOUT after {timeout}s"}
    except Exception as exc:  # noqa: BLE001
        return {"cmd": cmd, "exit_code": 125, "stdout": "", "stderr": str(exc)}


def docker_exec(container: str, shell_cmd: str, timeout: int = 180) -> dict[str, Any]:
    res = run_cmd(["docker", "exec", container, "bash", "-lc", shell_cmd], timeout=timeout)
    res["stdout"] = (res["stdout"] or "").strip()
    res["stderr"] = (res["stderr"] or "").strip()
    return res


def http_get(url: str, timeout: int = 8) -> dict[str, Any]:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            body = resp.read().decode("utf-8", "replace")
            return {"ok": resp.status == 200, "status": resp.status, "body": body[:300]}
    except urllib.error.HTTPError as exc:
        return {"ok": False, "status": exc.code, "body": exc.read().decode("utf-8", "replace")[:300]}
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "status": None, "error": str(exc)}


def tcp_probe(port: int, timeout: float = 3.0) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=timeout):
            return True
    except Exception:  # noqa: BLE001
        return False


def smoke_fin_etl() -> dict[str, Any]:
    out: dict[str, Any] = {}
    errors: list[str] = []

    java = docker_exec("fin-etl", "java -version", timeout=30)
    java_text = (java["stdout"] + "\n" + java["stderr"]).strip()
    java_ok = java["exit_code"] == 0 and 'version "17.' in java_text
    out["java_version"] = {"ok": java_ok, "exit_code": java["exit_code"], "version_line": java_text.splitlines()[0] if java_text else ""}
    if not java_ok:
        errors.append("java 17 version check failed")

    spark_script = (
        "rm -rf /tmp/t1_pyspark_smoke && mkdir -p /tmp/t1_pyspark_smoke && cd /tmp/t1_pyspark_smoke && "
        "python - <<'PY'\n"
        "from pyspark.sql import SparkSession\n"
        "import pyspark\n"
        "s = (SparkSession.builder.master('local[2]').appName('t1-pyspark-smoke')\n"
        "     .config('spark.ui.enabled', 'false')\n"
        "     .config('spark.driver.memory', '1g')\n"
        "     .config('spark.sql.shuffle.partitions', '8')\n"
        "     .config('spark.sql.warehouse.dir', '/tmp/t1_pyspark_smoke/spark-warehouse')\n"
        "     .getOrCreate())\n"
        "cnt = s.range(5).count()\n"
        "print('PYSPARK_VERSION=' + pyspark.__version__)\n"
        "print('SPARK_RANGE_COUNT=' + str(cnt))\n"
        "s.stop()\n"
        "assert cnt == 5\n"
        "PY"
    )
    spark = docker_exec("fin-etl", spark_script, timeout=180)
    spark_text = spark["stdout"] + "\n" + spark["stderr"]
    cnt_ok = "SPARK_RANGE_COUNT=5" in spark_text and spark["exit_code"] == 0
    ver_line = next((ln for ln in spark_text.splitlines() if ln.startswith("PYSPARK_VERSION=")), "")
    out["pyspark"] = {
        "ok": cnt_ok and ver_line.strip() == "PYSPARK_VERSION=3.5.3",
        "exit_code": spark["exit_code"],
        "range_count_5": cnt_ok,
        "version_line": ver_line.strip(),
        "stdout_tail": spark["stdout"][-500:],
        "stderr_tail": spark["stderr"][-800:],
    }
    if not out["pyspark"]["ok"]:
        errors.append("pyspark smoke failed")

    leftovers = docker_exec(
        "fin-etl",
        "for p in /metastore_db /derby.log; do if [ -e \"$p\" ]; then echo FOUND:$p; fi; done; echo CHECKED",
        timeout=30,
    )
    leftover_ok = leftovers["exit_code"] == 0 and "FOUND:" not in leftovers["stdout"]
    out["no_root_metastore_or_derby"] = {"ok": leftover_ok, "stdout": leftovers["stdout"]}
    if not leftover_ok:
        errors.append("root /metastore_db or /derby.log leftover detected")

    # SeaTunnel 3.1.0 CLI has no --version flag; print the official starter manifest Implementation-Version.
    st_cmd = (
        "cd /tmp && python -c \"import zipfile; "
        "m=zipfile.ZipFile('/opt/seatunnel/starter/seatunnel-starter.jar').read('META-INF/MANIFEST.MF').decode(); "
        "print([l for l in m.splitlines() if l.startswith('Implementation-Version:')][0])\""
    )
    st_version = docker_exec("fin-etl", st_cmd, timeout=30)
    st_text = (st_version["stdout"] + "\n" + st_version["stderr"]).strip()
    if not st_text:
        alt = docker_exec("fin-etl", "cd /tmp && /opt/seatunnel/bin/seatunnel.sh --help 2>&1 | head -5", timeout=60)
        st_text = (alt["stdout"] + "\n" + alt["stderr"]).strip()
        if "3.1.0" in st_text:
            st_version = alt
    st_ver_ok = st_version["exit_code"] == 0 and "Implementation-Version: 3.1.0" in st_text
    out["seatunnel_version"] = {
        "ok": st_ver_ok,
        "exit_code": st_version["exit_code"],
        "source": "starter/seatunnel-starter.jar META-INF/MANIFEST.MF",
        "output_tail": st_text[-800:],
    }
    if not st_ver_ok:
        errors.append("SeaTunnel starter manifest version missing 3.1.0")

    # SeaTunnel Zeta FakeSource -> Console smoke job
    st_job = docker_exec(
        "fin-etl",
        "rm -rf /tmp/t1_zeta_smoke && mkdir -p /tmp/t1_zeta_smoke && cd /tmp/t1_zeta_smoke && "
        "/opt/seatunnel/bin/seatunnel.sh --config /seatunnel-jobs/smoke/t1_fake_console.conf -e local 2>&1",
        timeout=300,
    )
    job_text = (st_job["stdout"] + "\n" + st_job["stderr"])
    # Console sink rows look like "row=0, id=0, name=..." / "FakeSource" / job status FINISHED
    finished = ("FINISHED" in job_text.upper()) or ("Job completed" in job_text) or ("job succeeded" in job_text.lower())
    has_rows = ("fake" in job_text.lower() or "name=" in job_text.lower() or "id=" in job_text) and "Exception" not in job_text
    st_job_ok = st_job["exit_code"] == 0 and finished and has_rows
    out["seatunnel_fake_console"] = {
        "ok": st_job_ok,
        "exit_code": st_job["exit_code"],
        "finished_marker": finished,
        "has_fake_rows": has_rows,
        "output_tail": job_text[-1800:],
    }
    if not st_job_ok:
        errors.append("SeaTunnel FakeSource->Console Zeta job failed")

    out["passed"] = not errors
    out["errors"] = errors
    return out


def smoke_fin_hbase() -> dict[str, Any]:
    script = (ROOT / "scripts" / "t1_hbase_rest_smoke.py").read_bytes()
    proc = subprocess.run(
        ["docker", "exec", "-i", "fin-hbase", "python", "-"],
        input=script,
        capture_output=True,
        timeout=120,
    )
    stdout = proc.stdout.decode("utf-8", "replace").strip()
    stderr = proc.stderr.decode("utf-8", "replace").strip()
    parsed: dict[str, Any]
    try:
        parsed = json.loads(stdout.splitlines()[-1]) if stdout else {}
    except Exception:  # noqa: BLE001
        parsed = {"passed": False, "errors": [f"unparseable smoke output: {stdout[-300:]}"]}
    parsed["exit_code"] = proc.returncode
    parsed["stderr_tail"] = stderr[-500:]
    # Host-loopback probes complement inside-container probes
    parsed["host_master_ui"] = http_get("http://127.0.0.1:16010/master-status")
    parsed["host_rest_version"] = http_get("http://127.0.0.1:8085/version/cluster")
    parsed["passed"] = bool(parsed.get("passed")) and proc.returncode == 0
    return parsed


def smoke_fin_pg() -> dict[str, Any]:
    out: dict[str, Any] = {}
    errors: list[str] = []

    tables = docker_exec(
        "fin-pg",
        "psql -U \"$POSTGRES_USER\" -d \"$POSTGRES_DB\" -Atc "
        "\"SELECT table_schema||'.'||table_name FROM information_schema.tables "
        "WHERE table_schema IN ('risk_mart','public') ORDER BY 1\"",
        timeout=30,
    )
    table_list = [t.strip() for t in tables["stdout"].splitlines() if t.strip()]
    risk_tables = sorted(t.split(".", 1)[1] for t in table_list if t.startswith("risk_mart."))
    expected_risk = ["ads_portfolio_risk_d", "ads_recon_check_d", "dws_risk_segment_d"]
    risk_count = sum(1 for t in table_list if t.startswith("risk_mart."))
    gov_present = "public.gov_etl_runs" in table_list and "public.gov_quality_results" in table_list
    out["tables"] = {
        "ok": risk_tables == expected_risk and risk_count == 3 and gov_present,
        "all_tables": table_list,
        "risk_mart_tables": risk_tables,
        "risk_mart_count": risk_count,
        "gov_tables_present": gov_present,
    }
    if not out["tables"]["ok"]:
        errors.append(f"PG tables mismatch: {risk_tables}")

    role = docker_exec(
        "fin-pg",
        "psql -U \"$POSTGRES_USER\" -d \"$POSTGRES_DB\" -Atc "
        "\"SELECT rolcanlogin||'|'||rolsuper||'|'||rolcreatedb||'|'||rolcreaterole||'|'||rolbypassrls "
        "FROM pg_roles WHERE rolname='risk_ro'\"",
        timeout=30,
    )
    role_attrs = role["stdout"].strip()
    role_cfg = docker_exec(
        "fin-pg",
        "psql -U \"$POSTGRES_USER\" -d \"$POSTGRES_DB\" -Atc "
        "\"SELECT coalesce(string_agg(unnest, ', ' ORDER BY unnest), '') FROM pg_roles, unnest(rolconfig) "
        "WHERE rolname='risk_ro'\"",
        timeout=30,
    )
    cfg_text = role_cfg["stdout"].strip()
    role_ok = (
        role_attrs in ("true|false|false|false|false", "t|f|f|f|f")
        and "default_transaction_read_only=on" in cfg_text
        and "statement_timeout=5s" in cfg_text
        and "lock_timeout=2s" in cfg_text
        and "search_path=risk_mart, pg_catalog" in cfg_text
    )
    out["risk_ro_role"] = {"ok": role_ok, "attributes": role_attrs, "settings": cfg_text}
    if not role_ok:
        errors.append(f"risk_ro role attributes/settings unexpected: {role_attrs} / {cfg_text}")

    # risk_ro must have SELECT ONLY on the 3 whitelist tables (explicit privilege matrix via has_table_privilege)
    privs = ["SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER"]
    priv_expr = " || '|' || ".join(
        f"has_table_privilege('risk_ro', 'risk_mart.'||t.table_name, '{p}')::text" for p in privs
    )
    table_priv = docker_exec(
        "fin-pg",
        "psql -U \"$POSTGRES_USER\" -d \"$POSTGRES_DB\" -Atc "
        "\"SELECT t.table_name || '|' || " + priv_expr +
        " FROM unnest(ARRAY['ads_portfolio_risk_d','dws_risk_segment_d','ads_recon_check_d']) AS t(table_name) "
        "ORDER BY t.table_name\"",
        timeout=30,
    )
    priv_matrix: dict[str, dict[str, bool]] = {}
    for line in table_priv["stdout"].splitlines():
        parts = [p.strip() for p in line.strip().split("|")]
        if len(parts) == len(privs) + 1 and parts[0]:
            priv_matrix[parts[0]] = {p: (v.lower() == "true") for p, v in zip(privs, parts[1:])}
    expected_tables = {"ads_portfolio_risk_d", "dws_risk_segment_d", "ads_recon_check_d"}
    for t in priv_matrix:
        for p in privs[1:]:
            priv_matrix[t][p] = bool(priv_matrix[t].get(p))
    priv_ok = (
        table_priv["exit_code"] == 0
        and set(priv_matrix) == expected_tables
        and all(m["SELECT"] and not any(m[p] for p in privs[1:]) for m in priv_matrix.values())
    )
    # Cross-check: information_schema must list exactly 3 SELECT grants for risk_ro (no extra table grants)
    grants = docker_exec(
        "fin-pg",
        "psql -U \"$POSTGRES_USER\" -d \"$POSTGRES_DB\" -Atc "
        "\"SELECT table_schema||'.'||table_name||'|'||privilege_type FROM information_schema.role_table_grants "
        "WHERE grantee='risk_ro' ORDER BY 1\"",
        timeout=30,
    )
    grant_list = [g.strip() for g in grants["stdout"].splitlines() if g.strip()]
    expected_grants = sorted(f"risk_mart.{t}|SELECT" for t in expected_tables)
    grants_ok = grants["exit_code"] == 0 and grant_list == expected_grants
    out["risk_ro_table_privileges"] = {
        "ok": priv_ok and grants_ok,
        "source": "has_table_privilege('risk_ro', 'risk_mart.<table>', privilege) + information_schema.role_table_grants",
        "matrix_columns": privs,
        "matrix": priv_matrix,
        "role_table_grants": grant_list,
        "expected_role_table_grants": expected_grants,
        "raw_exit_code": table_priv["exit_code"],
    }
    if not priv_ok:
        errors.append(f"risk_ro whitelist table privilege matrix invalid: {priv_matrix}")
    if not grants_ok:
        errors.append(f"risk_ro role_table_grants unexpected: {grant_list}")

    # risk_ro can SELECT all 3 whitelist tables
    select_results = {}
    for table in ["ads_portfolio_risk_d", "dws_risk_segment_d", "ads_recon_check_d"]:
        r = docker_exec(
            "fin-pg",
            f"PGPASSWORD=\"$FIN_RISK_RO_PASSWORD\" psql -h 127.0.0.1 -U risk_ro -d fin_gov -v ON_ERROR_STOP=1 "
            f"-Atc \"SELECT count(*) FROM risk_mart.{table}\"",
            timeout=30,
        )
        select_results[table] = {"exit_code": r["exit_code"], "stdout": r["stdout"], "stderr": r["stderr"][:300]}
    select_ok = all(v["exit_code"] == 0 for v in select_results.values())
    out["risk_ro_select_whitelist"] = {"ok": select_ok, "results": select_results}
    if not select_ok:
        errors.append("risk_ro SELECT on whitelist table failed")

    # risk_ro must be blocked on public.gov_etl_runs
    blocked_public = docker_exec(
        "fin-pg",
        "PGPASSWORD=\"$FIN_RISK_RO_PASSWORD\" psql -h 127.0.0.1 -U risk_ro -d fin_gov -v ON_ERROR_STOP=1 "
        "-Atc \"SELECT count(*) FROM public.gov_etl_runs\"",
        timeout=30,
    )
    blocked_public_ok = blocked_public["exit_code"] != 0 and (
        "permission denied" in (blocked_public["stderr"] + blocked_public["stdout"]).lower()
    )
    out["risk_ro_blocked_public"] = {
        "ok": blocked_public_ok,
        "exit_code": blocked_public["exit_code"],
        "error": (blocked_public["stderr"] + blocked_public["stdout"]).strip()[:300],
    }
    if not blocked_public_ok:
        errors.append("risk_ro was NOT blocked from public.gov_etl_runs")

    # risk_ro must be blocked on writes (read-only transaction / no INSERT privilege)
    blocked_write = docker_exec(
        "fin-pg",
        "PGPASSWORD=\"$FIN_RISK_RO_PASSWORD\" psql -h 127.0.0.1 -U risk_ro -d fin_gov -v ON_ERROR_STOP=1 "
        "-Atc \"INSERT INTO risk_mart.ads_portfolio_risk_d SELECT * FROM risk_mart.ads_portfolio_risk_d\"",
        timeout=30,
    )
    blocked_write_ok = blocked_write["exit_code"] != 0 and any(
        s in (blocked_write["stderr"] + blocked_write["stdout"]).lower()
        for s in ["read-only", "permission denied"]
    )
    out["risk_ro_blocked_write"] = {
        "ok": blocked_write_ok,
        "exit_code": blocked_write["exit_code"],
        "error": (blocked_write["stderr"] + blocked_write["stdout"]).strip()[:300],
    }
    if not blocked_write_ok:
        errors.append("risk_ro was NOT blocked from INSERT")

    out["passed"] = not errors
    out["errors"] = errors
    return out


def smoke_fin_mssql() -> dict[str, Any]:
    res = docker_exec(
        "fin-mssql",
        "/opt/mssql-tools18/bin/sqlcmd -S 127.0.0.1 -U sa -P \"$MSSQL_SA_PASSWORD\" -C -b "
        "-Q \"SET NOCOUNT ON; SELECT @@VERSION\" -h -1",
        timeout=60,
    )
    text = (res["stdout"] + "\n" + res["stderr"]).strip()
    ok = res["exit_code"] == 0 and ("Microsoft SQL Server 2022" in text or "SQL Server 2022" in text)
    return {
        "passed": ok,
        "exit_code": res["exit_code"],
        "version_line": text.splitlines()[0] if text else "",
        "host_tcp_1434": tcp_probe(1434),
        "stderr_tail": res["stderr"][-300:],
    }


def smoke_fin_mongo() -> dict[str, Any]:
    res = docker_exec(
        "fin-mongo",
        "mongosh --quiet -u \"$MONGO_INITDB_ROOT_USERNAME\" -p \"$MONGO_INITDB_ROOT_PASSWORD\" "
        "--authenticationDatabase admin --eval \"JSON.stringify(db.adminCommand({ping:1}))\"",
        timeout=60,
    )
    text = (res["stdout"] + "\n" + res["stderr"]).strip()
    ok = res["exit_code"] == 0 and '"ok":1' in text.replace(" ", "")
    return {
        "passed": ok,
        "exit_code": res["exit_code"],
        "ping_output": text[-300:],
        "host_tcp_27018": tcp_probe(27018),
    }


def smoke_api_web() -> dict[str, Any]:
    api_health = http_get("http://127.0.0.1:8001/health")
    api_healthz = http_get("http://127.0.0.1:8001/healthz")
    web_health = http_get("http://127.0.0.1:8081/health")
    web_healthz = http_get("http://127.0.0.1:8081/healthz")
    web_api_proxy = http_get("http://127.0.0.1:8081/api/health")
    ok = all(x["ok"] for x in [api_health, api_healthz, web_health, web_healthz, web_api_proxy])
    return {
        "passed": ok,
        "fin_api_health": api_health,
        "fin_api_healthz": api_healthz,
        "fin_web_health": web_health,
        "fin_web_healthz": web_healthz,
        "fin_web_api_health_proxy": web_api_proxy,
    }


def _uptime_seconds(started_at: str | None) -> float | None:
    if not started_at:
        return None
    try:
        # Docker returns e.g. 2026-12-28T10:00:00.123456789Z; trim ns for fromisoformat on py<3.11
        cleaned = started_at.replace("Z", "+00:00")
        if "." in cleaned:
            head, tail = cleaned.split(".", 1)
            frac_end = len(tail) - len(tail.lstrip("0123456789"))
            cleaned = head + "." + tail[:frac_end][:6] + tail[frac_end:]
        started = dt.datetime.fromisoformat(cleaned)
        return round((dt.datetime.now(dt.timezone.utc) - started).total_seconds(), 1)
    except Exception:  # noqa: BLE001
        return None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="FinRisk T1 live acceptance")
    parser.add_argument("--output", default=str(LOG_PATH))
    parser.add_argument("--min-uptime-seconds", type=float, default=0.0)
    args = parser.parse_args(argv)

    evidence = check_infra.collect(compose_only=False)
    live = evidence.get("live", {})

    # enrich uptime
    min_uptime = None
    if live.get("containers"):
        uptimes = [(_uptime_seconds(c.get("started_at")) or 0.0) for c in live["containers"]]
        min_uptime = min(uptimes) if uptimes else None
    live["min_uptime_seconds"] = min_uptime
    live["uptime_gate_seconds"] = args.min_uptime_seconds
    uptime_ok = (not args.min_uptime_seconds) or (min_uptime is not None and min_uptime >= args.min_uptime_seconds)
    if not uptime_ok:
        live["errors"].append(f"min container uptime {min_uptime}s < required {args.min_uptime_seconds}s")
        live["passed"] = False

    smokes: dict[str, Any] = {}
    # Background sampler: capture observed per-container memory peak while smokes run
    # (PySpark / SeaTunnel local Zeta / HBase REST operations are the transient peaks).
    peak_mem: dict[str, dict[str, Any]] = {}
    stop_sampler = threading.Event()

    def _sample_peak() -> None:
        names = list(check_infra.EXPECTED_SERVICES)
        while not stop_sampler.is_set():
            code, out, _err = check_infra._run(
                ["docker", "stats", "--no-stream", "--format", "{{json .}}", *names], timeout=60
            )
            if code == 0:
                for line in out.splitlines():
                    try:
                        raw_stat = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    mem = check_infra._parse_mem_usage(raw_stat.get("MemUsage", ""))
                    name = raw_stat.get("Name")
                    used = mem.get("used_mib")
                    if name and used is not None:
                        prev = peak_mem.get(name)
                        if prev is None or used > prev["peak_used_mib"]:
                            peak_mem[name] = {
                                "peak_used_mib": used,
                                "sample_raw": mem["raw"],
                                "cpu_perc": raw_stat.get("CPUPerc"),
                                "pids": raw_stat.get("PIDs"),
                            }
            stop_sampler.wait(4)

    sampler_thread = threading.Thread(target=_sample_peak, daemon=True)
    sampler_thread.start()
    try:
        smokes["fin_etl"] = smoke_fin_etl()
        smokes["fin_hbase"] = smoke_fin_hbase()
        smokes["fin_pg"] = smoke_fin_pg()
        smokes["fin_mssql"] = smoke_fin_mssql()
        smokes["fin_mongo"] = smoke_fin_mongo()
    finally:
        stop_sampler.set()
        sampler_thread.join(timeout=15)
    evidence["stats_peak_during_smokes"] = {
        "samples": peak_mem,
        "total_peak_used_mib": round(sum(v["peak_used_mib"] for v in peak_mem.values()), 2),
        "note": "observed peak sampled every ~4s via docker stats --no-stream while all T1 smokes ran",
    }
    api_web = smoke_api_web()
    smokes["fin_api"] = {
        "passed": api_web["fin_api_health"]["ok"] and api_web["fin_api_healthz"]["ok"],
        "health": api_web["fin_api_health"],
        "healthz": api_web["fin_api_healthz"],
    }
    smokes["fin_web"] = {
        "passed": api_web["fin_web_health"]["ok"] and api_web["fin_web_healthz"]["ok"] and api_web["fin_web_api_health_proxy"]["ok"],
        "health": api_web["fin_web_health"],
        "healthz": api_web["fin_web_healthz"],
        "api_health_proxy": api_web["fin_web_api_health_proxy"],
    }
    host_ports = {str(p): tcp_probe(p) for p in HOST_PORTS}
    smokes["host_loopback_ports"] = {"passed": all(host_ports.values()), "ports": host_ports}
    mssql_ok = smokes["fin_mssql"]["passed"] and smokes["fin_mssql"]["host_tcp_1434"]
    mongo_ok = smokes["fin_mongo"]["passed"] and smokes["fin_mongo"]["host_tcp_27018"]
    smokes["fin_mssql"]["passed"] = mssql_ok
    smokes["fin_mongo"]["passed"] = mongo_ok

    component_flags = {
        "fin_etl": smokes["fin_etl"]["passed"],
        "fin_hbase": smokes["fin_hbase"]["passed"],
        "fin_pg": smokes["fin_pg"]["passed"],
        "fin_mssql": smokes["fin_mssql"]["passed"],
        "fin_mongo": smokes["fin_mongo"]["passed"],
        "fin_api": smokes["fin_api"]["passed"],
        "fin_web": smokes["fin_web"]["passed"],
        "host_loopback_ports": smokes["host_loopback_ports"]["passed"],
    }
    smokes["component_flags"] = component_flags
    smokes["all_passed"] = all(component_flags.values())

    evidence["smokes"] = smokes
    evidence["passed"] = bool(evidence["static"]["passed"] and live["passed"] and smokes["all_passed"])
    evidence["errors"] = evidence["static"]["errors"] + live.get("errors", [])
    for comp, ok in component_flags.items():
        if not ok:
            evidence["errors"].append(f"smoke failed: {comp}")

    out_path = Path(args.output)
    if not out_path.is_absolute():
        out_path = ROOT / out_path
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(evidence, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    print(
        json.dumps(
            {
                "passed": evidence["passed"],
                "static": evidence["static"]["passed"],
                "live": live["passed"],
                "uptime_ok": uptime_ok,
                "min_uptime_seconds": min_uptime,
                "components": component_flags,
                "errors": evidence["errors"],
                "output": str(out_path),
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0 if evidence["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())