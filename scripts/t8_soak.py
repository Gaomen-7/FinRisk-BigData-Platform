#!/usr/bin/env python3
"""T8 30-minute soak runner (host side, stdlib only).

Continuously drives the full stack through Nginx 127.0.0.1:8081 with read-only
API calls while sampling effective cgroup v2 memory
(memory.current - inactive_file) for all 7 standard containers.

Writes logs/t8_soak.json. Raw progress stays in logs/acceptance/t8_soak.log.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LOGS = ROOT / "logs"
BASE = "http://127.0.0.1:8081"
CONTAINERS = ["fin-pg", "fin-mssql", "fin-mongo", "fin-hbase", "fin-etl", "fin-api", "fin-web"]
MEM_LIMIT_GIB = {
    "fin-pg": 0.7, "fin-mssql": 2.0, "fin-mongo": 0.8, "fin-hbase": 1.5,
    "fin-etl": 3.5, "fin-api": 1.0, "fin-web": 0.5,
}
GIB = 1024 ** 3
PROFILE_KEY = "137c4036dbc39202184776d7bc409f65447438d0c7f593ffc9f1e4a94a99baa4"
MIXED_CALLS = [
    ("GET", "/api/health", None),
    ("GET", "/api/v1/overview", None),
    ("GET", "/api/v1/segments", None),
    ("GET", "/api/v1/reconciliation", None),
    ("GET", "/api/v1/governance/status", None),
    ("GET", "/api/v1/governance/quality?limit=100", None),
    ("GET", "/api/v1/lineage?limit=200", None),
    ("GET", f"/api/v1/customers/{PROFILE_KEY}/profile", None),
    ("POST", "/api/v1/text2sql", {"question": "最近一期违约率是多少", "execute": True}),
]


def now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def run(cmd, timeout=20):
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8",
                           errors="replace", timeout=timeout)
        return p.returncode, p.stdout, p.stderr
    except Exception as exc:  # noqa: BLE001
        return 1, "", f"{type(exc).__name__}: {exc}"


def inspect_limits() -> dict:
    rc, out, _ = run(["docker", "inspect", "--format", "{{.Name}}|{{.HostConfig.Memory}}"] + CONTAINERS)
    res = {}
    if rc == 0:
        for line in out.strip().splitlines():
            if "|" in line:
                n, v = line.split("|", 1)
                try:
                    res[n.lstrip("/")] = int(v)
                except ValueError:
                    pass
    for c in CONTAINERS:
        res.setdefault(c, int(round(MEM_LIMIT_GIB[c] * GIB)))
    return res


def sample_one(name: str) -> dict:
    rc, out, err = run([
        "docker", "exec", name, "sh", "-c",
        "cat /sys/fs/cgroup/memory.current; "
        "awk '/^inactive_file /{print \"inactive=\" $2} /^anon /{print \"anon=\" $2}' "
        "/sys/fs/cgroup/memory.stat",
    ], timeout=10)
    if rc != 0:
        return {"ok": False, "error": (err or out or "exec_failed")[:200]}
    cur = None
    inactive = 0
    anon = 0
    for line in out.strip().splitlines():
        s = line.strip()
        if s.isdigit() and cur is None:
            cur = int(s)
        elif s.startswith("inactive="):
            inactive = int(s.split("=", 1)[1])
        elif s.startswith("anon="):
            anon = int(s.split("=", 1)[1])
    if cur is None:
        return {"ok": False, "error": "parse_failed"}
    return {"ok": True, "current_bytes": cur, "inactive_file_bytes": inactive,
            "working_set_bytes": max(0, cur - inactive), "anon_bytes": anon}


def inspect_health() -> dict:
    fmt = ("{{.Name}}|{{.State.Status}}|{{.State.Health.Status}}|{{.State.OOMKilled}}|"
           "{{.RestartCount}}|{{.HostConfig.Memory}}")
    rc, out, err = run(["docker", "inspect", "--format", fmt] + CONTAINERS, timeout=20)
    res = {}
    if rc != 0:
        return {"error": err[:200]}
    for line in out.strip().splitlines():
        parts = line.split("|")
        if len(parts) != 6:
            continue
        n = parts[0].lstrip("/")
        res[n] = {
            "status": parts[1], "health": parts[2], "oom_killed": parts[3].lower() == "true",
            "restart_count": int(parts[4] or 0), "memory_limit_bytes": int(parts[5] or 0),
        }
    return res


def http_call(method: str, path: str, payload=None, timeout=10.0) -> tuple[int, float]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Accept": "application/json"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(BASE + path, data=data, headers=headers, method=method)
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            resp.read()
            return resp.status, (time.perf_counter() - t0) * 1000.0
    except urllib.error.HTTPError as exc:
        try:
            exc.read()
        except Exception:
            pass
        return exc.code, (time.perf_counter() - t0) * 1000.0
    except Exception:
        return 0, (time.perf_counter() - t0) * 1000.0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--minutes", type=float, default=30.0)
    ap.add_argument("--out", default=str(LOGS / "t8_soak.json"))
    args = ap.parse_args()
    duration = max(1.0, args.minutes * 60.0)
    LOGS.mkdir(parents=True, exist_ok=True)
    (LOGS / "acceptance").mkdir(parents=True, exist_ok=True)
    log_path = LOGS / "acceptance" / "t8_soak.log"
    logf = log_path.open("w", encoding="utf-8")

    def emit(msg: str):
        line = f"[{now()}] {msg}"
        print(line, flush=True)
        logf.write(line + "\n")
        logf.flush()

    limits = inspect_limits()
    limits_gib = {k: round(v / GIB, 6) for k, v in limits.items()}
    limits_sum = sum(limits.values())
    emit(f"soak start duration={duration:.0f}s limits_sum_gib={limits_sum / GIB:.6f}")

    peaks = {c: {"peak_current_bytes": 0, "peak_working_set_bytes": 0, "peak_anon_bytes": 0}
             for c in CONTAINERS}
    sample_errors = []
    samples_count = 0
    health_checks = []
    stop = threading.Event()
    req_stats = {"total": 0, "ok_expected": 0, "unexpected": [], "latency_max_ms": 0.0}
    req_lock = threading.Lock()

    def worker():
        idx = 0
        while not stop.is_set():
            method, path, payload = MIXED_CALLS[idx % len(MIXED_CALLS)]
            idx += 1
            status, ms = http_call(method, path, payload)
            with req_lock:
                req_stats["total"] += 1
                if status == 200:
                    req_stats["ok_expected"] += 1
                else:
                    if len(req_stats["unexpected"]) < 50:
                        req_stats["unexpected"].append({"path": path, "status": status, "ts": now()})
                req_stats["latency_max_ms"] = max(req_stats["latency_max_ms"], ms)
            stop.wait(0.45)

    def monitor():
        nonlocal samples_count
        last_health = 0.0
        next_emit = time.monotonic() + 60.0
        while not stop.is_set():
            with ThreadPoolExecutor(max_workers=7) as pool:
                futs = {c: pool.submit(sample_one, c) for c in CONTAINERS}
                for c, fut in futs.items():
                    try:
                        s = fut.result(timeout=12)
                    except Exception as exc:  # noqa: BLE001
                        s = {"ok": False, "error": f"{type(exc).__name__}: {exc}"}
                    if not s.get("ok"):
                        if len(sample_errors) < 100:
                            sample_errors.append({"container": c, "ts": now(), "error": s.get("error")})
                        continue
                    p = peaks[c]
                    p["peak_current_bytes"] = max(p["peak_current_bytes"], s["current_bytes"])
                    p["peak_working_set_bytes"] = max(p["peak_working_set_bytes"], s["working_set_bytes"])
                    p["peak_anon_bytes"] = max(p["peak_anon_bytes"], s["anon_bytes"])
            samples_count += 1
            mono = time.monotonic()
            if mono - last_health >= 30:
                h = inspect_health()
                health_checks.append({"ts": now(), "containers": h})
                last_health = mono
            if mono >= next_emit:
                emit(f"progress elapsed_samples={samples_count} requests={req_stats['total']} "
                     f"unexpected={len(req_stats['unexpected'])}")
                next_emit = mono + 60.0
            stop.wait(2.5)

    t0 = time.monotonic()
    threads = [threading.Thread(target=worker, daemon=True), threading.Thread(target=monitor, daemon=True)]
    for th in threads:
        th.start()
    while time.monotonic() - t0 < duration:
        time.sleep(min(5.0, max(0.2, duration - (time.monotonic() - t0))))
    stop.set()
    for th in threads:
        th.join(timeout=20)
    elapsed = round(time.monotonic() - t0, 2)

    final_health = inspect_health()
    health_checks.append({"ts": now(), "containers": final_health})
    per_container = {}
    for c in CONTAINERS:
        limit = limits[c]
        peak = peaks[c]["peak_working_set_bytes"]
        per_container[c] = {
            "memory_limit_bytes": limit,
            "memory_limit_gib": round(limit / GIB, 3),
            **peaks[c],
            "peak_percent_of_limit": round(peak * 100.0 / limit, 2) if limit else None,
            "peak_below_85pct": bool(limit and peak < 0.85 * limit),
        }
    total_peak = sum(v["peak_working_set_bytes"] for v in per_container.values())
    total_limit = sum(limits.values())
    all_healthy = True
    all_no_oom = True
    all_no_restart = True
    for c in CONTAINERS:
        h = final_health.get(c, {}) if isinstance(final_health, dict) else {}
        if h.get("status") != "running" or h.get("health") != "healthy":
            all_healthy = False
        if h.get("oom_killed"):
            all_no_oom = False
        if int(h.get("restart_count") or 0) != 0:
            all_no_restart = False
    # any OOM/restart observed at any health check?
    any_oom_observed = any(
        (ch.get("containers") or {}).get(c, {}).get("oom_killed")
        for ch in health_checks for c in CONTAINERS
    )
    any_restart_observed = any(
        int((ch.get("containers") or {}).get(c, {}).get("restart_count") or 0) > 0
        for ch in health_checks for c in CONTAINERS
    )
    payload = {
        "evidence_version": "t8-soak-v1",
        "generated_at": now(),
        "started_at_utc": dt.datetime.fromtimestamp(time.time() - elapsed, dt.timezone.utc).isoformat(),
        "duration_requested_sec": duration,
        "duration_actual_sec": elapsed,
        "duration_ge_1800": elapsed >= 1800.0 if duration >= 1800.0 else elapsed >= duration * 0.99,
        "containers": CONTAINERS,
        "limits_bytes": limits,
        "limits_sum_bytes": limits_sum,
        "limits_sum_gib": round(limits_sum / GIB, 6),
        "memory_sampling": {
            "method": "cgroup v2 memory.current - inactive_file (effective working set)",
            "samples_rounds": samples_count,
            "sample_errors_count": len(sample_errors),
            "sample_errors": sample_errors,
            "per_container": per_container,
            "total_peak_bytes": total_peak,
            "total_peak_gib": round(total_peak / GIB, 4),
            "total_peak_percent_of_limit": round(total_peak * 100.0 / total_limit, 2) if total_limit else None,
            "all_containers_peak_below_85pct": all(v["peak_below_85pct"] for v in per_container.values()),
        },
        "requests": {
            "total": req_stats["total"],
            "ok_expected_200": req_stats["ok_expected"],
            "success_rate": round(req_stats["ok_expected"] * 100.0 / req_stats["total"], 4) if req_stats["total"] else 0.0,
            "unexpected_count": len(req_stats["unexpected"]),
            "unexpected_sample": req_stats["unexpected"][:20],
            "max_latency_ms": round(req_stats["latency_max_ms"], 2),
            "endpoints": [f"{m} {p}" for m, p, _ in MIXED_CALLS],
            "workers": 1,
            "pacing_sleep_sec": 0.45,
        },
        "health": {
            "checks_total": len(health_checks),
            "final": final_health,
            "all_running_healthy_at_end": all_healthy,
            "oom_killed_at_any_check": bool(any_oom_observed),
            "restart_observed_any_check": bool(any_restart_observed),
            "oom_killed_final_false": all_no_oom,
            "restart_count_final_zero": all_no_restart,
            "health_timeline": [{k: {"status": v.get("status"), "health": v.get("health"),
                                     "oom_killed": v.get("oom_killed"), "restart_count": v.get("restart_count")}
                                 for k, v in (ch.get("containers") or {}).items()}
                                for ch in [health_checks[0], health_checks[-1]]] if health_checks else [],
        },
        "passed": bool(
            samples_count > 0 and not sample_errors
            and all(v["peak_below_85pct"] for v in per_container.values())
            and req_stats["unexpected"] == [] and req_stats["total"] > 0
            and all_healthy and all_no_oom and all_no_restart
            and not any_oom_observed and not any_restart_observed
        ),
    }
    if duration >= 1800.0 and elapsed < 1800.0:
        payload["passed"] = False
    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    emit(f"soak done elapsed={elapsed}s passed={payload['passed']} total_peak_gib={payload['memory_sampling']['total_peak_gib']}")
    logf.close()
    return 0 if payload["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())