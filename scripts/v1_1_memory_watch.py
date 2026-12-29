#!/usr/bin/env python3
"""Background sampler for v1.1.0-real: r7 container effective memory working set.

working_set = memory.current - inactive_file (cgroup v2, same definition as T8 soak).
Run alongside the real pipeline; stop file signals clean exit and peak JSON dump.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import subprocess
import time
from pathlib import Path

CONTAINERS = ["fin-pg", "fin-mssql", "fin-mongo", "fin-hbase", "fin-etl", "fin-api", "fin-web"]
LIMITS_GIB = {"fin-pg": 0.7, "fin-mssql": 2.0, "fin-mongo": 0.8, "fin-hbase": 1.5,
              "fin-etl": 3.5, "fin-api": 1.0, "fin-web": 0.5}
GIB = 1024 ** 3


def sample_one(name: str) -> dict:
    try:
        p = subprocess.run(
            ["docker", "exec", name, "sh", "-c",
             "cat /sys/fs/cgroup/memory.current; "
             "awk '/^inactive_file /{print \"inactive=\" $2} /^anon /{print \"anon=\" $2}' "
             "/sys/fs/cgroup/memory.stat"],
            capture_output=True, text=True, timeout=10,
        )
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "error": type(exc).__name__}
    if p.returncode != 0:
        return {"ok": False, "error": (p.stderr or p.stdout)[:120]}
    cur, inactive, anon = None, 0, 0
    for line in p.stdout.splitlines():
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


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--interval", type=float, default=2.0)
    ap.add_argument("--out", default="logs/v1_1_memory_samples.json")
    ap.add_argument("--stop-file", default="logs/v1_1_memory_stop")
    args = ap.parse_args()
    out = Path(args.out)
    stop = Path(args.stop_file)
    stop.unlink(missing_ok=True)
    peaks = {c: {"working_set_bytes": 0, "current_bytes": 0, "anon_bytes": 0,
                 "samples": 0, "errors": 0, "last_sample_at": None} for c in CONTAINERS}
    started = dt.datetime.now(dt.timezone.utc).isoformat()
    samples = 0
    while not stop.exists():
        samples += 1
        for c in CONTAINERS:
            s = sample_one(c)
            p = peaks[c]
            p["samples"] += 1
            if s["ok"]:
                p["working_set_bytes"] = max(p["working_set_bytes"], s["working_set_bytes"])
                p["current_bytes"] = max(p["current_bytes"], s["current_bytes"])
                p["anon_bytes"] = max(p["anon_bytes"], s["anon_bytes"])
                p["last_sample_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
            else:
                p["errors"] += 1
        time.sleep(max(0.2, args.interval))
    payload = {
        "method": "cgroup_v2_memory.current_minus_inactive_file",
        "sampling_interval_sec": args.interval,
        "started_at": started,
        "finished_at": dt.datetime.now(dt.timezone.utc).isoformat(),
        "loop_samples": samples,
        "containers": {},
        "working_set_peak_total_bytes_snapshot_method": "sum_of_per_container_peaks_not_same_timestamp",
    }
    for c in CONTAINERS:
        p = peaks[c]
        ws = p["working_set_bytes"]
        limit = int(round(LIMITS_GIB[c] * GIB))
        payload["containers"][c] = {
            **p,
            "working_set_peak_gib": round(ws / GIB, 6),
            "memory_limit_bytes": limit,
            "memory_limit_gib": LIMITS_GIB[c],
            "peak_pct_of_limit": round(ws / limit * 100, 4),
            "limit_85pct_bytes": int(limit * 0.85),
            "under_85pct": ws < int(limit * 0.85),
        }
    total = sum(p["working_set_bytes"] for p in peaks.values())
    payload["working_set_peak_total_bytes"] = total
    payload["working_set_peak_total_gib"] = round(total / GIB, 6)
    payload["peak_current_bytes_not_used_in_table"] = {
        c: peaks[c]["current_bytes"] for c in CONTAINERS}
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"status": "OK", "out": str(out), "loop_samples": samples,
                      "working_set_peak_total_gib": payload["working_set_peak_total_gib"],
                      "all_under_85pct": all(v["under_85pct"] for v in payload["containers"].values())},
                     ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())