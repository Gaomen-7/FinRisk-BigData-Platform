#!/usr/bin/env python3
"""T8 one-click acceptance orchestrator.

Order (mirrors docs/task_dag.md T8):
  1. Static compose review (check_infra --compose-only)
  2. Optional 30-minute soak + cgroup memory sampling (scripts/t8_soak.py) if
     logs/t8_soak.json is missing or does not yet satisfy the 30-min gate
  3. Full T8 acceptance (scripts/t8_acceptance.py), which runs container/port/
     memory audit, pipeline idempotence x2, P0 fault injections, >=100 attack
     cases + LLM-timeout fallback, concurrent load benchmark, HBase/Mongo
     degradation drills, repo scan, data invariance, frontend/E2E/pytest and
     writes logs/t8_acceptance.json.

Usage:
  python -X utf8 scripts/acceptance_all.py [--soak-minutes 30] [--skip-soak]
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LOGS = ROOT / "logs"
SOAK = LOGS / "t8_soak.json"
EVIDENCE = LOGS / "t8_acceptance.json"


def run(cmd, timeout=3600):
    print("[acceptance_all] $", " ".join(str(x) for x in cmd), flush=True)
    p = subprocess.run(cmd, cwd=ROOT, timeout=timeout)
    return p.returncode


def soak_ok() -> bool:
    if not SOAK.exists():
        return False
    try:
        d = json.loads(SOAK.read_text(encoding="utf-8"))
        return bool(d.get("passed") and d.get("duration_actual_sec", 0) >= 1800)
    except Exception:  # noqa: BLE001
        return False


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--soak-minutes", type=float, default=30.0)
    ap.add_argument("--skip-soak", action="store_true")
    args = ap.parse_args()
    t0 = time.time()
    LOGS.mkdir(parents=True, exist_ok=True)

    # 1) static compose review
    rc = run([sys.executable, "-X", "utf8", str(ROOT / "scripts" / "check_infra.py"),
              "--compose-only", "--quiet", "--output", str(LOGS / "acceptance" / "t8_static_compose.json")], timeout=120)
    if rc != 0:
        print("[acceptance_all] static compose review FAILED", flush=True)
        return rc

    # 2) 30-min soak if needed
    if not args.skip_soak and not soak_ok():
        rc = run([sys.executable, "-X", "utf8", str(ROOT / "scripts" / "t8_soak.py"),
                  "--minutes", str(args.soak_minutes), "--out", str(SOAK)],
                 timeout=int(args.soak_minutes * 60) + 300)
        if rc != 0:
            print("[acceptance_all] soak FAILED", flush=True)
            return rc

    # 3) full T8 acceptance
    cmd = [sys.executable, "-X", "utf8", str(ROOT / "scripts" / "t8_acceptance.py"), "--skip-soak"]
    rc = run(cmd, timeout=3600)
    summary = {"rc": rc, "elapsed_sec": round(time.time() - t0, 1),
               "evidence_path": str(EVIDENCE.relative_to(ROOT)),
               "soak_path": str(SOAK.relative_to(ROOT))}
    if EVIDENCE.exists():
        try:
            ev = json.loads(EVIDENCE.read_text(encoding="utf-8"))
            summary.update({"passed": ev.get("passed"), "checks_total": ev.get("checks_total"),
                            "checks_failed": ev.get("checks_failed")})
        except Exception:  # noqa: BLE001
            pass
    print("[acceptance_all]", json.dumps(summary, ensure_ascii=False), flush=True)
    return rc


if __name__ == "__main__":
    sys.exit(main())