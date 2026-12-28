#!/usr/bin/env python3
"""T4 HBase table bootstrap (host side): risk:client_profile_snapshot.

Creates namespace `risk` and table `risk:client_profile_snapshot` with a single column
family `cf` (VERSIONS=1) and 16-way salt pre-splits ('1:'..'15:'), matching
RowKey = salt_bucket(0..15) + ':' + SK_ID_CURR.
Idempotent: only creates what is missing. --recreate drops & rebuilds for a clean run.
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys

CONTAINER = "fin-hbase"
HBASE_SHELL = "/opt/hbase/bin/hbase"
NAMESPACE = "risk"
TABLE = "risk:client_profile_snapshot"
SPLITS = [f"{i}:" for i in range(1, 16)]


def shell(commands: str, timeout: int = 120) -> tuple[int, str]:
    proc = subprocess.run(
        ["docker", "exec", "-i", CONTAINER, "bash", "-c", f"echo \"{commands}\" | {HBASE_SHELL} shell -n 2>&1"],
        capture_output=True, text=True, timeout=timeout)
    return proc.returncode, proc.stdout + proc.stderr


def shell_lines(lines: list[str], timeout: int = 120) -> tuple[int, str]:
    proc = subprocess.run(
        ["docker", "exec", "-i", CONTAINER, HBASE_SHELL, "shell", "-n"],
        input="\n".join(lines) + "\n", capture_output=True, text=True, timeout=timeout)
    return proc.returncode, proc.stdout + proc.stderr


def table_exists() -> bool:
    _, out = shell(f"exists '{TABLE}'")
    return "does exist" in out and "does not exist" not in out


def namespace_exists() -> bool:
    _, out = shell("list_namespace")
    return f"'{NAMESPACE}'" in out or f" {NAMESPACE}\n" in out or f"\t{NAMESPACE}" in out


def create_table() -> tuple[int, str]:
    return shell_lines([
        f"create '{TABLE}', {{NAME => 'cf', VERSIONS => 1}}, {{SPLITS => [{', '.join(repr(s) for s in SPLITS)}]}}",
    ])


def describe() -> str:
    _, out = shell(f"describe '{TABLE}'")
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--recreate", action="store_true", help="drop table if it exists, then rebuild")
    ap.add_argument("--json-out", default=None)
    args = ap.parse_args()
    state: dict = {"table": TABLE, "family": "cf", "versions": 1, "salt_buckets": 16, "splits": SPLITS,
                   "actions": []}
    if args.recreate and table_exists():
        rc, out = shell_lines([f"disable '{TABLE}'", f"drop '{TABLE}'"])
        state["actions"].append({"action": "drop_existing", "rc": rc})
    if not namespace_exists():
        rc, out = shell_lines([f"create_namespace '{NAMESPACE}'"])
        state["actions"].append({"action": "create_namespace", "rc": rc})
    if not table_exists():
        rc, out = create_table()
        if rc != 0 or "Created table" not in out:
            state["error"] = out[-800:]
            state["status"] = "FAILED"
            print(json.dumps(state, ensure_ascii=False))
            return 1
        state["actions"].append({"action": "create_table", "rc": rc})
    desc = describe()
    state["enabled"] = "is ENABLED" in desc
    state["has_cf"] = "NAME => 'cf'" in desc
    state["exists"] = table_exists()
    state["status"] = "SUCCEEDED" if state["exists"] and state["enabled"] and state["has_cf"] else "FAILED"
    if args.json_out:
        with open(args.json_out, "w", encoding="utf-8") as fh:
            json.dump(state, fh, ensure_ascii=False, indent=2)
    print(json.dumps(state, ensure_ascii=False))
    return 0 if state["status"] == "SUCCEEDED" else 1


if __name__ == "__main__":
    raise SystemExit(main())