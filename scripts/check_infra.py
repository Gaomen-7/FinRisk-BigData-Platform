#!/usr/bin/env python3
"""FinRisk-BigData-Platform | T1 infrastructure contract checker.

Checks (static, always):
  - docker/docker-compose.yml defines exactly the 7 fin-* services
  - per-service mem_limit equals the 10.0 GiB red-line budget and sums to 10.0 GiB
  - every published host port is bound to 127.0.0.1 and the port set matches docs/hld.md
  - Mongo command contains --wiredTigerCacheSizeGB 0.25; HBase HBASE_HEAPSIZE=768M; MSSQL_MEMORY_LIMIT_MB=1408
  - fin-etl publishes no host ports

Checks (live, default unless --compose-only):
  - all 7 containers running + healthy, OOMKilled=false
  - docker inspect HostConfig.Memory per container and sum == 10.0 GiB
  - HostConfig.PortBindings HostIp == 127.0.0.1 for all bindings, exact port set
  - docker stats --no-stream memory baseline snapshot

Usage:
  python scripts/check_infra.py                      # static + live checks, print JSON
  python scripts/check_infra.py --compose-only       # static only (no Docker daemon needed)
  python scripts/check_infra.py --output logs/t1_infra_acceptance.json
Exit code: 0 = PASS, 1 = FAIL, 2 = usage / unexpected error.
"""
from __future__ import annotations

import argparse
import datetime as _dt
import json
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

try:
    import yaml
except ImportError:  # pragma: no cover
    yaml = None

REPO_ROOT = Path(__file__).resolve().parents[1]
COMPOSE_PATH = REPO_ROOT / "docker" / "docker-compose.yml"
GIB = 1024 ** 3

EXPECTED_SERVICES: dict[str, dict[str, Any]] = {
    "fin-pg": {"gib": 0.7, "ports": {"5433": 5432}},
    "fin-mssql": {"gib": 2.0, "ports": {"1434": 1433}},
    "fin-mongo": {"gib": 0.8, "ports": {"27018": 27017}},
    "fin-hbase": {"gib": 1.5, "ports": {"16010": 16010, "9090": 9090, "8085": 8085}},
    "fin-etl": {"gib": 3.5, "ports": {}},
    "fin-api": {"gib": 1.0, "ports": {"8001": 8000}},
    "fin-web": {"gib": 0.5, "ports": {"8081": 80}},
}
EXPECTED_HOST_PORTS = {p for svc in EXPECTED_SERVICES.values() for p in svc["ports"]}
TOTAL_GIB = round(sum(svc["gib"] for svc in EXPECTED_SERVICES.values()), 6)
# Compose converts e.g. 0.7g via float bytes; allow at most 4 bytes per service for rounding.
ROUNDING_TOLERANCE_BYTES = 4


def _parse_size_bytes(value: Any) -> int:
    """Parse a Compose byte value such as '0.7g', '768M', '1073741824' into bytes."""
    if isinstance(value, (int, float)):
        return int(value)
    text = str(value).strip().lower()
    m = re.fullmatch(r"(\d+(?:\.\d+)?)\s*([kmgt]?)i?b?", text)
    if not m:
        raise ValueError(f"Unsupported size literal: {value!r}")
    number = float(m.group(1))
    unit = m.group(2)
    factor = {"": 1, "b": 1, "k": 1024, "m": 1024 ** 2, "g": 1024 ** 3, "t": 1024 ** 4}[unit]
    return int(number * factor)


def load_compose(path: Path = COMPOSE_PATH) -> dict[str, Any]:
    if yaml is None:
        raise RuntimeError("PyYAML is required to parse docker-compose.yml (pip install pyyaml)")
    with path.open("r", encoding="utf-8") as fh:
        data = yaml.safe_load(fh)
    if not isinstance(data, dict):
        raise ValueError("docker-compose.yml did not parse to a mapping")
    return data


def _parse_port_entry(entry: Any) -> tuple[str, int, int]:
    """Return (host_ip, host_port, container_port) for a Compose short/long port entry."""
    if isinstance(entry, str):
        # e.g. 127.0.0.1:5433:5432  or 5433:5432
        parts = entry.split(":")
        if len(parts) == 3:
            host_ip, host_port, container_port = parts
        elif len(parts) == 2:
            host_ip, host_port, container_port = "", parts[0], parts[1]
        else:
            raise ValueError(f"Unsupported port mapping: {entry!r}")
        return host_ip, int(host_port), int(container_port.split("/")[0])
    if isinstance(entry, dict):
        host_ip = str(entry.get("host_ip", ""))
        return host_ip, int(entry["published"]), int(entry["target"])
    raise ValueError(f"Unsupported port mapping type: {entry!r}")


def static_checks(compose_path: Path = COMPOSE_PATH) -> dict[str, Any]:
    data = load_compose(compose_path)
    services = data.get("services") or {}
    errors: list[str] = []
    normalized: dict[str, dict[str, Any]] = {}

    if set(services) != set(EXPECTED_SERVICES):
        errors.append(
            f"service set mismatch: actual={sorted(services)} expected={sorted(EXPECTED_SERVICES)}"
        )

    total_bytes = 0
    for name, exp in EXPECTED_SERVICES.items():
        svc = services.get(name) or {}
        mem_literal = svc.get("mem_limit")
        try:
            mem_bytes = _parse_size_bytes(mem_literal)
        except Exception as exc:  # noqa: BLE001
            errors.append(f"{name}: invalid mem_limit {mem_literal!r}: {exc}")
            mem_bytes = 0
        expected_bytes = int(round(exp["gib"] * GIB))
        if abs(mem_bytes - expected_bytes) > ROUNDING_TOLERANCE_BYTES:
            errors.append(f"{name}: mem_limit {mem_literal!r}={mem_bytes} != expected {expected_bytes}")
        total_bytes += mem_bytes

        # Ports
        port_map: dict[str, int] = {}
        for entry in svc.get("ports") or []:
            host_ip, host_port, container_port = _parse_port_entry(entry)
            if host_ip != "127.0.0.1":
                errors.append(f"{name}: port {entry!r} host IP must be 127.0.0.1, got {host_ip!r}")
            key = str(host_port)
            if key in port_map:
                errors.append(f"{name}: duplicate host port {host_port}")
            port_map[key] = container_port
        if port_map != {str(k): v for k, v in exp["ports"].items()}:
            errors.append(f"{name}: port map {port_map} != expected {exp['ports']}")
        if name == "fin-etl" and (svc.get("ports") or []):
            errors.append("fin-etl must not publish host ports")

        image = svc.get("image") or "(build)"
        build = svc.get("build")
        normalized[name] = {
            "image": image,
            "has_build": bool(build),
            "mem_limit_literal": str(mem_literal),
            "mem_limit_bytes": mem_bytes,
            "mem_limit_gib": round(mem_bytes / GIB, 6),
            "ports": port_map,
            "container_name": svc.get("container_name"),
        }

        # Service-specific red lines
        if name == "fin-mongo":
            cmd = svc.get("command") or []
            cmd_text = " ".join(str(x) for x in cmd) if isinstance(cmd, list) else str(cmd)
            if "--wiredTigerCacheSizeGB" not in cmd_text or "0.25" not in cmd_text:
                errors.append("fin-mongo: command must include --wiredTigerCacheSizeGB 0.25")
            if "--bind_ip_all" not in cmd_text:
                errors.append("fin-mongo: command must include --bind_ip_all")
        if name == "fin-mssql":
            env = svc.get("environment") or {}
            if isinstance(env, list):
                env = dict(x.split("=", 1) for x in env if "=" in x)
            if str(env.get("MSSQL_MEMORY_LIMIT_MB", "")) != "1408":
                errors.append(f"fin-mssql: MSSQL_MEMORY_LIMIT_MB must be 1408, got {env.get('MSSQL_MEMORY_LIMIT_MB')!r}")
        if name == "fin-hbase":
            env = svc.get("environment") or {}
            if isinstance(env, list):
                env = dict(x.split("=", 1) for x in env if "=" in x)
            if str(env.get("HBASE_HEAPSIZE", "")) != "768M":
                errors.append(f"fin-hbase: HBASE_HEAPSIZE must be 768M, got {env.get('HBASE_HEAPSIZE')!r}")
            if str(env.get("HBASE_MANAGES_ZK", "")).lower() != "true":
                errors.append("fin-hbase: HBASE_MANAGES_ZK must be true (standalone built-in ZK)")
            if "2181" in " ".join(str(x) for x in (svc.get("ports") or [])):
                errors.append("fin-hbase: internal ZooKeeper port 2181 must not be published")
        if name == "fin-etl":
            # Must be a baked image (Dockerfile present) and etl has no published ports.
            dockerfile = ((build or {}).get("dockerfile") or "") if isinstance(build, dict) else ""
            if not dockerfile or not (REPO_ROOT / dockerfile).is_file():
                errors.append(f"fin-etl: build.dockerfile missing or not found: {dockerfile!r}")

    expected_total_bytes = int(round(TOTAL_GIB * GIB))
    if abs(total_bytes - expected_total_bytes) > ROUNDING_TOLERANCE_BYTES * len(EXPECTED_SERVICES):
        errors.append(f"total mem_limit {total_bytes} bytes != 10.0 GiB ({expected_total_bytes} bytes)")
    if abs(TOTAL_GIB - 10.0) > 1e-9:
        errors.append(f"internal budget sum {TOTAL_GIB} != 10.0")

    return {
        "passed": not errors,
        "errors": errors,
        "service_count": len(services),
        "total_mem_limit_bytes": total_bytes,
        "total_mem_limit_gib": round(total_bytes / GIB, 6),
        "expected_host_ports": sorted(EXPECTED_HOST_PORTS, key=int),
        "services": normalized,
    }


def _run(cmd: list[str], timeout: int = 60) -> tuple[int, str, str]:
    proc = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout)
    return proc.returncode, proc.stdout.strip(), proc.stderr.strip()


def _inspect(containers: list[str]) -> tuple[list[dict[str, Any]], str]:
    code, out, err = _run(["docker", "inspect", *containers], timeout=60)
    if code != 0:
        return [], err or out
    try:
        return json.loads(out), ""
    except json.JSONDecodeError as exc:
        return [], f"docker inspect JSON parse error: {exc}"


def _parse_mem_usage(text: str) -> dict[str, Any]:
    # Example: "123.4MiB / 700MiB"
    m = re.match(r"([\d.]+)\s*([KMGT]?i?B)\s*/\s*([\d.]+)\s*([KMGT]?i?B)", text or "")
    if not m:
        return {"raw": text, "used_mib": None, "limit_mib": None}
    unit_to_mib = {"B": 1 / 1024 ** 2, "KiB": 1 / 1024, "MiB": 1, "GiB": 1024, "KB": 1 / 1024, "MB": 1, "GB": 1024}
    used = float(m.group(1)) * unit_to_mib.get(m.group(2), 1)
    limit = float(m.group(3)) * unit_to_mib.get(m.group(4), 1)
    return {"raw": text, "used_mib": round(used, 2), "limit_mib": round(limit, 2)}


def live_checks() -> dict[str, Any]:
    names = list(EXPECTED_SERVICES)
    errors: list[str] = []
    containers: list[dict[str, Any]] = []

    raw, err = _inspect(names)
    if err:
        errors.append(f"docker inspect failed: {err}")
        return {"passed": False, "errors": errors, "containers": [], "total_mem_limit_bytes": 0, "total_mem_limit_gib": 0.0}

    by_name = {item.get("Name", "").lstrip("/"): item for item in raw}
    total_mem = 0
    for name, exp in EXPECTED_SERVICES.items():
        item = by_name.get(name)
        if item is None:
            errors.append(f"{name}: container not found")
            continue
        state = item.get("State") or {}
        health = (state.get("Health") or {}).get("Status", "none")
        host_cfg = item.get("HostConfig") or {}
        mem_bytes = int(host_cfg.get("Memory") or 0)
        total_mem += mem_bytes
        expected_bytes = int(round(exp["gib"] * GIB))
        if abs(mem_bytes - expected_bytes) > ROUNDING_TOLERANCE_BYTES:
            errors.append(f"{name}: live HostConfig.Memory {mem_bytes} != expected {expected_bytes}")
        if not state.get("Running"):
            errors.append(f"{name}: not running (status={state.get('Status')})")
        if health != "healthy":
            errors.append(f"{name}: health={health}")
        if state.get("OOMKilled"):
            errors.append(f"{name}: OOMKilled=true")

        # Port bindings (HostConfig.PortBindings)
        bindings = host_cfg.get("PortBindings") or {}
        live_ports: dict[str, int] = {}
        host_ips: set[str] = set()
        for cport_key, entries in bindings.items():
            cport = int(str(cport_key).split("/")[0])
            for binding in entries or []:
                hip = binding.get("HostIp", "")
                hport = str(binding.get("HostPort", ""))
                host_ips.add(hip)
                live_ports[hport] = cport
                if hip != "127.0.0.1":
                    errors.append(f"{name}: published port {hport}->{cport} has HostIp={hip!r}, expected 127.0.0.1")
        expected_map = {str(k): v for k, v in exp["ports"].items()}
        if live_ports != expected_map:
            errors.append(f"{name}: live port map {live_ports} != expected {expected_map}")

        env_list = (item.get("Config") or {}).get("Env") or []
        env_map = dict(x.split("=", 1) for x in env_list if "=" in x)
        cmd_list = (item.get("Config") or {}).get("Cmd") or []
        cmd_text = " ".join(str(x) for x in cmd_list)

        containers.append(
            {
                "name": name,
                "container_name": item.get("Name", "").lstrip("/"),
                "image": (item.get("Config") or {}).get("Image"),
                "image_id": item.get("Image"),
                "running": bool(state.get("Running")),
                "status": state.get("Status"),
                "health": health,
                "oom_killed": bool(state.get("OOMKilled")),
                "restart_count": int(item.get("RestartCount") or 0),
                "started_at": state.get("StartedAt"),
                "mem_limit_bytes": mem_bytes,
                "mem_limit_gib": round(mem_bytes / GIB, 6),
                "port_bindings": live_ports,
                "host_ip_set": sorted(host_ips),
                "env_flags": {
                    "HBASE_HEAPSIZE": env_map.get("HBASE_HEAPSIZE"),
                    "HBASE_MANAGES_ZK": env_map.get("HBASE_MANAGES_ZK"),
                    "MSSQL_MEMORY_LIMIT_MB": env_map.get("MSSQL_MEMORY_LIMIT_MB"),
                    "MSSQL_PID": env_map.get("MSSQL_PID"),
                },
                "cmd": cmd_text,
            }
        )

        if name == "fin-mongo":
            if "--wiredTigerCacheSizeGB 0.25" not in cmd_text and "--wiredTigerCacheSizeGB" not in cmd_text:
                errors.append("fin-mongo: live cmd missing --wiredTigerCacheSizeGB")
            if "0.25" not in cmd_text or "--bind_ip_all" not in cmd_text:
                errors.append(f"fin-mongo: live cmd unexpected: {cmd_text!r}")
        if name == "fin-mssql" and env_map.get("MSSQL_MEMORY_LIMIT_MB") != "1408":
            errors.append(f"fin-mssql: live MSSQL_MEMORY_LIMIT_MB={env_map.get('MSSQL_MEMORY_LIMIT_MB')!r}")
        if name == "fin-hbase":
            if env_map.get("HBASE_HEAPSIZE") != "768M":
                errors.append(f"fin-hbase: live HBASE_HEAPSIZE={env_map.get('HBASE_HEAPSIZE')!r}")
            if str(env_map.get("HBASE_MANAGES_ZK", "")).lower() != "true":
                errors.append(f"fin-hbase: live HBASE_MANAGES_ZK={env_map.get('HBASE_MANAGES_ZK')!r}")
        if name == "fin-etl" and live_ports:
            errors.append(f"fin-etl: live host ports must be empty, got {live_ports}")

    expected_total = int(round(10.0 * GIB))
    if abs(total_mem - expected_total) > ROUNDING_TOLERANCE_BYTES * len(EXPECTED_SERVICES):
        errors.append(f"live total mem_limit {total_mem} != 10.0 GiB ({expected_total})")

    # docker stats --no-stream baseline
    stats: list[dict[str, Any]] = []
    code, out, err = _run(["docker", "stats", "--no-stream", "--format", "{{json .}}", *names], timeout=90)
    if code != 0:
        errors.append(f"docker stats failed: {err or out}")
    else:
        for line in out.splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                raw_stat = json.loads(line)
            except json.JSONDecodeError:
                continue
            mem = _parse_mem_usage(raw_stat.get("MemUsage", ""))
            stats.append(
                {
                    "name": raw_stat.get("Name"),
                    "mem_usage_raw": mem["raw"],
                    "mem_used_mib": mem["used_mib"],
                    "mem_limit_mib": mem["limit_mib"],
                    "mem_perc": raw_stat.get("MemPerc"),
                    "cpu_perc": raw_stat.get("CPUPerc"),
                    "pids": raw_stat.get("PIDs"),
                }
            )
    total_used_mib = sum((s["mem_used_mib"] or 0) for s in stats)
    if len(stats) == len(EXPECTED_SERVICES):
        # 7 container caps sum to 10240 MiB; flag if live usage already breaches the 9.2 GiB alert line.
        if total_used_mib > 9.2 * 1024:
            errors.append(f"docker stats total RSS {total_used_mib:.1f} MiB exceeds 9.2 GiB alert threshold")
    else:
        errors.append(f"docker stats returned {len(stats)} containers, expected {len(EXPECTED_SERVICES)}")

    return {
        "passed": not errors,
        "errors": errors,
        "containers": containers,
        "total_mem_limit_bytes": total_mem,
        "total_mem_limit_gib": round(total_mem / GIB, 6),
        "stats": stats,
        "stats_total_used_mib": round(total_used_mib, 2),
    }


def collect(compose_only: bool = False) -> dict[str, Any]:
    static = static_checks()
    result: dict[str, Any] = {
        "generated_at": _dt.datetime.now(_dt.timezone.utc).astimezone().isoformat(timespec="seconds"),
        "repo_root": str(REPO_ROOT),
        "static": static,
    }
    if compose_only:
        result["passed"] = static["passed"]
    else:
        live = live_checks()
        result["live"] = live
        result["passed"] = bool(static["passed"] and live["passed"])
    result["errors"] = static["errors"] + (result.get("live", {}).get("errors") or [])
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="FinRisk T1 infrastructure contract checker")
    parser.add_argument("--compose-only", action="store_true", help="static Compose checks only (no Docker needed)")
    parser.add_argument("--output", help="write JSON result to this path (relative to repo root unless absolute)")
    parser.add_argument("--quiet", action="store_true", help="do not print JSON to stdout when writing output")
    args = parser.parse_args(argv)

    try:
        result = collect(compose_only=args.compose_only)
    except Exception as exc:  # noqa: BLE001
        print(f"check_infra error: {exc}", file=sys.stderr)
        return 2

    text = json.dumps(result, ensure_ascii=False, indent=2)
    if args.output:
        out_path = Path(args.output)
        if not out_path.is_absolute():
            out_path = REPO_ROOT / out_path
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(text + "\n", encoding="utf-8")
        if not args.quiet:
            print(text)
    else:
        print(text)
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())