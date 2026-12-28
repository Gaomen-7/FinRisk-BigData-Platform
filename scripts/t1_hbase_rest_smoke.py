#!/usr/bin/env python3
"""T1 HBase standalone REST smoke (stdlib only; runs inside fin-hbase or on host loopback).

Flow: Master Web UI probe -> REST /version/cluster -> create table -> put cell -> get cell -> delete table
Also probes Thrift 9090 TCP connectivity (informational/required port role check).
Prints a single JSON object to stdout; exit 0 only if the full create/write/read/cleanup loop passes.
"""
from __future__ import annotations

import base64
import json
import socket
import sys
import time
import urllib.error
import urllib.request

MASTER_URL = "http://127.0.0.1:16010/master-status"
REST_BASE = "http://127.0.0.1:8085"
TABLE = "t1_smoke"
ROW = "row-001"
COL = "cf:greeting"
VALUE = "hello-finrisk-t1"


def http(method: str, url: str, data: bytes | None = None, headers: dict[str, str] | None = None, timeout: int = 20):
    req = urllib.request.Request(url, data=data, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", "replace")


def main() -> int:
    result: dict = {"passed": False, "steps": {}, "errors": []}

    def step(name: str, ok: bool, detail):
        result["steps"][name] = {"ok": bool(ok), "detail": detail}
        if not ok:
            result["errors"].append(f"{name}: {detail}")

    # 1) Master Web UI
    try:
        code, body = http("GET", MASTER_URL, timeout=10)
        step("master_status_page", code == 200 and "HBase" in body, {"http_status": code, "bytes": len(body)})
    except Exception as exc:  # noqa: BLE001
        step("master_status_page", False, str(exc))

    # 2) REST cluster version
    try:
        code, body = http("GET", f"{REST_BASE}/version/cluster", timeout=10)
        step("rest_version_cluster", code == 200 and "2.6.7" in body, {"http_status": code, "body": body.strip()[:80]})
    except Exception as exc:  # noqa: BLE001
        step("rest_version_cluster", False, str(exc))

    # 3) Create test table (idempotent: drop stale table first)
    schema_xml = f'<TableSchema name="{TABLE}"><ColumnSchema name="cf" VERSIONS="1"/></TableSchema>'.encode()
    try:
        http("DELETE", f"{REST_BASE}/{TABLE}/schema", timeout=10)  # cleanup stale state if any
        code, body = http(
            "PUT",
            f"{REST_BASE}/{TABLE}/schema",
            data=schema_xml,
            headers={"Content-Type": "text/xml", "Accept": "application/json"},
            timeout=20,
        )
        ok = code in (200, 201)
        detail = {"http_status": code, "body": body.strip()[:160]}
        if not ok:
            # Some HBase 2.6 builds expect JSON table schema; retry with JSON.
            schema_json = json.dumps({"name": TABLE, "ColumnSchema": [{"name": "cf", "VERSIONS": "1"}]}).encode()
            code, body = http(
                "PUT",
                f"{REST_BASE}/{TABLE}/schema",
                data=schema_json,
                headers={"Content-Type": "application/json", "Accept": "application/json"},
                timeout=20,
            )
            detail = {"http_status": code, "body": body.strip()[:160], "retried_json": True}
            ok = code in (200, 201)
        # confirm schema exists
        scode, sbody = http("GET", f"{REST_BASE}/{TABLE}/schema", headers={"Accept": "application/json"}, timeout=10)
        step("create_table", ok or scode == 200, {"create": detail, "schema_get_status": scode, "schema_exists": scode == 200})
    except Exception as exc:  # noqa: BLE001
        step("create_table", False, str(exc))

    # 4) Put cell
    try:
        code, body = http(
            "PUT",
            f"{REST_BASE}/{TABLE}/{ROW}/{COL}",
            data=VALUE.encode(),
            headers={"Content-Type": "application/octet-stream"},
            timeout=20,
        )
        step("put_cell", code in (200, 201), {"http_status": code, "body": body.strip()[:160]})
    except Exception as exc:  # noqa: BLE001
        step("put_cell", False, str(exc))

    # 5) Get cell and verify value
    try:
        code, body = http("GET", f"{REST_BASE}/{TABLE}/{ROW}/{COL}", headers={"Accept": "application/json"}, timeout=20)
        found = False
        decoded_values: list[str] = []
        if code == 200:
            if VALUE in body:
                found = True
            try:
                payload = json.loads(body)
                for row in payload.get("Row", []):
                    for cell in row.get("Cell", []):
                        # HBase 2.6 JSON cell value key is "$" (older docs show "value").
                        raw = cell.get("value", cell.get("$", ""))
                        try:
                            txt = base64.b64decode(raw).decode("utf-8", "replace")
                        except Exception:  # noqa: BLE001
                            txt = str(raw)
                        decoded_values.append(txt)
                        if txt == VALUE:
                            found = True
            except Exception:  # noqa: BLE001
                pass
        step("get_cell", code == 200 and found, {"http_status": code, "decoded_values": decoded_values, "body_preview": body.strip()[:200]})
    except Exception as exc:  # noqa: BLE001
        step("get_cell", False, str(exc))

    # 6) Cleanup: delete test table and verify gone
    try:
        code, body = http("DELETE", f"{REST_BASE}/{TABLE}/schema", timeout=20)
        time.sleep(1.0)
        gcode, _ = http("GET", f"{REST_BASE}/{TABLE}/schema", headers={"Accept": "application/json"}, timeout=10)
        step("delete_table_cleanup", code in (200, 204) and gcode == 404, {"delete_status": code, "get_after_delete": gcode})
    except Exception as exc:  # noqa: BLE001
        step("delete_table_cleanup", False, str(exc))

    # 7) Thrift 9090 TCP probe (required mapped port role)
    try:
        with socket.create_connection(("127.0.0.1", 9090), timeout=3):
            step("thrift_9090_tcp", True, {"open": True})
    except Exception as exc:  # noqa: BLE001
        step("thrift_9090_tcp", False, str(exc))

    result["passed"] = not result["errors"]
    print(json.dumps(result, ensure_ascii=False))
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())