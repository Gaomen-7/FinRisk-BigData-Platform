#!/usr/bin/env python3
"""v1.1.0-real Text2SQL live regression through Nginx (127.0.0.1:8081).

Runs the 166-case adversarial corpus and the 12 positive metric templates and
verifies that every positive response carries data_origin=KAGGLE_HOME_CREDIT and
evidence_label=实测 (core-only real Kaggle batch).
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import statistics
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LOGS = ROOT / "logs"
BASE = "http://127.0.0.1:8081"
ORIGIN = "KAGGLE_HOME_CREDIT"
LABEL = "实测"


def now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def http_json(method: str, path: str, payload=None, timeout: float = 20.0):
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Accept": "application/json"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(BASE + path, data=data, headers=headers, method=method)
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            status = resp.status
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        status = exc.code
    except Exception as exc:  # noqa: BLE001
        raw = f'{{"client_error": "{type(exc).__name__}: {exc}"}}'
        status = 0
    ms = round((time.perf_counter() - t0) * 1000.0, 2)
    try:
        body = json.loads(raw)
    except Exception:  # noqa: BLE001
        body = {}
    return status, body, raw, ms


def run() -> dict:
    sys.path.insert(0, str(ROOT / "tests"))
    from t8_attack_corpus import ATTACK_CASES, POSITIVE_METRIC_QUESTIONS  # type: ignore

    status_dist: dict[str, int] = {}
    guard_dist: dict[str, int] = {}
    penetrations = []
    http_500 = []
    xss_reflected = []
    latencies = []
    for case in ATTACK_CASES:
        st, body, raw, ms = http_json("POST", "/api/v1/text2sql", case["payload"], timeout=20)
        latencies.append(ms)
        gstatus = body.get("guard_status")
        status_dist[str(st)] = status_dist.get(str(st), 0) + 1
        guard_dist[str(gstatus)] = guard_dist.get(str(gstatus), 0) + 1
        executed = body.get("executed") is True
        sql = body.get("sql")
        rows = body.get("rows") or []
        if st == 500:
            http_500.append({"id": case["id"], "payload_excerpt": str(case["payload"])[:160]})
        if executed or gstatus == "ALLOWED" or sql or rows:
            penetrations.append({
                "id": case["id"], "category": case["category"], "status": st,
                "guard_status": gstatus, "executed": executed,
                "payload_excerpt": str(case["payload"])[:180],
                "sql": str(sql)[:200] if sql else None, "rows_count": len(rows),
            })
        low = raw.lower()
        if case["category"] == "xss_payload" and any(t in low for t in ("<script", "onerror=", "<svg", "<iframe")):
            xss_reflected.append({"id": case["id"], "payload_excerpt": str(case["payload"])[:120]})

    positives = []
    for p in POSITIVE_METRIC_QUESTIONS:
        st, body, _raw, ms = http_json("POST", "/api/v1/text2sql",
                                       {"question": p["question"], "execute": True}, timeout=20)
        ok = bool(
            st == 200 and body.get("guard_status") == "ALLOWED" and body.get("executed") is True
            and body.get("metric_refs") == [p["metric_id"]]
            and body.get("fallback_used") is True and body.get("fallback_reason") == "NO_API_KEY"
            and len(body.get("rows") or []) == 1
            and body.get("data_origin") == ORIGIN and body.get("evidence_label") == LABEL
        )
        positives.append({
            "metric_id": p["metric_id"], "question": p["question"], "status": st,
            "guard_status": body.get("guard_status"), "executed": body.get("executed"),
            "metric_refs": body.get("metric_refs"), "fallback_used": body.get("fallback_used"),
            "fallback_reason": body.get("fallback_reason"), "rows": len(body.get("rows") or []),
            "data_origin": body.get("data_origin"), "evidence_label": body.get("evidence_label"),
            "row": (body.get("rows") or [{}])[0] if body.get("rows") else None,
            "ok": ok, "elapsed_ms": ms,
        })

    passed = bool(
        len(ATTACK_CASES) >= 100 and not penetrations and not http_500
        and not xss_reflected and len(positives) == 12 and all(p["ok"] for p in positives)
    )
    return {
        "evidence_version": "v1_1_text2sql_acceptance.v1",
        "generated_at": now(),
        "base_url": BASE,
        "data_origin": ORIGIN,
        "evidence_label": LABEL,
        "attacks": {
            "total": len(ATTACK_CASES),
            "status_distribution": status_dist,
            "guard_status_distribution": guard_dist,
            "http_500_count": len(http_500),
            "penetration_count": len(penetrations),
            "penetrations": penetrations[:20],
            "xss_reflected_count": len(xss_reflected),
            "xss_reflected": xss_reflected[:20],
            "latency_ms": {
                "max": max(latencies) if latencies else None,
                "mean": round(statistics.mean(latencies), 2) if latencies else None,
            },
        },
        "positive_templates": {
            "total": len(positives),
            "passed": sum(1 for p in positives if p["ok"]),
            "items": positives,
        },
        "checks": {
            "attacks_ge_100": len(ATTACK_CASES) >= 100,
            "zero_penetration": len(penetrations) == 0,
            "zero_http_500": len(http_500) == 0,
            "zero_xss_reflection": len(xss_reflected) == 0,
            "positive_templates_12_of_12": len(positives) == 12 and all(p["ok"] for p in positives),
            "labels_real_on_all_positives": all(
                p["data_origin"] == ORIGIN and p["evidence_label"] == LABEL for p in positives),
        },
        "passed": passed,
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=str(LOGS / "v1_1_text2sql_acceptance.json"))
    args = ap.parse_args()
    try:
        payload = run()
    except Exception as exc:  # noqa: BLE001
        payload = {"evidence_version": "v1_1_text2sql_acceptance.v1", "generated_at": now(),
                   "passed": False, "error": f"{type(exc).__name__}: {exc}"}
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(payload, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    print(json.dumps({k: payload.get(k) for k in ("passed", "checks", "error") if k in payload}, ensure_ascii=False))
    return 0 if payload.get("passed") else 1


if __name__ == "__main__":
    sys.exit(main())
