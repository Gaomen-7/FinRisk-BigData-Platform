#!/usr/bin/env python3
"""T8 Playwright headless E2E (host side; Chromium via installed Chrome channel).

Covers http://127.0.0.1:8081 real API flow: overview -> segments -> recon ->
governance/lineage -> HBase profile -> Text2SQL positive + guard rejection.
Writes evidence to logs/acceptance/t8_e2e.json and screenshots to logs/acceptance/.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LOGS = ROOT / "logs"
BASE = "http://127.0.0.1:8081"
PROFILE_KEY = "137c4036dbc39202184776d7bc409f65447438d0c7f593ffc9f1e4a94a99baa4"
ORIGIN = "SYNTHETIC_HOME_CREDIT_SEED42"
LABEL = "模拟"


def now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def run_e2e() -> dict:
    from playwright.sync_api import sync_playwright

    out_dir = LOGS / "acceptance"
    out_dir.mkdir(parents=True, exist_ok=True)
    console_events: list[dict] = []
    page_errors: list[str] = []
    api_responses: list[dict] = []
    checks: dict[str, bool] = {}
    views: dict = {}
    bad_requests: list[dict] = []

    def on_console(msg):
        if msg.type == "error":
            console_events.append({"text": msg.text[:400], "location": str(msg.location)[:300]})

    def on_pageerror(exc):
        page_errors.append(str(exc)[:500])

    def on_response(resp):
        url = resp.url
        if "/api/" in url:
            rec = {"url": url, "status": resp.status, "method": resp.request.method}
            api_responses.append(rec)
            if resp.status >= 500:
                bad_requests.append(rec)

    with sync_playwright() as pw:
        # channel=chrome uses system Chrome (no bundled browser download needed)
        launch_kwargs = {"headless": True}
        try:
            browser = pw.chromium.launch(channel="chrome", **launch_kwargs)
            browser_channel = "chrome"
        except Exception:
            browser = pw.chromium.launch(**launch_kwargs)
            browser_channel = "bundled"
        context = browser.new_context(viewport={"width": 1440, "height": 1000})
        page = context.new_page()
        page.on("console", on_console)
        page.on("pageerror", on_pageerror)
        page.on("response", on_response)

        nav_start = page.evaluate("() => performance.now()") if False else None
        import time as _time
        t0 = _time.perf_counter()
        resp = page.goto(BASE + "/", wait_until="domcontentloaded", timeout=30000)
        landing_status = resp.status if resp else 0
        page.wait_for_selector("[data-testid=metric-card]", timeout=25000)
        first_screen_ms = round((_time.perf_counter() - t0) * 1000.0, 1)
        page.wait_for_timeout(300)

        # ---- overview ----
        banner = page.locator("[data-testid=global-banner]").inner_text()
        ev_label = page.locator("[data-testid=global-evidence-label]").inner_text()
        origin_txt = page.locator("[data-testid=global-data-origin]").inner_text()
        apply_cnt = page.locator("[data-metric-code=apply_cnt] [data-testid=metric-value]").inner_text()
        default_rate = page.locator("[data-metric-code=default_rate] [data-testid=metric-value]").inner_text()
        metric_cards = page.locator("[data-testid=metric-card]").count()
        views["overview"] = {
            "banner": banner[:300], "global_evidence_label": ev_label, "global_data_origin": origin_txt,
            "metric_cards": metric_cards, "apply_cnt": apply_cnt, "default_rate": default_rate,
            "quality_banner": page.locator("[data-testid=overview-quality-banner]").inner_text()[:240],
            "ratio_bars": page.locator("[data-testid=ratio-chart] .bar-row").count(),
        }
        page.screenshot(path=str(out_dir / "t8_e2e_01_overview.png"), full_page=True)
        checks["landing_200"] = landing_status == 200
        checks["overview_12_metrics"] = metric_cards == 12
        checks["overview_apply_cnt_100000"] = "100,000" in apply_cnt
        checks["overview_default_rate_8_488"] = "8.488%" in default_rate
        checks["global_labels_visible"] = (LABEL in ev_label or LABEL in banner) and ORIGIN in (origin_txt + banner)

        # ---- segments ----
        page.locator("[data-testid=tab-segments]").click()
        page.wait_for_selector("[data-testid=segment-row]", timeout=20000)
        page.wait_for_function("document.querySelectorAll('[data-testid=segment-row]').length === 18", timeout=15000)
        seg_all = page.locator("[data-testid=segment-row]").count()
        page.locator("[data-testid=segment-filter-EDUCATION]").click()
        page.wait_for_function("document.querySelectorAll('[data-testid=segment-row]').length === 5", timeout=15000)
        seg_edu = page.locator("[data-testid=segment-row]").count()
        views["segments"] = {"rows_all": seg_all, "rows_education": seg_edu,
                             "summary": page.locator("[data-testid=segment-summary]").inner_text()[:240]}
        page.screenshot(path=str(out_dir / "t8_e2e_02_segments.png"), full_page=True)
        checks["segments_18_buckets_and_filter"] = seg_all == 18 and seg_edu == 5

        # ---- reconciliation ----
        page.locator("[data-testid=tab-recon]").click()
        page.wait_for_selector("[data-testid=recon-row]", timeout=20000)
        recon_statuses = page.locator("[data-testid=recon-row]").evaluate_all(
            "els => els.map(e => e.getAttribute('data-status'))")
        views["recon"] = {"rows": len(recon_statuses), "statuses": recon_statuses,
                          "all_pass_banner": page.locator("[data-testid=recon-all-pass]").inner_text()[:200]}
        checks["recon_6_of_6_pass"] = len(recon_statuses) == 6 and all(s == "PASS" for s in recon_statuses)

        # ---- governance + lineage ----
        page.locator("[data-testid=tab-governance]").click()
        page.wait_for_selector("[data-testid=quality-row]", timeout=20000)
        page.wait_for_selector("[data-testid=lineage-row]", timeout=20000)
        quality_rows = page.locator("[data-testid=quality-row]").count()
        sec004 = page.locator("[data-testid=gov-sec004]").inner_text()
        lineage_rows = page.locator("[data-testid=lineage-row]").count()
        views["governance"] = {
            "quality_rows": quality_rows, "p0": page.locator("[data-testid=gov-p0]").inner_text(),
            "gov_sec004": sec004, "lineage_rows": lineage_rows,
            "runs_summary": page.locator("[data-testid=runs-summary]").inner_text()[:240],
            "stale_badge": page.locator("[data-testid=stale-badge]").inner_text()[:120],
        }
        page.screenshot(path=str(out_dir / "t8_e2e_03_governance.png"), full_page=True)
        checks["governance_24_rules_sec004_closed"] = quality_rows == 24 and "CLOSED" in sec004
        checks["lineage_rows_present"] = lineage_rows > 0

        # ---- HBase profile point query ----
        page.locator("[data-testid=tab-profile]").click()
        page.locator("[data-testid=profile-key-input]").fill(PROFILE_KEY)
        page.locator("[data-testid=profile-submit]").click()
        page.wait_for_selector("[data-testid=profile-fields]", timeout=20000)
        fields = page.locator("[data-testid=profile-field]").count()
        views["profile"] = {"fields": fields,
                            "rowkey": page.locator("[data-testid=profile-rowkey]").inner_text()[:160],
                            "summary": page.locator("[data-testid=profile-ok-summary]").inner_text()[:200]}
        page.screenshot(path=str(out_dir / "t8_e2e_04_profile.png"), full_page=True)
        checks["profile_21_fields"] = fields == 21

        # ---- Text2SQL positive ----
        page.locator("[data-testid=tab-text2sql]").click()
        page.locator("[data-testid=t2s-example][data-kind=positive]").first.click()
        page.wait_for_selector("[data-testid=t2s-result]", timeout=20000)
        page.wait_for_selector("[data-testid=t2s-sql]", timeout=15000)
        pos = {
            "http_status": page.locator("[data-testid=t2s-http-status]").inner_text(),
            "guard_status": page.locator("[data-testid=t2s-guard-status]").inner_text(),
            "executed": page.locator("[data-testid=t2s-executed]").inner_text(),
            "sql": page.locator("[data-testid=t2s-sql]").inner_text()[:400],
            "rows": page.locator("[data-testid=t2s-row]").count(),
            "metric_refs": page.locator("[data-testid=t2s-metric-ref]").all_inner_texts(),
            "rag_sources": page.locator("[data-testid=t2s-rag-source]").count(),
            "fallback_banner": page.locator("[data-testid=t2s-fallback-banner]").inner_text()[:240],
            "answer": page.locator("[data-testid=t2s-answer]").inner_text()[:260],
        }
        page.screenshot(path=str(out_dir / "t8_e2e_05_text2sql.png"), full_page=True)
        checks["t2s_positive_allowed"] = ("200" in pos["http_status"] and "ALLOWED" in pos["guard_status"]
                                           and pos["rows"] == 1 and len(pos["metric_refs"]) >= 1
                                           and len(pos["sql"]) > 10)
        checks["t2s_fallback_banner_visible"] = "NO_API_KEY" in pos["fallback_banner"] or "降级" in pos["fallback_banner"]

        # ---- Text2SQL guard rejection (422 prompt injection example) ----
        page.locator("[data-testid=tab-overview]").click()
        page.wait_for_selector("[data-testid=metric-card]", timeout=15000)
        page.locator("[data-testid=tab-text2sql]").click()
        page.locator("[data-testid=t2s-example][data-kind=guard]").first.click()
        page.wait_for_selector("[data-testid=t2s-blocked]", timeout=15000)
        guard = {
            "http_status": page.locator("[data-testid=t2s-http-status]").inner_text(),
            "guard_status": page.locator("[data-testid=t2s-guard-status]").inner_text(),
            "blocked_text": page.locator("[data-testid=t2s-blocked]").inner_text()[:260],
            "sql_blocks": page.locator("[data-testid=t2s-sql]").count(),
        }
        views["text2sql"] = {"positive": pos, "guard": guard}
        page.screenshot(path=str(out_dir / "t8_e2e_06_text2sql_blocked.png"), full_page=True)
        checks["t2s_guard_rejected_no_sql"] = ("422" in guard["http_status"] and "REJECT" in guard["guard_status"].upper()
                                               and guard["sql_blocks"] == 0)

        browser.close()

    # classify console errors: browser "Failed to load resource" for intentional 4xx is expected network noise
    expected_network = [e for e in console_events if "Failed to load resource" in e["text"]]
    unexpected_console = [e for e in console_events if "Failed to load resource" not in e["text"]]
    api_404_5xx = [r for r in api_responses if r["status"] >= 500]
    same_origin = all(r["url"].startswith(BASE + "/api/") for r in api_responses)
    expected_4xx = [r for r in api_responses if 400 <= r["status"] < 500]
    checks["zero_unexpected_console_error"] = len(unexpected_console) == 0
    checks["zero_page_errors"] = len(page_errors) == 0
    checks["all_api_same_origin_8081"] = same_origin and all(
        "/api/" in r["url"] and "127.0.0.1:8081" in r["url"] for r in api_responses)
    checks["no_5xx_api_responses"] = len(api_404_5xx) == 0
    checks["api_requests_present"] = len(api_responses) >= 12

    payload = {
        "evidence_version": "t8-e2e-v1",
        "generated_at": now(),
        "base_url": BASE,
        "browser_channel": browser_channel,
        "landing_status": landing_status,
        "first_screen_ms": first_screen_ms,
        "views": views,
        "console_errors": {
            "positive_and_expected_network": len(console_events),
            "expected_network_4xx": len(expected_network),
            "unexpected": len(unexpected_console),
            "unexpected_sample": unexpected_console[:10],
        },
        "page_errors": page_errors,
        "api": {
            "total": len(api_responses),
            "all_same_origin_8081": same_origin,
            "status_counts": {},
            "expected_4xx": expected_4xx,
            "5xx_count": len(api_404_5xx),
        },
        "screenshots": sorted(p.name for p in out_dir.glob("t8_e2e_*.png")),
        "checks": checks,
        "passed": all(checks.values()),
    }
    sc: dict[str, int] = {}
    for r in api_responses:
        key = f"{r['status']} {r['method']} {r['url'].split('?')[0].replace(BASE, '')}"
        sc[key] = sc.get(key, 0) + 1
    payload["api"]["status_counts"] = sc
    return payload


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=str(LOGS / "acceptance" / "t8_e2e.json"))
    args = ap.parse_args()
    try:
        payload = run_e2e()
    except Exception as exc:  # noqa: BLE001
        payload = {"evidence_version": "t8-e2e-v1", "generated_at": now(), "passed": False,
                   "error": f"{type(exc).__name__}: {exc}"}
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(payload, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    print(json.dumps({k: payload.get(k) for k in ("passed", "landing_status", "first_screen_ms", "console_errors", "page_errors", "checks", "error") if k in payload}, ensure_ascii=False))
    return 0 if payload.get("passed") else 1


if __name__ == "__main__":
    sys.exit(main())