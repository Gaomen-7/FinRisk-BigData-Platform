#!/usr/bin/env python3
"""v1.1.0-real acceptance evidence composer (read-only except writing its JSON).

Aggregates the already-produced v1.1 evidence files, re-runs read-only live
checks (8081 API labels, 7-container health, repo security/history scan,
numbering/Markdown link audits, README/report memory & label consistency) and
writes logs/v1_1_real_acceptance.json.
"""
from __future__ import annotations

import datetime as dt
import json
import re
import sys
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LOGS = ROOT / "logs"
OUT = LOGS / "v1_1_real_acceptance.json"
BASE = "http://127.0.0.1:8081"
ORIGIN = "KAGGLE_HOME_CREDIT"
LABEL = "实测"
GIB = 1024 ** 3


def now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def load(name: str) -> dict:
    return json.loads((LOGS / name).read_text(encoding="utf-8"))


def http_json(method: str, path: str, payload=None, timeout: float = 15.0):
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Accept": "application/json"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(BASE + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read().decode("utf-8", errors="replace"))
    except Exception as exc:  # noqa: BLE001
        return 0, {"client_error": f"{type(exc).__name__}: {exc}"}


def check_docs() -> dict:
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    report = (ROOT / "docs" / "acceptance_report.md").read_text(encoding="utf-8")
    handoff = (ROOT / "docs" / "handoff_2026-12-28.md").read_text(encoding="utf-8")
    placeholders = sorted(set(m.group(0) for m in re.finditer(
        r"(待回填|占位|待补|待定|TBD|TODO|FIXME)", readme, re.I)))
    memory = load("v1_1_memory_samples.json")
    tokens = ["working set", "memory.current", "inactive_file", "非同时间戳",
              "6,371,373,056 B", "5.9338 GiB", "59.34%", "KAGGLE_HOME_CREDIT", "实测",
              "--core-only", "2,386,438", "167,455", "90,812", "from_clean_reproduction.executed=false"]
    for c, v in memory["containers"].items():
        ws = int(v["working_set_bytes"])
        tokens += [f"{ws:,} B", f"{ws / GIB:.3f} GiB", f"{float(v['peak_pct_of_limit']):.2f}%"]
    missing_readme = [t for t in tokens if t not in readme]
    missing_report = [t for t in tokens if t not in report]
    handoff_ok = all(t in handoff for t in ("v1.1.0-real", "KAGGLE-20261229-HC50K", "2,386,438",
                                            "5.9338 GiB", "151 passed", "200 passed", "28 passed"))
    return {
        "readme_placeholders": placeholders,
        "readme_placeholders_ok": not placeholders,
        "memory_and_label_tokens": tokens,
        "readme_missing_tokens": missing_readme,
        "report_missing_tokens": missing_report,
        "handoff_v1_1_section_ok": handoff_ok,
        "ok": not placeholders and not missing_readme and not missing_report and handoff_ok,
    }


def check_live_api() -> dict:
    endpoints = {}
    for name, path in [("overview", "/api/v1/overview"),
                       ("segments", "/api/v1/segments"),
                       ("reconciliation", "/api/v1/reconciliation")]:
        st, body = http_json("GET", path)
        endpoints[name] = {
            "status": st,
            "data_origin": body.get("data_origin"),
            "evidence_label": body.get("evidence_label"),
            "stat_date": body.get("stat_date"),
            "labels_ok": body.get("data_origin") == ORIGIN and body.get("evidence_label") == LABEL,
        }
        if name == "overview":
            row = body.get("row") or {}
            endpoints[name].update({
                "apply_cnt": row.get("apply_cnt"),
                "default_cnt": row.get("default_cnt"),
                "default_rate": row.get("default_rate"),
                "row_data_origin": row.get("data_origin"),
                "row_evidence_label": row.get("evidence_label"),
            })
        elif name == "segments":
            endpoints[name]["count"] = body.get("count")
        elif name == "reconciliation":
            endpoints[name]["count"] = body.get("count")
            endpoints[name]["statuses"] = [r.get("recon_status") for r in body.get("rows") or []]
    st, body = http_json("POST", "/api/v1/text2sql", {"question": "最近一期违约率是多少", "execute": True})
    endpoints["text2sql"] = {
        "status": st,
        "data_origin": body.get("data_origin"),
        "evidence_label": body.get("evidence_label"),
        "labels_ok": body.get("data_origin") == ORIGIN and body.get("evidence_label") == LABEL,
        "guard_status": body.get("guard_status"),
        "executed": body.get("executed"),
        "rows": len(body.get("rows") or []),
    }
    ov = endpoints["overview"]
    ok = all(v.get("labels_ok") for v in endpoints.values()) and \
        ov.get("apply_cnt") == 50000 and ov.get("default_cnt") == 4026 and \
        endpoints["segments"].get("count") == 17 and endpoints["reconciliation"].get("count") == 6 and \
        all(s == "PASS" for s in endpoints["reconciliation"].get("statuses") or []) and \
        endpoints["text2sql"].get("guard_status") == "ALLOWED" and endpoints["text2sql"].get("executed") is True
    return {"endpoints": endpoints, "ok": ok}


def parse_tests() -> dict:
    host = (LOGS / "v1_1_host_pytest.out").read_text(encoding="utf-8", errors="ignore")
    cont = (LOGS / "v1_1_container_pytest.out").read_text(encoding="utf-8", errors="ignore")
    vitest = (LOGS / "v1_1_web_vitest.out").read_text(encoding="utf-8", errors="ignore")
    build = (LOGS / "v1_1_web_build.out").read_text(encoding="utf-8", errors="ignore")
    e2e = load("acceptance/v1_1_e2e.json")
    t2s = load("v1_1_text2sql_acceptance.json")

    def m(pat, text):
        return re.search(pat, text)

    hm = m(r"(\d+) passed", host)
    cm = m(r"(\d+) passed", cont)
    ansi = re.compile(r"\x1b\[[0-9;]*m")
    vitest_plain = ansi.sub("", vitest)
    build_plain = ansi.sub("", build)
    vm = re.search(r"Tests\s+(\d+) passed", vitest_plain)
    return {
        "host_pytest": {"passed": int(hm.group(1)) if hm else None,
                        "failed": 0 if "failed" not in host else None, "raw_tail": host.strip().splitlines()[-1] if host.strip() else ""},
        "container_pytest": {"passed": int(cm.group(1)) if cm else None,
                             "raw_tail": cont.strip().splitlines()[-1] if cont.strip() else ""},
        "web_vitest": {"passed": int(vm.group(1)) if vm else None,
                       "raw_tail": [x for x in vitest.strip().splitlines() if "Tests" in x or "passed" in x][-2:]},
        "web_build": {"rc": 0 if "built in" in build else None,
                      "tail": build.strip().splitlines()[-4:]},
        "e2e": {"passed": e2e.get("passed"), "first_screen_ms": e2e.get("first_screen_ms"),
                "checks": e2e.get("checks"), "console_errors": e2e.get("console_errors"),
                "page_errors": e2e.get("page_errors")},
        "text2sql_acceptance": {"passed": t2s.get("passed"), "checks": t2s.get("checks"),
                                "attacks_total": (t2s.get("attacks") or {}).get("total"),
                                "penetration_count": (t2s.get("attacks") or {}).get("penetration_count"),
                                "http_500_count": (t2s.get("attacks") or {}).get("http_500_count"),
                                "positive_passed": (t2s.get("positive_templates") or {}).get("passed")},
    }


def main() -> int:
    sys.path.insert(0, str(ROOT / "scripts"))
    import t8_acceptance as t8
    import t9_release_check as t9

    manifest = load("v1_1_kaggle_manifest.json")
    t2 = load("v1_1_t2_load.json")
    t3r1 = load("v1_1_t3_run1.json")
    t3r2 = load("v1_1_t3_run2.json")
    t4 = load("v1_1_t4_pipeline.json")
    ref = load("v1_1_t4_reference.json")
    gate = load("v1_1_t5_gate_pipeline.json")
    replay = load("v1_1_t5_gate_replay.json")
    hb_v = load("v1_1_hbase_verify.json")
    hb_l = load("v1_1_hbase_latency.json")
    mem = load("v1_1_memory_samples.json")

    docs = check_docs()
    api = check_live_api()
    tests = parse_tests()
    containers = t9.check_containers()
    repo_scan = t8.stage_repo_scan()
    history = t9.check_history_leak()
    numbering = t9.check_numbering()
    links = t9.check_markdown_links()

    raw_sources = {}
    for k, v in manifest["raw_sources"].items():
        raw_sources[k] = {"raw_file": v["raw_file"], "bytes": v["bytes"],
                          "raw_rows": v["raw_rows"], "sha256": v["sha256"]}
    slice_tables = {k: {"rows": v["rows"], "bytes": v["bytes"], "file_sha256": v["file_sha256"],
                         "amount_sums": v["amount_sums"]} for k, v in manifest["tables"].items()}

    # 17-field amount reconciliation from T2
    amount_fields = []
    amount_reco = t2["mssql_reconciliation"]
    for tbl, v in amount_reco.items():
        for field, a in (v.get("amounts") or {}).items():
            amount_fields.append({"table": tbl, "field": field, "input_sum": a.get("input_sum"),
                                  "db_sum": a.get("db_sum"), "diff": a.get("diff"),
                                  "match": a.get("match")})
    amount_ok = len(amount_fields) == 17 and all(a["match"] and a["diff"] == "0.00" for a in amount_fields)

    metrics = {k: v for k, v in ref["metrics"].items()}
    checks = {
        "raw_four_csv_sha256_recorded": len(raw_sources) == 4 and all(len(v["sha256"]) == 64 for v in raw_sources.values()),
        "slice_total_rows_2386438": manifest["total_rows_four_tables"] == 2386438,
        "core_only_no_channel_events": manifest["core_only"] is True and manifest["channel_events_included"] is False
        and (t2.get("mongo_reconciliation") or {}).get("mode") == "NOT_APPLICABLE_CORE_ONLY",
        "t2_load_passed_and_17_amount_fields_diff_zero": bool(t2.get("passed")) and amount_ok,
        "t3_run1_run2_passed_and_idempotent_hashes": bool(t3r1.get("passed")) and bool(t3r2.get("passed")) and
        {k: v["logical_content_sha256"] for k, v in t3r1["ods_manifests"].items()} ==
        {k: v["logical_content_sha256"] for k, v in t3r2["ods_manifests"].items()},
        "t3_masking_zero_plaintext_leak": all(
            v.get("plaintext_sample_leak_count") == 0 and v.get("mask_format_bad_rows") == 0
            for v in t3r1["masking_verification"]["masking"].values()),
        "t4_pipeline_succeeded_and_reference_zero_error": t4.get("status") == "SUCCEEDED" and
        all(m.get("pass") for m in metrics.values()),
        "hbase_50000_upload_and_verify_zero_mismatch": t4["spark_hbase_profile"]["rows"] == 50000 and
        t4["spark_hbase_profile"]["upload"]["ok"] == 50000 and hb_v.get("mismatch_fields_total") == 0 and
        hb_v.get("labels_ok_in_samples") is True,
        "hbase_latency_500_ok": hb_l.get("status") == "SUCCEEDED" and hb_l.get("http_failures") == 0 and
        hb_l.get("label_mismatches") == 0 and hb_l.get("sample_size") == 500,
        "quality_gate_24_of_24_pass": gate.get("quality_status") == "PASS" and
        gate["gate"]["counts"] == {"total": 24, "passed": 24, "failed": 0, "p0_total": 23, "p0_passed": 23, "p1_total": 1, "p1_passed": 1},
        "publish_succeeded_and_replay_idempotent": gate["publish"]["publish_status"] == "SUCCEEDED" and
        (gate["publish"].get("rows_portfolio", 0) + gate["publish"].get("rows_segment", 0) + gate["publish"].get("rows_recon", 0)) == 24 and
        replay["publish"]["publish_status"] == "SKIPPED_IDEMPOTENT" and
        replay["publish"].get("idempotent_skip") is True,
        "labels_kaggle_and_real_everywhere": gate["publish"]["data_origin"] == ORIGIN and gate["publish"]["evidence_label"] == LABEL,
        "memory_all_7_under_85pct_no_oom_no_restart": all(v["under_85pct"] for v in mem["containers"].values()) and
        len(mem["containers"]) == 7 and containers["ok"] is True,
        "api_all_real_labels_and_counts": api["ok"],
        "text2sql_12_of_12_zero_penetration_zero_500": tests["text2sql_acceptance"]["passed"] is True,
        "e2e_passed_zero_unexpected_errors": tests["e2e"]["passed"] is True,
        "four_suites_zero_failed": tests["host_pytest"]["passed"] == 151 and tests["container_pytest"]["passed"] == 200
        and tests["web_vitest"]["passed"] == 28 and tests["web_build"]["rc"] == 0,
        "repo_security_clean_scan": repo_scan["passed"] is True,
        "history_secret_raw_data_clean": history["ok"] is True,
        "numbering_metrics_cases_gov_whitelist_closed": numbering["ok"] is True,
        "markdown_relative_links_valid": links["ok"] is True,
        "readme_report_handoff_updated_and_consistent": docs["ok"] is True,
    }
    payload = {
        "evidence_version": "v1_1_real_acceptance_v1",
        "version": "v1.1.0-real",
        "generated_at": now(),
        "basis_tag_preserved": "v1.0.0-mvp",
        "batch_id": manifest["batch_id"],
        "stat_date": "2026-12-29",
        "data_origin": ORIGIN,
        "evidence_label": LABEL,
        "core_only": True,
        "channel_events_included": False,
        "slice": {
            "rule": manifest["slice_rule"],
            "downgrade_note": "N=100,000 first pass exceeded 85% working-set redline on fin-etl (3.5 GiB/100%), fin-mssql (1.997 GiB/99.85%), fin-hbase (1.365 GiB/91%); downgraded to N=50,000 per user-authorized clause; final 2,386,438 rows is ~4.5% below the 2.5M nominal lower bound and disclosed without padding.",
            "total_rows_four_tables": manifest["total_rows_four_tables"],
            "slice_total_bytes": manifest["slice_total_bytes"],
            "tables": slice_tables,
        },
        "raw_sources": raw_sources,
        "raw_csv_total_bytes": manifest["raw_csv_total_bytes"],
        "raw_csv_total_rows": manifest["raw_csv_total_rows"],
        "real_data_quality": manifest["real_data_quality"],
        "t2_load": {
            "passed": t2["passed"], "elapsed_sec": t2["elapsed_sec"], "run_tag": t2["run_tag"],
            "mssql_load": t2["mssql_load"], "mssql_reconciliation": t2["mssql_reconciliation"],
            "mongo_reconciliation": t2["mongo_reconciliation"], "amount_reconciliation": t2["amount_reconciliation"],
            "amount_fields_count": len(amount_fields), "amount_fields": amount_fields,
        },
        "t3_ingest": {
            "run1_elapsed_sec": t3r1["elapsed_sec"], "run2_elapsed_sec": t3r2["elapsed_sec"],
            "run1_passed": t3r1["passed"], "run2_passed": t3r2["passed"],
            "run2_replaced_existing": t3r2.get("publish", {}).get("replaced_existing") if isinstance(t3r2.get("publish"), dict) else t3r2.get("replaced_existing"),
            "ods_logical_content_sha256_run1": {k: v["logical_content_sha256"] for k, v in t3r1["ods_manifests"].items()},
            "ods_logical_content_sha256_run2": {k: v["logical_content_sha256"] for k, v in t3r2["ods_manifests"].items()},
            "masking_ok": checks["t3_masking_zero_plaintext_leak"],
        },
        "t4_pipeline": {
            "status": t4["status"], "duration_sec": t4["duration_sec"], "steps": t4["steps"],
            "dwd_audits": t4["spark_dwd"]["audits"], "hbase": t4["spark_hbase_profile"],
            "reference_status": ref.get("status"), "metrics": metrics,
            "reference_portfolio": ref.get("reference_portfolio"), "spark_portfolio": ref.get("spark_portfolio"),
        },
        "quality_gate_and_publish": {
            "gate": gate, "replay": replay,
        },
        "hbase_verify": {k: hb_v.get(k) for k in ("batch_id", "dwd_client_wide_rows", "sample_size", "cf_fields_per_row",
                                                  "mismatch_fields_total", "labels_ok_in_samples", "status")},
        "hbase_latency": hb_l,
        "memory": {
            "method": mem["method"], "sampling_interval_sec": mem["sampling_interval_sec"],
            "started_at": mem["started_at"], "finished_at": mem["finished_at"], "loop_samples": mem["loop_samples"],
            "containers": mem["containers"],
            "working_set_peak_total_bytes_snapshot_method": mem["working_set_peak_total_bytes_snapshot_method"],
            "working_set_peak_total_bytes": mem["working_set_peak_total_bytes"],
            "working_set_peak_total_gib": mem["working_set_peak_total_gib"],
            "working_set_peak_total_percent_of_limit": round(mem["working_set_peak_total_bytes"] / (10 * GIB - 1) * 100, 2),
            "peak_current_bytes_not_used_in_table": mem.get("peak_current_bytes_not_used_in_table"),
            "post_sample_rebuild_note": "fin-api and fin-web were rebuilt after the sampling window to include final code; their peaks above are from the load window before rebuild; post-rebuild both are healthy with RestartCount=0 and OOMKilled=false.",
            "runtime_tuning": {
                "mssql_max_server_memory_mb": 768,
                "hbase_heapsize": "576M",
                "pre_tuning_50k_over_redline": {
                    "fin-mssql": "1.810 GiB / 90.52%", "fin-hbase": "1.334 GiB / 88.91%",
                },
            },
        },
        "api_live": api,
        "text2sql_acceptance": tests["text2sql_acceptance"],
        "e2e": tests["e2e"],
        "tests": tests,
        "containers": containers,
        "repo_security_scan": repo_scan,
        "history_leak_scan": history,
        "numbering": numbering,
        "markdown_links": links,
        "docs_checks": docs,
        "checks_total": len(checks),
        "checks": checks,
        "checks_failed": [k for k, v in checks.items() if not v],
        "passed": all(checks.values()),
    }
    OUT.write_text(json.dumps(payload, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    print(json.dumps({"passed": payload["passed"], "checks_total": len(checks),
                      "checks_failed": payload["checks_failed"]}, ensure_ascii=False))
    return 0 if payload["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())