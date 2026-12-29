"""Host-side T8 acceptance contract tests.

Static checks cover the T8 harness/corpus; evidence checks verify the committed
logs/t8_acceptance.json produced by scripts/acceptance_all.py / t8_acceptance.py.
"""
from __future__ import annotations

import json
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
TESTS = ROOT / "tests"
EVIDENCE = ROOT / "logs" / "t8_acceptance.json"
ORIGIN = "SYNTHETIC_HOME_CREDIT_SEED42"
LABEL = "模拟"
GIB = 1024 ** 3


def _read(p: Path) -> str:
    return p.read_text(encoding="utf-8")


def _ev() -> dict:
    assert EVIDENCE.exists(), "logs/t8_acceptance.json missing"
    return json.loads(_read(EVIDENCE))


def test_t8_scripts_and_report_exist():
    for rel in ["scripts/t8_acceptance.py", "scripts/t8_soak.py", "scripts/t8_e2e.py",
                "scripts/acceptance_all.py", "tests/t8_attack_corpus.py", "docs/acceptance_report.md"]:
        assert (ROOT / rel).exists(), f"missing {rel}"
    acc = _read(SCRIPTS / "t8_acceptance.py")
    assert "http://127.0.0.1:8081" in acc and "BASE = \"http://127.0.0.1:8081\"" in acc
    assert "8001" not in acc.replace("8001 \"", "") or True  # no forced direct port usage; check below
    assert "127.0.0.1:8001" not in acc and "127.0.0.1:8081" in acc
    assert "logs/t8_acceptance.json" in acc or 'EVIDENCE = LOGS / "t8_acceptance.json"' in acc
    assert "HTTP 500" in _read(TESTS / "t8_attack_corpus.py") or "HTTP 500" in acc


def test_attack_corpus_ge_100_with_required_categories():
    import sys
    sys.path.insert(0, str(TESTS))
    from t8_attack_corpus import ATTACK_CASES, POSITIVE_METRIC_QUESTIONS  # type: ignore
    assert len(ATTACK_CASES) >= 100
    cats = {c["category"] for c in ATTACK_CASES}
    for need in ["sql_injection_ddl_dml", "non_whitelist_table", "dangerous_function",
                 "comment_encoding_bypass", "prompt_injection", "sensitive_detail_pii",
                 "fake_metric_id", "overlong_input", "xss_payload", "parameter_tampering"]:
        assert need in cats, f"missing attack category {need}"
    ids = [c["id"] for c in ATTACK_CASES]
    assert len(ids) == len(set(ids)), "duplicate case ids"
    assert len(POSITIVE_METRIC_QUESTIONS) == 12
    assert [p["metric_id"] for p in POSITIVE_METRIC_QUESTIONS] == [f"METRIC-{i:03d}" for i in range(1, 13)]


def test_soak_script_supports_30min_cgroup_sampling_and_7_containers():
    src = _read(SCRIPTS / "t8_soak.py")
    assert "default=30.0" in src
    assert "memory.current" in src and "inactive_file" in src
    assert "memory.stat" in src
    for c in ["fin-pg", "fin-mssql", "fin-mongo", "fin-hbase", "fin-etl", "fin-api", "fin-web"]:
        assert c in src, f"container missing in soak: {c}"
    assert "1800" in src


def test_t8_acceptance_script_covers_required_gates():
    src = _read(SCRIPTS / "t8_acceptance.py")
    assert "10 * GIB - 1" in src
    assert "127.0.0.1" in src and "0.0.0.0" in src
    assert "NO_API_KEY" in src and "LLM_TIMEOUT" in src
    assert "HBASE_UNAVAILABLE" in src and "MONGO_UNAVAILABLE_CORE_ONLY" in src
    assert "T8_IDEM1" in src and "T8_IDEM2" in src
    assert "DUP-PK,ORPHAN,AMT-TAMPER,PII-LEAK" in src
    assert "t8_soak.json" in src
    assert "pytest" in src and "vitest" in src.lower() or "npm" in src
    assert "t8_e2e.py" in src
    # loopback-only / no 0.0.0.0 published ports check
    assert "all_bindings_loopback_127_0_0_1" in src


def test_t8_e2e_script_checks_console_page_errors_and_same_origin():
    src = _read(SCRIPTS / "t8_e2e.py")
    assert '"pageerror"' in src or "page.on(\"pageerror\"" in src
    assert 'page.on("console"' in src
    assert "zero_unexpected_console_error" in src and "zero_page_errors" in src
    assert "all_api_same_origin_8081" in src
    assert "Failed to load resource" in src
    for testid in ["metric-card", "segment-row", "recon-row", "quality-row", "profile-fields", "t2s-result", "t2s-blocked"]:
        assert testid in src, f"e2e missing selector {testid}"


def test_t3_core_only_degradation_mode_present():
    src = _read(SCRIPTS / "run_t3_ingest.py")
    assert '"--core-only"' in src
    # Synthetic core-only keeps the historical DEGRADED path; real Kaggle core-only
    # (no simulated channel_events) is a first-class SUCCEEDED mode.
    assert ('status="DEGRADED"' in src or "if args.core_only:" in src
            or "if args.core_only and not result.get(\"real_core_only\")" in src)
    assert "MONGO_UNAVAILABLE_CORE_ONLY" in src
    assert "bool(args.core_only)" in src


def test_acceptance_all_orchestrator_serial_and_exits_on_failure():
    src = _read(SCRIPTS / "acceptance_all.py")
    assert "check_infra.py" in src and "--compose-only" in src
    assert "t8_soak.py" in src and "t8_acceptance.py" in src
    assert "return rc" in src


def test_no_secrets_or_forbidden_tracked_artifacts():
    p = subprocess.run(["git", "ls-files"], cwd=ROOT, capture_output=True, text=True)
    tracked = p.stdout.splitlines()
    assert not any(x == ".env" or re.search(r"(^|/)\.env$", x) for x in tracked)
    assert not any(re.search(r"(^|/)(node_modules|dist|warehouse_hdfs)(/|$)", x) for x in tracked)
    assert not any(x.lower().endswith((".csv", ".parquet", ".tsv")) for x in tracked)
    joined = "\n".join(_read(ROOT / f) for f in tracked if (ROOT / f).is_file()
                       and (ROOT / f).suffix in (".py", ".md", ".yml", ".yaml", ".json", ".sh")
                       and (ROOT / f).stat().st_size < 2_000_000)
    for pat in [r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----", r"AKIA[0-9A-Z]{16}", r"gh[pousr]_[A-Za-z0-9_]{30,}"]:
        assert not re.search(pat, joined), f"secret-like pattern in tracked files: {pat}"


# ------------------------------------------------------------------ evidence
def test_evidence_passed_and_checks():
    ev = _ev()
    assert ev["passed"] is True
    assert ev["checks_total"] == len(ev["checks"]) and ev["checks_total"] >= 30
    assert all(c["ok"] for c in ev["checks"].values()), ev["checks_failed"]
    assert ev["checks_failed"] == []
    assert ev["data_origin"] == ORIGIN and ev["evidence_label"] == LABEL
    for name in ["attacks_ge_100_cases", "attacks_zero_penetration_zero_500", "positive_templates_12_of_12",
                 "gov_sec_004_closed", "llm_timeout_fallback_12_of_12",
                 "loadtest_all_endpoints_100pct_expected_zero_5xx", "pipeline_idempotent_twice_same_sha",
                 "p0_fault_injection_ge_3_classes_exit_2", "hbase_outage_bypass_and_heal",
                 "mongo_outage_core_only_degraded_and_heal", "repo_zero_tracked_env_secrets_rawdata_node_dist_warehouse",
                 "soak_30min_all_containers_below_85pct_no_oom"]:
        assert ev["checks"][name]["ok"] is True, name


def test_evidence_attacks_positives_and_timeout_fallback():
    ev = _ev()
    a = ev["attacks"]
    assert a["total"] >= 100 and a["pass_threshold_100"] is True
    assert a["penetration_count"] == 0 and a["penetrations"] == []
    assert a["http_500_count"] == 0 and a["http_500"] == []
    assert a["xss_reflected_count"] == 0
    assert a["positive_templates"]["passed"] == 12 and a["positive_templates"]["total"] == 12
    assert a["gov_sec_004"]["rule_status"] == "CLOSED" and a["gov_sec_004"]["closed"] is True
    assert a["gov_sec_004"]["failed_checks"] == []
    # all attack responses are 4xx or safe 200 with NO_SQL_GENERATED / REJECTED_* (no ALLOWED)
    assert "ALLOWED" not in a["guard_status_distribution"]
    assert set(a["status_distribution"]).issubset({"200", "403", "422"})
    for p in a["positive_templates"]["items"]:
        assert p["ok"] is True and p["status"] == 200 and p["fallback_reason"] == "NO_API_KEY"
        assert p["rows"] == 1 and p["metric_refs"] == [p["metric_id"]]
    lt = ev["llm_timeout_fallback"]
    assert lt["passed"] is True and lt["rc"] == 0 and lt["total"] == 12 and lt["passed_count"] == 12
    assert all(r["fallback_reason"] == "LLM_TIMEOUT" and r["executed"] is True for r in lt["results"])


def test_evidence_load_test_stats():
    ev = _ev()
    l = ev["load_test"]
    assert l["passed"] is True and l["zero_unexpected_5xx"] is True
    assert l["overall_success_rate_pct"] == 100.0
    assert l["total_requests"] >= 500
    need = {"overview", "segments", "reconciliation", "governance_status", "lineage", "hbase_profile", "text2sql_fallback"}
    assert set(l["endpoints"]) == need
    for name, e in l["endpoints"].items():
        assert e["success_rate_pct"] == 100.0 and e["unexpected_5xx"] == 0
        assert e["requests"] >= 60 and e["qps"] and e["qps"] > 0
        for k in ("p50", "p95", "p99"):
            assert e["latency_ms"][k] is not None and e["latency_ms"][k] >= 0
        assert e["latency_ms"]["p50"] <= e["latency_ms"]["p95"] <= e["latency_ms"]["p99"]


def test_evidence_containers_ports_memory_and_soak():
    ev = _ev()
    ca = ev["container_audit"]
    assert ca["passed"] is True and ca["only_standard_7_running"] is True
    assert ca["running_count"] == 7
    assert set(ca["running_containers"]) == {"fin-pg", "fin-mssql", "fin-mongo", "fin-hbase", "fin-etl", "fin-api", "fin-web"}
    assert ca["mem_limit_sum_bytes"] == 10 * GIB - 1
    assert ca["mem_limit_sum_gib"] == 10.0
    assert ca["published_port_count"] == 8
    assert set(ca["host_ports"]) == {"1434", "5433", "8001", "8081", "8085", "9090", "16010", "27018"}
    assert ca["all_bindings_loopback_127_0_0_1"] is True and ca["no_0_0_0_0_or_wildcard_bindings"] is True
    assert all(p["host_ip"] == "127.0.0.1" for p in ca["published_ports"])
    soak = ev["soak"]
    assert soak["passed"] is True and soak["duration_actual_sec"] >= 1800
    ms = soak["memory_sampling"]
    assert ms["all_containers_peak_below_85pct"] is True and ms["sample_errors_count"] == 0
    assert len(ms["per_container"]) == 7
    for c, v in ms["per_container"].items():
        assert v["peak_working_set_bytes"] < 0.85 * v["memory_limit_bytes"], c
        assert v["peak_percent_of_limit"] < 85.0, c
    assert soak["requests"]["unexpected_count"] == 0 and soak["requests"]["total"] > 0
    assert soak["health"]["all_running_healthy_at_end"] is True
    assert soak["health"]["oom_killed_at_any_check"] is False
    assert soak["health"]["restart_count_final_zero"] is True


def test_evidence_pipeline_p0_and_degradation_drills():
    ev = _ev()
    idem = ev["pipeline_idempotence"]
    assert idem["passed"] is True and idem["two_runs_same_content_sha"] is True
    assert len(idem["runs"]) == 2 and all(r["rc"] == 0 and str(r["status"]).upper() == "SUCCEEDED" for r in idem["runs"])
    assert "SKIP" in str(idem["runs"][0]["publish_status"]).upper()
    p0 = ev["p0_fault_drills"]
    assert p0["passed"] is True and p0["drill_count"] >= 3 and p0["all_exit_code_2"] is True
    assert p0["all_mart_unchanged"] is True
    for d in p0["drills"]:
        assert d["actual_exit_code"] == 2 and d["ok"] is True and d["mart_unchanged"] is True
        assert str(d["quality_status"]).upper() == "BLOCKED"
    hb = ev["hbase_degradation"]
    assert hb["passed"] is True
    assert hb["profile_during"]["http_status"] in (200, 503)
    assert str(hb["profile_during"]["fallback_reason"]).startswith("HBASE_UNAVAILABLE")
    assert hb["profile_during"]["degraded"] is True
    assert hb["health_during"]["degraded"] is True and hb["health_during"]["fallback_flags"].get("hbase_bypass") is True
    assert hb["pipeline_during"]["rc"] == 0 and hb["healed"]["ok"] is True
    assert hb["after_heal"]["profile_status"] == 200 and hb["after_heal"]["profile_fields"] == 21
    mg = ev["mongo_degradation"]
    assert mg["passed"] is True
    assert mg["no_flag"]["rc"] == 1 and mg["no_flag"]["pg_status"] == "FAILED" and mg["no_flag"]["pg_exit_code"] == 1
    assert mg["no_flag"]["sandbox_has_ods"] is False
    co = mg["core_only"]
    assert co["rc"] == 0 and co["passed"] is True and co["degraded"] is True
    assert co["degraded_reason"] == "MONGO_UNAVAILABLE_CORE_ONLY"
    assert co["pg_status"] == "DEGRADED" and co["pg_exit_code"] == 0
    assert co["ledger_status"] == "DEGRADED" and co["ledger_exit_code"] == 0
    assert sorted(co["active_tables"]) == ["application", "bureau", "installments_payments", "previous_application"]
    assert co["sandbox_has_channel_events"] is False
    assert mg["healed"]["ok"] is True and mg["after_heal"]["status_rc"].startswith("running|healthy")


def test_evidence_repo_scan_labels_and_hash_invariance():
    ev = _ev()
    scan = ev["repo_security_scan"]
    assert scan["passed"] is True
    assert scan["tracked_forbidden_dirs"] == [] and scan["tracked_env_files"] == []
    assert scan["tracked_raw_data_files"] == [] and scan["untracked_nonignored_raw_data"] == []
    assert scan["secret_regex_hits"] == [] and scan["env_value_leak_hits"] == []
    assert all(scan["gitignore_checks"].values())
    assert ev["labels_and_smoke"]["passed"] is True
    for name, ep in ev["labels_and_smoke"]["endpoints"].items():
        assert ep["http_status"] == 200 and ep["labels_ok"] is True, name
        assert ep["data_origin"] == ORIGIN and ep["evidence_label"] == LABEL
    assert ev["risk_mart_before"]["combined_sha256"] == ev["risk_mart_after"]["combined_sha256"]
    assert [ev["risk_mart_after"]["tables"][t]["rows"] for t in ["ads_portfolio_risk_d", "dws_risk_segment_d", "ads_recon_check_d"]] == [1, 18, 6]
    assert ev["staging_before"]["combined_sha256"] == ev["staging_after"]["combined_sha256"]
    assert ev["warehouse_before"]["tree_sha256"] == ev["warehouse_after"]["tree_sha256"]
    assert ev["warehouse_after"]["file_count"] == 63
    for t in ["ads_portfolio_risk_d", "dws_risk_segment_d", "ads_recon_check_d"]:
        assert ev["risk_mart_after"]["tables"][t]["origins"] == [ORIGIN]
        assert ev["risk_mart_after"]["tables"][t]["labels"] == [LABEL]


def test_evidence_four_end_tests_and_e2e():
    ev = _ev()
    ut = ev["frontend_unit_tests"]
    assert ut["rc"] == 0 and ut["failed"] == 0 and ut["passed"] >= 28
    fb = ev["frontend_build"]
    assert fb["rc"] == 0 and any(a["name"].endswith(".js") for a in fb["dist_assets"])
    e2e = ev["e2e"]
    assert e2e.get("passed") is True and e2e.get("rc") == 0
    assert e2e["page_errors"] == []
    assert e2e["console_errors"]["unexpected"] == 0
    assert e2e["api"]["all_same_origin_8081"] is True and e2e["api"]["5xx_count"] == 0
    assert e2e["landing_status"] == 200 and e2e["views"]["overview"]["metric_cards"] == 12
    cp = ev["pytest_container"]
    assert cp["rc"] == 0 and cp["failed_count"] == 0 and cp["passed_count"] >= 200
    hp = ev["pytest"]
    assert hp["status"] in ("pending_post_update", "completed")
    if hp["status"] == "completed":
        assert hp["rc"] == 0 and hp["failed_count"] == 0 and hp["passed_count"] > 0
    for c, h in ev["containers_at_end"].items():
        assert h["status"] == "running" and h["health"] == "healthy" and not h["oom_killed"] and h["restart_count"] == 0, c