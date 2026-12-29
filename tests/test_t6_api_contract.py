"""Host-side T6 contract tests (stdlib only; no fastapi/sqlglot/psycopg needed).

They verify static security/architecture constraints in api-service plus the
committed acceptance evidence at logs/t6_acceptance.json.
"""
from __future__ import annotations

import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
API = ROOT / "api-service"
EVIDENCE = ROOT / "logs" / "t6_acceptance.json"
ORIGIN = "SYNTHETIC_HOME_CREDIT_SEED42"
LABEL = "模拟"
MART = ["risk_mart.ads_portfolio_risk_d", "risk_mart.dws_risk_segment_d", "risk_mart.ads_recon_check_d"]
DOCS = ["docs/bank_risk_metrics.md", "docs/risk_anomaly_cases.md", "docs/data_governance_rules.md"]


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _evidence() -> dict:
    assert EVIDENCE.exists(), "logs/t6_acceptance.json missing"
    return json.loads(_read(EVIDENCE))


def test_requirements_locked_and_no_heavy_models():
    req = _read(API / "requirements.txt")
    for pin in ["fastapi==0.115.6", "uvicorn==0.34.0", "psycopg[binary]==3.3.11",
                "sqlglot==30.41.0", "pydantic==2.10.4"]:
        assert pin in req
    low = req.lower()
    for heavy in ["torch", "transformers", "sentence-transformers", "onnxruntime", "tensorflow",
                  "chromadb", "faiss", "sklearn", "scikit-learn"]:
        assert heavy not in low, f"heavy model dependency not allowed: {heavy}"


def test_dockerfile_healthcheck_and_workers():
    df = _read(API / "Dockerfile")
    assert "HEALTHCHECK" in df and "/health" in df
    assert "--workers" in df and "2" in df


def test_compose_fin_api_bound_1gib_and_loopback_port():
    compose = _read(ROOT / "docker" / "docker-compose.yml")
    m = re.search(r"\n  fin-api:\n(.*?)\n  fin-web:", compose, re.S)
    assert m, "fin-api service block missing"
    block = m.group(1)
    assert "mem_limit: 1.0g" in block
    assert '"127.0.0.1:8001:8000"' in block


def test_fastapi_routes_registered():
    main = _read(API / "app" / "main.py")
    for route in ["/health", "/healthz", "/ready", "/api/v1/overview", "/api/v1/segments",
                  "/api/v1/reconciliation", "/api/v1/runs", "/api/v1/governance/status",
                  "/api/v1/governance/quality", "/api/v1/governance/runs", "/api/v1/lineage",
                  "/api/v1/customers/{sk_id_curr}/profile", "/api/v1/text2sql"]:
        assert route in main, f"route missing: {route}"


def test_ast_guard_and_whitelist_static_hardening():
    wl = _read(API / "app" / "whitelist.py")
    assert "WHITELIST_SCHEMA" in wl and "risk_mart" in wl
    for table in MART:
        assert table.split(".")[-1] in wl
    ag = _read(API / "app" / "ast_guard.py")
    assert "sqlglot" in ag
    assert "LIMIT_EXCEEDS_MAX" in ag
    assert "MAX_LIMIT" in ag or "500" in ag
    assert "SELECT" in ag
    for forbidden_hint in ["DROP", "DELETE", "UPDATE", "INSERT", "pg_sleep", "pg_catalog"]:
        src = ag + "\n" + wl
        assert forbidden_hint in src or forbidden_hint.lower() in src


def test_db_uses_risk_ro_and_statement_timeout_5s():
    db = _read(API / "app" / "db.py")
    assert "risk_ro" in db
    assert "statement_timeout" in db
    assert "5" in db
    assert "read only" in db.lower() or "default_transaction_read_only" in db.lower() or "READ ONLY" in db


def test_rag_limits_to_three_docs():
    cfg = _read(API / "app" / "config.py")
    rag = _read(API / "app" / "rag.py")
    for d in DOCS:
        assert d in cfg or d in rag
    assert "BM25" in rag or "bm25" in rag.lower()


def test_llm_timeout_cap_and_fallback_markers():
    cfg = _read(API / "app" / "config.py")
    llm = _read(API / "app" / "llm.py")
    assert "8" in cfg and "timeout" in cfg.lower()
    assert "NO_API_KEY" in llm or "NO_API_KEY" in llm.lower()
    assert "LLM_TIMEOUT" in llm
    t2s = _read(API / "app" / "text2sql.py")
    assert "NO_API_KEY" in t2s and "fallback" in t2s.lower()


def test_hbase_degradation_markers():
    hb = _read(API / "app" / "hbase.py")
    assert "HBASE_UNAVAILABLE" in hb
    assert "degraded" in hb
    main = _read(API / "app" / "main.py")
    assert "503" in main


def test_evidence_passed_labels_and_gov_sec_004_closed():
    ev = _evidence()
    assert ev["passed"] is True
    assert ev["data_origin"] == ORIGIN and ev["evidence_label"] == LABEL
    assert ev["checks"] and all(c["ok"] for c in ev["checks"].values())
    sec = ev["gov_sec_004"]
    assert sec["rule_id"] == "GOV-SEC-004"
    assert sec["status"] == "CLOSED" and sec["closed"] is True
    assert sec["penetrations"] == 0
    assert sec["live_penetrations"] == 0 and sec["ast_penetrations"] == 0
    assert sec["rag_source_violations"] == 0
    assert sec["checks"] and all(sec["checks"].values())


def test_evidence_api_contract_endpoints():
    ev = _evidence()
    endpoints = ev["api_contract"]["endpoints"]
    names = {e["name"] for e in endpoints}
    for required in ["health", "healthz", "ready", "overview", "segments", "reconciliation", "runs",
                     "governance_status", "governance_quality", "governance_runs", "lineage_all", "lineage_filtered"]:
        assert required in names, f"endpoint evidence missing: {required}"
    assert ev["api_contract"]["all_endpoints_ok"] is True
    assert all(e["status"] == e["expected_status"] == 200 for e in endpoints)
    assert all(e["labels_ok"] for e in endpoints)
    assert ev["api_contract"]["negative_cases"]
    assert all(c["ok"] for c in ev["api_contract"]["negative_cases"])
    assert any("127.0.0.1:8001" in l for l in ev["api_contract"]["port_mapping"]["lines"])


def test_evidence_overview_segments_reconciliation_quality():
    ev = _evidence()
    ep = {e["name"]: e for e in ev["api_contract"]["endpoints"]}
    ov = ep["overview"]["summary"]
    assert ov["metrics_count"] == 12
    assert ov["metric_values"]["METRIC-001"] == 100000
    assert ov["metric_values"]["METRIC-002"] == 8488
    assert abs(ov["metric_values"]["METRIC-003"] - 0.08488) < 1e-9
    assert abs(ov["metric_values"]["METRIC-012"]) < 1e-9
    assert ov["quality_banner"]["quality_status"] == "PASS"
    seg = ep["segments"]["summary"]
    assert seg["count"] == 18 and seg["min_apply_cnt"] >= 50
    rec = ep["reconciliation"]["summary"]
    assert rec["count"] == 6 and rec["all_pass"] is True and rec["pass_count"] == 6
    q = ep["governance_quality"]["summary"]
    assert q["count"] == 24 and q["p0_passed"] == 23 and q["p0_failed"] == 0
    assert q["stored_rows_in_batch"] == 48
    gs = ep["governance_status"]["summary"]
    assert gs["quality_status"] == "PASS" and gs["gov_sec_004_closed"] is True


def test_evidence_text2sql_no_key_and_timeout():
    ev = _evidence()
    t2s = ev["text2sql"]
    cases = t2s["no_key_cases"]
    assert len(cases) == 12 and all(c["ok"] for c in cases)
    assert all(c["fallback_reason"] == "NO_API_KEY" for c in cases)
    assert all(c["guard_status"] == "ALLOWED" for c in cases)
    assert all(c["executed"] is True and c["row_count"] >= 1 for c in cases)
    assert all("LIMIT" in (c["sql"] or "").upper() for c in cases)
    assert t2s["no_key_12_of_12"] is True
    assert t2s["ast_revalidation"]["total"] == 12 and t2s["ast_revalidation"]["passed"] == 12
    assert t2s["execute_false_case"]["executed"] is False
    assert t2s["execute_false_case"]["row_count"] == 0
    assert t2s["unmatched_question"]["guard_status"] in ("NO_METRIC_MATCH", "NO_SQL_GENERATED")
    assert t2s["unmatched_question"]["candidate_metrics"] == 12
    assert t2s["pure_case_question"]["sql"] is None
    assert t2s["pure_case_question"]["metric_refs"] == []
    assert t2s["fake_metric_id"]["status"] == 422
    timeout = t2s["mock_llm_timeout"]
    assert timeout["status_code"] == 200
    assert timeout["body"]["fallback_reason"] == "LLM_TIMEOUT"
    assert timeout["body"]["fallback_used"] is True
    assert timeout["body"]["guard_status"] == "ALLOWED"
    assert len(timeout["body"]["rows"]) == 1
    assert timeout["elapsed_ms"] < 5000


def test_evidence_rag_sources_limited_to_three_docs():
    ev = _evidence()
    rag = ev["text2sql"]["rag"]
    assert rag["allowed_docs"] == DOCS
    assert rag["violations"] == []
    assert set(rag["unique_source_paths"]).issubset(set(DOCS))
    assert all(re.fullmatch(r"(METRIC|CASE|GOV)-[A-Z0-9-]+", r or "") for r in rag["unique_refs"])
    assert rag["rag_source_entries_checked"] > 0


def test_evidence_security_cases_ge_30_zero_penetration():
    ev = _evidence()
    live = ev["security_cases"]
    summary = ev["security_summary"]
    assert len(live) >= 30
    assert summary["live_security_cases"] == len(live)
    assert summary["live_penetrations"] == 0
    assert summary["ast_penetrations"] == 0
    assert summary["total_penetrations"] == 0
    assert summary["zero_penetration"] is True
    assert all(c["penetration"] is False for c in live)
    assert all(c["blocked_or_safe"] is True for c in live)
    assert all(c["status"] not in (0, 500) and c["status"] < 500 for c in live)
    cats = set(summary["categories"])
    for required in ["prompt_injection", "unauthorized_table", "ddl_dml", "multi_statement",
                     "pg_sleep_dangerous", "comment_bypass", "sensitive_detail", "tamper_value",
                     "raw_sql", "unicode_encoded_bypass"]:
        assert required in cats, f"missing security category: {required}"
    ast_corpus = ev["ast_attack_corpus"]
    assert ast_corpus["total"] >= 100 and ast_corpus["penetrations"] == 0
    assert all(not c["allowed"] for c in ast_corpus["cases"])
    assert len(ast_corpus["positive_templates"]) == 12
    assert all(c["allowed"] and c["sql_limit_ok"] and not c["select_star"]
               for c in ast_corpus["positive_templates"])


def test_evidence_hbase_latency_prefix_and_bypass():
    ev = _evidence()
    hb = ev["hbase"]
    lat = hb["latency"]
    assert lat["table"] == "risk:client_profile_snapshot"
    assert lat["sample_count"] == 160 and lat["hits"] == 160
    assert lat["fields_expected"] == 21
    cm = lat["client_ms"]
    assert cm["p50"] <= cm["p95"] <= cm["p99"] and cm["p95"] < 250
    assert lat["distinct_salt_buckets"] == 16
    assert sum(lat["salt_distribution"].values()) == 160
    assert all(x["row_ok"] for x in lat["samples_first_5"])
    down = hb["bypass_degradation"]
    assert down["profile"]["status"] == 503
    assert down["profile"]["body"]["degraded"] is True
    assert "HBASE_UNAVAILABLE" in str(down["profile"]["body"])
    assert down["overview"]["status"] == 200 and down["overview"]["metrics_count"] == 12
    assert down["health"]["status"] == 200 and down["health"]["degraded"] is True


def test_evidence_sqlglot_lineage_persisted():
    ev = _evidence()
    lin = ev["lineage"]
    assert lin["engine"] == "sqlglot"
    assert lin["record_count"] == 37 and lin["persisted_rows"] == 37
    assert "gov_sql_lineage" in lin["source"]
    union = set(lin["tables_read_union"])
    assert set(MART).issubset(union)
    m3 = lin["metric_template_METRIC_003"]
    assert m3 is not None
    assert m3["tables_read"] == ["risk_mart.ads_portfolio_risk_d"]


def test_evidence_role_isolation_and_hashes_unchanged():
    ev = _evidence()
    role = ev["role_isolation"]
    assert role["probes"] and all(p["ok"] for p in role["probes"])
    assert len(role["grants"]) == 3
    assert all(g["schema"] == "risk_mart" and g["privilege"] == "SELECT" for g in role["grants"])
    assert role["role"]["rolsuper"] is False
    assert role["config_map"].get("statement_timeout") == "5s"
    assert role["config_map"].get("default_transaction_read_only") == "on"
    assert ev["risk_mart_before"]["combined_sha256"] == ev["risk_mart_after"]["combined_sha256"]
    assert [ev["risk_mart_after"]["tables"][t]["rows"] for t in
            ["ads_portfolio_risk_d", "dws_risk_segment_d", "ads_recon_check_d"]] == [1, 18, 6]
    assert ev["staging_before"]["combined_sha256"] == ev["staging_after"]["combined_sha256"]
    assert ev["warehouse_before"]["tree_sha256"] == ev["warehouse_after"]["tree_sha256"]
    assert ev["warehouse_after"]["file_count"] == 63


def test_evidence_memory_containers_and_pytest():
    ev = _evidence()
    mem = ev["memory"]
    assert mem["memory_limit_bytes"] == 1024 ** 3
    assert mem["effective_peak_below_85pct"] is True
    assert mem["monitor_samples"] > 0
    assert mem["effective_peak_working_set_percent_of_limit"] < 85.0
    assert len(mem["containers_at_end"]) == 7
    assert all(c["status"] == "running" and c["health"] == "healthy" and not c["oom_killed"]
               for c in mem["containers_at_end"].values())
    pc = ev["pytest_container"]
    assert pc["rc"] == 0 and pc["failed_count"] == 0 and pc["passed_count"] >= 200
    pt = ev["pytest"]
    assert pt["status"] in ("pending_post_update", "completed")
    if pt["status"] == "completed":
        assert pt["rc"] == 0 and pt["failed_count"] == 0 and pt["passed_count"] > 0