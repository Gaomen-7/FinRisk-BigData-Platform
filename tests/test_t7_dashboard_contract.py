"""Host-side T7 dashboard contract tests (stdlib only; no node/playwright needed).

They verify static hardening of the Vue3 dashboard + Nginx config + multi-stage
Dockerfile and the committed acceptance evidence at logs/t7_acceptance.json.
"""
from __future__ import annotations

import json
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
WEB = ROOT / "web-dashboard"
EVIDENCE = ROOT / "logs" / "t7_acceptance.json"
ORIGIN = "SYNTHETIC_HOME_CREDIT_SEED42"
LABEL = "模拟"


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _src_text() -> str:
    files = sorted(p for p in (WEB / "src").rglob("*")
                   if p.is_file() and p.suffix in (".vue", ".js", ".css") and "__tests__" not in p.parts)
    return "\n".join(_read(p) for p in files)


def _evidence() -> dict:
    assert EVIDENCE.exists(), "logs/t7_acceptance.json missing"
    return json.loads(_read(EVIDENCE))


def test_vue_project_files_and_dependencies_pinned():
    for rel in ["package.json", "package-lock.json", ".npmrc", "vite.config.js", "index.html", "Dockerfile", "nginx.conf",
                "src/main.js", "src/App.vue", "src/api.js", "src/format.js", "src/profileLabels.js", "src/styles.css"]:
        assert (WEB / rel).exists(), f"missing web-dashboard/{rel}"
    pkg = json.loads(_read(WEB / "package.json"))
    assert pkg["scripts"]["build"] and pkg["scripts"]["test"]
    assert re.fullmatch(r"\d+\.\d+\.\d+", pkg["dependencies"]["vue"])
    assert re.fullmatch(r"\d+\.\d+\.\d+", pkg["devDependencies"]["vite"])
    assert re.fullmatch(r"\d+\.\d+\.\d+", pkg["devDependencies"]["vitest"])
    assert "@vitejs/plugin-vue" in pkg["devDependencies"]
    lock = json.loads(_read(WEB / "package-lock.json"))
    assert lock["lockfileVersion"] >= 3
    assert lock["packages"][""]["dependencies"]["vue"] == pkg["dependencies"]["vue"]
    # legacy T1 placeholder page must be gone
    assert not (WEB / "html" / "index.html").exists()


def test_four_core_views_and_components_exist():
    comp_dir = WEB / "src" / "components"
    for comp in ["OverviewView.vue", "SegmentView.vue", "ReconView.vue", "GovernanceView.vue",
                 "ProfileView.vue", "Text2SqlView.vue", "StatusBadges.vue", "BarChart.vue"]:
        assert (comp_dir / comp).exists(), f"missing component {comp}"
    app = _read(WEB / "src" / "App.vue")
    for tab in ["overview", "segments", "recon", "governance", "profile", "text2sql"]:
        assert f"id: '{tab}'" in app, f"tab missing: {tab}"
    assert "global-evidence-label" in app and "global-data-origin" in app


def test_no_xss_html_sinks_and_no_hardcoded_business_values():
    src = _src_text()
    for sink in ["v-html", "innerHTML", "outerHTML", "document.write", "eval(", "new Function", "insertAdjacentHTML"]:
        assert sink not in src, f"unsafe sink found in src: {sink}"
    for token in ["100,000", "8.488", "0.08488", "8488", "7019708", "701970899450", "100000"]:
        assert token not in src, f"hardcoded business value found in src: {token}"
    assert "SYNTHETIC_HOME_CREDIT_SEED42" not in "".join(
        _read(p) for p in (WEB / "src" / "components").glob("*.vue")
    ), "origin must come from API payloads, not component constants"


def test_api_client_is_same_origin_and_covers_all_endpoints():
    api = _read(WEB / "src" / "api.js")
    assert "fetch" in api and "AbortController" in api
    src = _src_text()
    for host in ["http://", "https://", "127.0.0.1", "localhost"]:
        assert host not in src, f"hardcoded/external host in frontend src: {host}"
    for endpoint in ["/api/v1/overview", "/api/v1/segments", "/api/v1/reconciliation",
                     "/api/v1/governance/status", "/api/v1/governance/quality", "/api/v1/governance/runs",
                     "/api/v1/lineage", "/api/v1/text2sql", "/api/v1/customers/", "/api/health"]:
        assert endpoint in src or endpoint in _read(WEB / "src" / "api.js"), f"endpoint not used: {endpoint}"
    assert "mockData" not in src and "MOCK_" not in src


def test_dockerfile_multistage_node_build_nginx_runtime():
    df = _read(WEB / "Dockerfile")
    assert not re.search(r"^\s*#\s*syntax\s*=", df, re.M)
    assert "FROM node:22-alpine AS build" in df
    assert "FROM nginx:1.27-alpine AS runtime" in df
    assert "RUN npm ci" in df and "RUN npm run build" in df
    assert "COPY --from=build /app/dist /usr/share/nginx/html" in df
    runtime = df.split("FROM nginx:1.27-alpine AS runtime", 1)[1]
    assert "node:" not in runtime and "npm " not in runtime and "vite" not in runtime
    assert "HEALTHCHECK" in df and "/healthz" in df


def test_nginx_conf_proxy_timeout_health_and_caching():
    conf = _read(WEB / "nginx.conf")
    assert "location = /health" in conf and "location = /healthz" in conf
    assert '"stage":"T7"' in conf
    assert "location /api/" in conf and "proxy_pass http://fin-api:8000;" in conf
    block = re.search(r"location /api/\s*\{(.*?)\}", conf, re.S)
    assert block
    m = re.search(r"proxy_read_timeout\s+(\d+)s", block.group(1))
    assert m and int(m.group(1)) >= 20
    assert "location = /api/health" in conf and "location = /api/healthz" in conf
    assert "/assets/" in conf and "immutable" in conf
    assert "try_files $uri $uri/ /index.html;" in conf


def test_compose_fin_web_mem_port_and_ro_mount():
    compose = _read(ROOT / "docker" / "docker-compose.yml")
    m = re.search(r"\n  fin-web:\n(.*)\Z", compose, re.S)
    assert m, "fin-web service block missing"
    block = m.group(1)
    assert "mem_limit: 0.5g" in block
    assert '"127.0.0.1:8081:80"' in block
    assert "../web-dashboard/nginx.conf:/etc/nginx/conf.d/default.conf:ro" in block
    assert 'dockerfile: "Dockerfile"' in block or "dockerfile: Dockerfile" in block


def test_node_modules_and_dist_gitignored():
    for path in ["web-dashboard/node_modules/vue/package.json", "web-dashboard/dist/index.html", "logs/t7_screenshots/01_overview.png"]:
        p = subprocess.run(["git", "check-ignore", "-q", path], cwd=ROOT)
        assert p.returncode == 0, f"not gitignored: {path}"
    p = subprocess.run(["git", "ls-files", "web-dashboard/node_modules", "web-dashboard/dist"], cwd=ROOT,
                       capture_output=True, text=True)
    assert not p.stdout.strip(), "node_modules/dist must never be tracked"


# --------------------------------------------------------------------------- evidence contract
def test_evidence_passed_checks_and_labels():
    ev = _evidence()
    assert ev["passed"] is True
    assert ev["data_origin"] == ORIGIN and ev["evidence_label"] == LABEL
    assert ev["errors"] == []
    assert ev["checks"] and all(c["ok"] for c in ev["checks"].values()), ev.get("checks_failed")
    assert ev["checks_total"] == len(ev["checks"]) and ev["checks_total"] >= 25


def test_evidence_frontend_build_and_unit_tests():
    ev = _evidence()
    ut = ev["frontend_unit_tests"]
    assert ut["rc"] == 0 and ut["failed"] == 0 and ut["passed"] >= 20
    fb = ev["frontend_build"]
    assert fb["rc"] == 0
    names = [a["name"] for a in fb["dist_assets"]]
    assert any(n.endswith(".js") and n.startswith("index-") for n in names)
    assert any(n.endswith(".css") and n.startswith("index-") for n in names)


def test_evidence_fin_web_container_multistage_and_limits():
    ev = _evidence()
    c = ev["fin_web_container"]
    assert c["memory_limit_bytes"] == 512 * 1024 * 1024
    assert c["port_bindings"] == {"80/tcp": [{"HostIp": "127.0.0.1", "HostPort": "8081"}]}
    assert any(m["dst"] == "/etc/nginx/conf.d/default.conf" and m["rw"] is False for m in c["mounts"])
    assert c["processes"] and all("nginx" in p for p in c["processes"])
    assert all(not re.search(r"\b(node|npm|vite|npx)\b", p) for p in c["processes"])
    assert c["which_node"] == "NO_NODE"
    assert "index.html" in c["html_ls"] and any(x.endswith(".js") for x in c["html_ls"])


def test_evidence_api_contract_and_summary():
    ev = _evidence()
    s = ev["api_contract"]["endpoints"]
    assert s["overview"]["metrics"] == 12
    assert s["overview"]["metric_values"]["METRIC-001"] == 100000
    assert s["overview"]["metric_values"]["METRIC-002"] == 8488
    assert abs(s["overview"]["metric_values"]["METRIC-003"] - 0.08488) < 1e-9
    assert s["overview"]["quality_status"] == "PASS"
    assert s["segments"]["count"] == 18 and s["segments"]["education_count"] == 5
    assert s["reconciliation"]["count"] == 6 and s["reconciliation"]["summary"]["all_pass"] is True
    assert s["governance_status"]["quality_status"] == "PASS"
    assert s["governance_status"]["sec004_status"] == "CLOSED" and s["governance_status"]["sec004_closed"] is True
    assert s["governance_quality"]["results"] == 24
    assert s["governance_quality"]["summary"]["p0_passed"] == 23 and s["governance_quality"]["summary"]["p0_failed"] == 0
    assert s["governance_runs"]["summary"]["total_main_runs"] >= 56
    assert s["governance_runs"]["summary"]["total_drill_runs"] == 27
    assert s["lineage"]["engine"] == "sqlglot" and s["lineage"]["record_count"] == 37
    assert s["lineage"]["filtered_count"] < 37
    assert s["profile"]["fields_present"] == 21 and s["profile"]["fields_expected"] == 21
    assert s["text2sql"]["guard_status"] == "ALLOWED" and s["text2sql"]["fallback_reason"] == "NO_API_KEY"
    assert s["text2sql"]["metric_refs"] == ["METRIC-003"]
    assert s["text2sql"]["unknown_guard_status"] == "NO_SQL_GENERATED"
    assert s["text2sql"]["guard_status_blocked"] == "REJECTED_INPUT"


def test_evidence_playwright_views_values_and_errors():
    ev = _evidence()
    e2e = ev["e2e"]
    assert e2e.get("browser_channel") in ("chrome", "msedge", "bundled-chromium")
    v = e2e["views"]
    ov = v["overview"]
    assert ov["metric_cards"] == 12 and len(set(ov["metric_ids"])) == 12
    assert ov["apply_cnt"] == "100,000" and ov["default_cnt"] == "8,488"
    assert ov["default_rate"] == "8.488%" and ov["avg_credit_amt"] == "7,019,708.99"
    assert ov["ratio_chart_bars"] == 8
    assert "模拟" in ov["evidence_label"] and ORIGIN in ov["data_origin"]
    assert "2026-12-28 15:27:06" in ov["as_of"]
    assert "PASS" in ov["quality_banner"]
    assert "模拟" in ov["global_banner"] and ORIGIN in ov["global_banner"]
    assert "单期快照" in ov["no_trend_note"]

    seg = v["segments"]
    assert seg["all_rows"] == 18 and seg["chart_bars"] == 18
    assert seg["education_rows"] == 5 and seg["education_types"] == ["EDUCATION"]
    assert seg["education_first_rate_expected"] in seg["education_first_row_text"]
    assert "205" in seg["summary"]

    rec = v["recon"]
    assert rec["rows"] == 6 and rec["statuses"] == ["PASS"] * 6
    assert "6 / 6" in rec["summary"] and rec["run_rows"] >= 3

    gov = v["governance"]
    assert gov["quality_rows"] == 24 and gov["quality_all_pass"] is True
    assert "23 / 23" in gov["p0_text"] and "CLOSED" in gov["sec004_text"]
    assert "主批次 56 条" in gov["runs_summary"] and "演练批次 27 条" in gov["runs_summary"]
    assert gov["runs_drill_rows"] > 0 and gov["runs_main_rows"] > 0
    assert "stale=true" in gov["stale_badge"]
    assert gov["lineage_rows_initial"] == 37 and gov["lineage_rows_filtered"] == gov["lineage_expected_filtered"] < 37

    prof = v["profile"]
    assert prof["fields"] == 21 and len(set(prof["field_keys"])) == 21
    assert prof["rowkey"].startswith("11:")
    assert "fields_present=21 / fields_expected=21" in prof["ok_summary"]

    t2s = v["text2sql"]
    assert "ALLOWED" in t2s["guard_status"] and "HTTP 200" in t2s["http_status"]
    assert "NO_API_KEY" in t2s["fallback_banner"]
    assert "risk_mart.ads_portfolio_risk_d" in t2s["sql"] and "LIMIT" in t2s["sql"].upper()
    assert t2s["table_rows"] == 1 and "0.08488" in t2s["row_text"]
    assert t2s["metric_refs"] == ["[METRIC-003]"] and t2s["rag_sources"] >= 1
    assert "模拟" in t2s["evidence_label"] and ORIGIN in t2s["data_origin"]
    assert "NO_SQL_GENERATED" in t2s["unknown_guard_status"] and t2s["unknown_candidates"] == 12

    neg = v["negative"]
    assert neg["profile_404"]["status"] == 404 and "画像不存在" in neg["profile_404"]["text"]
    assert neg["profile_422"]["status"] == 422 and "参数被拒绝" in neg["profile_422"]["text"]
    assert neg["profile_503"]["status"] == 503 and "HBASE_UNAVAILABLE" in neg["profile_503"]["text"]
    assert all(g["status"] in (403, 422) and "安全拦截" in g["blocked_text"] and g["has_sql_block"] == 0
               for g in neg["text2sql_guard"])
    xss = neg["xss"]
    assert xss["img_x_count"] == 0 and xss["window_xss"] is None
    assert xss["textarea_value_is_literal_payload"] is True

    cec = e2e["console_error_counts"]
    assert cec["positive_flow"] == 0
    assert cec["unexpected"] == 0
    assert e2e["page_errors"]["total"] == 0
    assert e2e["console"]["positive_errors"] == []
    assert e2e["console"]["negative_unexpected"] == []
    # every negative-flow console error is the browser's own network log for an intentional 4xx response
    assert cec["negative_flow_expected_network_4xx"] == len(e2e["http"]["negative_ge_400"])
    assert e2e["http"]["positive_ge_400"] == []
    assert e2e["http"]["positive_static_errors"] == []
    assert e2e["http"]["any_unexpected_5xx"] == []


def test_evidence_same_origin_screenshots_and_memory():
    ev = _evidence()
    e2e = ev["e2e"]
    req = e2e["api_requests"]
    assert req["total"] > 0 and req["same_origin_8081"] == req["total"]
    assert req["non_same_origin"] == []
    assert req["positive_all_200"] is True
    shots = e2e["screenshots"]
    assert len(shots) >= 7 and all(s["gitignored"] and s["bytes"] > 5000 for s in shots)

    mem = ev["memory"]
    assert mem["memory_limit_bytes"] == 512 * 1024 * 1024
    assert mem["samples"] > 0 and mem["effective_peak_below_85pct"] is True
    assert mem["effective_peak_percent_of_limit"] < 85.0
    assert mem["sampling_errors"] == []
    cont = mem["containers_at_end"]
    assert len(cont) == 7
    assert all(c["status"] == "running" and c["health"] == "healthy" and not c["oom_killed"] and c["restart_count"] == 0
               for c in cont.values())


def test_evidence_hash_invariants_and_pytest():
    ev = _evidence()
    assert ev["risk_mart_before"]["combined_sha256"] == ev["risk_mart_after"]["combined_sha256"]
    assert [ev["risk_mart_after"]["tables"][t]["rows"] for t in
            ["ads_portfolio_risk_d", "dws_risk_segment_d", "ads_recon_check_d"]] == [1, 18, 6]
    assert ev["staging_before"]["combined_sha256"] == ev["staging_after"]["combined_sha256"]
    assert ev["warehouse_before"]["tree_sha256"] == ev["warehouse_after"]["tree_sha256"]
    assert ev["warehouse_after"]["file_count"] == 63
    pt = ev["pytest"]
    assert pt["status"] in ("pending_post_update", "completed")
    if pt["status"] == "completed":
        assert pt["rc"] == 0 and pt["failed_count"] == 0 and pt["passed_count"] > 0