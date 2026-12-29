"""Host-side T9 release contract tests (docs closure, compliance, consistency, final gate)."""
from __future__ import annotations

import json
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
EVIDENCE = ROOT / "logs" / "t9_acceptance.json"
README = ROOT / "README.md"
REPORT = ROOT / "docs" / "acceptance_report.md"
CONSISTENCY = ROOT / "docs" / "consistency_check_report.md"
SOAK = ROOT / "logs" / "t8_soak.json"
T8_EV = ROOT / "logs" / "t8_acceptance.json"
ORIGIN = "SYNTHETIC_HOME_CREDIT_SEED42"
LABEL = "模拟"
MIB = 1024 ** 2
GIB = 1024 ** 3


def _read(p: Path) -> str:
    return p.read_text(encoding="utf-8")


def _ev() -> dict:
    assert EVIDENCE.exists(), "logs/t9_acceptance.json missing"
    return json.loads(_read(EVIDENCE))


def test_t9_assets_exist_and_script_read_only():
    for rel in ["docs/consistency_check_report.md", "docs/demo_assets.md", "scripts/t9_release_check.py"]:
        assert (ROOT / rel).exists(), f"missing {rel}"
    src = _read(ROOT / "scripts" / "t9_release_check.py")
    assert "t9-release-v1" in src
    assert "v1.0.0-mvp" in src
    assert "consistency_check_report.md" in src
    assert "peak_working_set_bytes" in src and "非同时间戳" in src
    assert "rev-list" in src and "log" in src
    # release check must not invoke publish/pipeline mutation scripts
    for forbidden in ["run_pipeline.sh", "publish_pg", "t8_acceptance.py\""]:
        assert forbidden not in src or forbidden == "t8_acceptance.py\"" and "import t8_acceptance" in src


def test_readme_has_no_placeholders_and_required_declarations():
    text = _read(README)
    assert not re.search(r"(待回填|占位|待补|待定|TBD|TODO|FIXME)", text, re.I)
    for token in ["Apache SeaTunnel", "Apache-2.0", "NOTICE", "修改声明模板", "Home Credit", "Kaggle",
                  "数据使用声明", "单机伪分布式", "from_clean_reproduction.executed=false",
                  "SYNTHETIC_HOME_CREDIT_SEED42", "working set", "memory.current", "inactive_file",
                  "非同时间戳", "2.5196 GiB", "25.2%", "10,737,418,239", "1,574,341",
                  "docs/acceptance_report.md", "logs/t8_soak.json", "logs/t9_acceptance.json"]:
        assert token in text, f"README missing {token}"


def test_readme_and_report_share_single_memory_caliber():
    soak = json.loads(_read(SOAK))
    ms = soak["memory_sampling"]
    per = ms["per_container"]
    total = sum(int(v["peak_working_set_bytes"]) for v in per.values())
    assert total == ms["total_peak_bytes"] == 2705444864
    assert round(total / GIB, 4) == ms["total_peak_gib"] == 2.5196
    assert round(total * 100.0 / sum(int(v["memory_limit_bytes"]) for v in per.values()), 2) == ms["total_peak_percent_of_limit"] == 25.2
    readme, report = _read(README), _read(REPORT)
    for doc in (readme, report):
        for needle in ["working set", "memory.current", "inactive_file", "非同时间戳",
                       "2,705,444,864 B", "2.5196 GiB", "2580.1 MiB", "25.2%"]:
            assert needle in doc, f"memory caliber token missing: {needle}"
        for c, v in per.items():
            ws = int(v["peak_working_set_bytes"])
            assert f"{ws / MIB:.1f} MiB" in doc and f"{ws:,} B" in doc and f"{v['peak_percent_of_limit']}%" in doc, c
        # peak_current_bytes must not be mixed into the working-set table
        assert "128.5 MiB" not in doc and "1686.5 MiB" not in doc
    assert readme.count("2.5196 GiB") >= 1 and report.count("2.5196 GiB") >= 1


def test_numbering_sets_closed_across_docs_code_tests():
    import sys
    sys.path.insert(0, str(ROOT))
    from governance.model import WHITELIST_TABLES
    from governance.rules import RULE_SPECS
    from scripts.verify_governance_docs import verify
    assert verify(ROOT)["ok"] is True
    assert len(RULE_SPECS) == 24
    assert list(WHITELIST_TABLES) == ["ads_portfolio_risk_d", "dws_risk_segment_d", "ads_recon_check_d"]
    metrics = sorted(set(re.findall(r"METRIC-\d{3}", _read(ROOT / "docs" / "bank_risk_metrics.md"))))
    cases = sorted(set(re.findall(r"CASE-\d{3}", _read(ROOT / "docs" / "risk_anomaly_cases.md"))))
    gov = sorted(set(re.findall(r"GOV-[A-Z]{3}-\d{3}", _read(ROOT / "docs" / "data_governance_rules.md"))))
    assert metrics == [f"METRIC-{i:03d}" for i in range(1, 13)]
    assert cases == [f"CASE-{i:03d}" for i in range(1, 7)]
    assert gov == sorted(rid for rid, *_ in RULE_SPECS)


def test_all_markdown_relative_links_exist():
    p = subprocess.run(["git", "ls-files", "*.md"], cwd=ROOT, capture_output=True, text=True)
    md_files = [x for x in p.stdout.splitlines() if x]
    for extra in ["README.md", "docs/consistency_check_report.md", "docs/demo_assets.md"]:
        if extra not in md_files and (ROOT / extra).exists():
            md_files.append(extra)
    pat = re.compile(r"!?\[[^\]]*\]\(([^)\s]+)(?:\s+\"[^\"]*\")?\)")
    broken = []
    for f in md_files:
        for m in pat.finditer(_read(ROOT / f)):
            link = m.group(1).strip("<>")
            if link.startswith(("http://", "https://", "mailto:", "#")):
                continue
            target = link.split("#")[0].strip()
            if target and not (ROOT / Path(f).parent / target).resolve().exists():
                broken.append((f, link))
    assert broken == []


def test_repo_clean_and_history_has_no_secrets_or_raw_data():
    tracked = subprocess.run(["git", "ls-files"], cwd=ROOT, capture_output=True, text=True).stdout.splitlines()
    assert not any(x == ".env" or re.search(r"(^|/)\.env$", x) for x in tracked)
    assert not any(re.search(r"(^|/)(node_modules|dist|warehouse_hdfs)(/|$)", x) for x in tracked)
    assert not any(x.lower().endswith((".csv", ".parquet", ".tsv")) for x in tracked)
    objects = subprocess.run(["git", "rev-list", "--objects", "--all"], cwd=ROOT, capture_output=True, text=True).stdout
    for line in objects.splitlines():
        parts = line.split(" ", 1)
        if len(parts) == 2:
            path = parts[1]
            assert not re.search(r"(^|/)\.env($|\.)", path) or path.endswith("env.example")
            assert not path.lower().endswith((".csv", ".parquet", ".tsv", ".whl"))
            assert not re.search(r"(^|/)(node_modules|dist|warehouse_hdfs)/", path)


def test_evidence_passed_and_checks_complete():
    ev = _ev()
    assert ev["evidence_version"] == "t9-release-v1"
    assert ev["passed"] is True
    assert ev["checks_total"] == len(ev["checks"]) == 13
    assert ev["checks_failed"] == []
    assert all(c["ok"] for c in ev["checks"].values())
    assert ev["data_origin"] == ORIGIN and ev["evidence_label"] == LABEL
    for name in ["readme_no_placeholders", "readme_required_declarations_and_evidence_refs",
                 "memory_caliber_consistent_readme_report_soak",
                 "numbering_metric_case_gov_whitelist_consistent", "markdown_relative_links_valid",
                 "compliance_declarations_complete", "repo_security_clean_scan",
                 "gitignore_rules_enforced", "git_history_no_env_secret_rawdata",
                 "containers_7_healthy_no_oom_no_restart_and_limits",
                 "data_invariance_matches_t8", "evidence_chain_t1_t8_passed", "host_pytest_zero_failed"]:
        assert ev["checks"][name]["ok"] is True, name


def test_evidence_memory_and_numbering_values():
    ev = _ev()
    mc = ev["memory_caliber"]
    assert mc["ok"] is True and mc["errors"] == []
    assert mc["total"]["working_set_total_bytes"] == 2705444864
    assert mc["total"]["working_set_total_gib"] == 2.5196
    assert mc["total"]["working_set_total_percent"] == 25.2
    assert set(mc["per_container"]) == {"fin-pg", "fin-mssql", "fin-mongo", "fin-hbase", "fin-etl", "fin-api", "fin-web"}
    num = ev["numbering"]
    assert num["ok"] is True and num["errors"] == []
    assert num["metrics"]["count"] == 12 and num["cases"]["count"] == 6
    assert num["gov_rules"]["count"] == 24 and num["gov_rules"]["registry_count"] == 24
    assert num["gov_rules"]["severity_counts"] == {"P0": 23, "P1": 1}
    assert num["whitelist"]["tables"] == ["ads_portfolio_risk_d", "dws_risk_segment_d", "ads_recon_check_d"]
    assert ev["markdown_links"]["broken"] == []
    assert ev["compliance"]["ok"] is True


def test_evidence_security_history_gitignore_and_containers():
    ev = _ev()
    scan = ev["repo_security_scan"]
    assert scan["passed"] is True
    assert scan["tracked_forbidden_dirs"] == [] and scan["tracked_env_files"] == []
    assert scan["tracked_raw_data_files"] == [] and scan["secret_regex_hits"] == []
    assert scan["env_value_leak_hits"] == []
    assert ev["gitignore_checks"]["ok"] is True and ev["gitignore_checks"]["failed"] == []
    hist = ev["history_leak_scan"]
    assert hist["ok"] is True and hist["forbidden_historic_paths"] == []
    assert hist["secret_pattern_hits"] == [] and hist["env_value_history_hits"] == 0
    cont = ev["containers_check"]
    assert cont["ok"] is True and cont["mem_limit_sum_bytes"] == 10 * GIB - 1
    assert cont["all_running_healthy_no_oom_no_restart"] is True
    assert len(cont["containers"]) == 7
    for c, h in cont["containers"].items():
        assert h["status"] == "running" and h["health"] == "healthy" and h["oom_killed"] is False and h["restart_count"] == 0, c


def test_evidence_data_invariance_and_stage_chain_match_t8():
    ev = _ev()
    t8ev = json.loads(_read(T8_EV))
    d = ev["data_invariance"]
    assert d["ok"] is True
    assert d["risk_mart"]["combined_sha256"] == d["risk_mart"]["t8_expected"] == t8ev["risk_mart_after"]["combined_sha256"]
    assert d["risk_staging"]["combined_sha256"] == d["risk_staging"]["t8_expected"] == t8ev["staging_after"]["combined_sha256"]
    assert d["warehouse"]["tree_sha256"] == d["warehouse"]["t8_expected"] == t8ev["warehouse_after"]["tree_sha256"]
    assert d["warehouse"]["file_count"] == 63
    assert d["risk_mart"]["rows"] == {"ads_portfolio_risk_d": 1, "dws_risk_segment_d": 18, "ads_recon_check_d": 6}
    chain = ev["evidence_chain"]
    assert chain["ok"] is True and len(chain["stages"]) == 8
    assert all(s["passed"] is True for s in chain["stages"].values())
    assert chain["t8_from_clean_reproduction"]["executed"] is False


def test_evidence_host_pytest_finalized_green():
    ev = _ev()
    pt = ev["pytest"]
    # During t9_release_check.py's own pytest invocation the evidence is written
    # in preliminary state (same pending protocol as T8); the final committed
    # evidence must be completed and green (verified again on the final rerun).
    assert pt["status"] in ("pending_post_update", "completed")
    if pt["status"] == "completed":
        assert pt["rc"] == 0 and pt["failed_count"] == 0 and pt["passed_count"] >= 150
        assert ev["checks"]["host_pytest_zero_failed"]["ok"] is True


def test_consistency_report_written_and_matches_evidence():
    text = _read(CONSISTENCY)
    assert "交叉一致性与封版合规检查报告" in text
    assert "METRIC-001" in text and "METRIC-012" in text and "CASE-006" in text
    assert "GOV-SEC-004" in text and "risk_mart" in text
    assert "2,705,444,864" in text and "25.2%" in text
    assert "PASS" in text