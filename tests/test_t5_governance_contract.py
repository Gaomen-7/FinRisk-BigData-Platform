"""T5 governance contract tests (host-runnable, stdlib-only imports).

Static contracts cover the rule registry, guards, exit semantics, CLI arg handling and DDL;
evidence contracts validate logs/t5_acceptance.json produced by scripts/t5_acceptance.py.
"""
from __future__ import annotations

import datetime as dt
import json
import re
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from governance.model import (  # noqa: E402
    DIMENSIONS, WHITELIST_COLUMNS, WHITELIST_TABLES, decide_exit, freshness_metadata,
    guard_publish_allowed, split_sql_statements, validate_isolation,
)
from governance.rules import RULE_SPECS  # noqa: E402
from scripts.verify_governance_docs import verify, verify_texts  # noqa: E402

EVIDENCE = ROOT / "logs" / "t5_acceptance.json"
CREATE_TABLE_RE = {
    "ads_portfolio_risk_d": r"CREATE TABLE IF NOT EXISTS risk_mart\.ads_portfolio_risk_d \((.*?)\n\);",
    "dws_risk_segment_d": r"CREATE TABLE IF NOT EXISTS risk_mart\.dws_risk_segment_d \((.*?)\n\);",
    "ads_recon_check_d": r"CREATE TABLE IF NOT EXISTS risk_mart\.ads_recon_check_d \((.*?)\n\);",
}


def _load_evidence():
    if not EVIDENCE.is_file():
        pytest.skip("logs/t5_acceptance.json not generated yet")
    return json.loads(EVIDENCE.read_text(encoding="utf-8"))


# ---------------- static contracts ----------------
def test_rule_registry_24_ids_dimensions_severity():
    ids = [rid for rid, _, _, _ in RULE_SPECS]
    assert len(ids) == 24
    assert len(set(ids)) == 24
    counts = {}
    sev = {"P0": 0, "P1": 0}
    for rid, dim, severity, _ in RULE_SPECS:
        counts[dim] = counts.get(dim, 0) + 1
        sev[severity] += 1
    assert counts == {d: 4 for d in DIMENSIONS}
    assert sev == {"P0": 23, "P1": 1}
    assert [(rid, s) for rid, _, s, _ in RULE_SPECS if s == "P1"] == [("GOV-TIM-001", "P1")]


def test_governance_docs_verifier_ok_and_detects_mismatch():
    result = verify(ROOT)
    assert result["ok"] is True, result
    assert result["rule_count_doc"] == 24 and result["rule_count_registry"] == 24
    assert result["severity_counts"] == {"P0": 23, "P1": 1}
    assert result["metrics_found"] == 12 and result["cases_found"] == 6
    assert result["whitelist_columns_missing"] == {}
    gov = (ROOT / "docs" / "data_governance_rules.md").read_text(encoding="utf-8")
    metrics = (ROOT / "docs" / "bank_risk_metrics.md").read_text(encoding="utf-8")
    cases = (ROOT / "docs" / "risk_anomaly_cases.md").read_text(encoding="utf-8")
    mutated = gov.replace("### [GOV-COM-001]", "### [GOV-COM-999]")
    bad = verify_texts(mutated, metrics, cases)
    assert bad["ok"] is False
    assert any("rule heading count" in e or "mismatch" in e for e in bad["errors"])


def test_exit_code_matrix():
    assert decide_exit(["GOV-CON-003"], []) == (2, "BLOCKED", "QUALITY_BLOCKED")
    assert decide_exit([], ["GOV-TIM-001"]) == (0, "WARN", "DEGRADED")
    assert decide_exit([], []) == (0, "PASS", "SUCCEEDED")
    assert decide_exit(["GOV-CON-003"], ["GOV-TIM-001"]) == (2, "BLOCKED", "QUALITY_BLOCKED")


def test_isolation_guard_drill_and_normal():
    ok_n = validate_isolation(drill=False, staging_schema="risk_staging",
                              warehouse_root="/warehouse_hdfs", ledger_batch_id="T2-20261228-SEED42")
    assert ok_n["drill"] is False and ok_n["warehouse_root"] == str(Path("/warehouse_hdfs").resolve())
    ok_d = validate_isolation(drill=True, staging_schema="risk_staging_drill_dup_pk",
                              warehouse_root="/warehouse_hdfs/drill_sandbox/t5_drills/dup_pk/warehouse",
                              ledger_batch_id="DRILL-DUP-PK-20261228")
    assert ok_d["drill"] is True
    bad_cases = [
        dict(drill=True, staging_schema="risk_staging", warehouse_root="/warehouse_hdfs/drill_sandbox/x", ledger_batch_id="DRILL-X"),
        dict(drill=True, staging_schema="risk_staging_drill_x", warehouse_root="/warehouse_hdfs", ledger_batch_id="DRILL-X"),
        dict(drill=True, staging_schema="risk_staging_drill_x", warehouse_root="/warehouse_hdfs/drill_sandbox/../ods", ledger_batch_id="DRILL-X"),
        dict(drill=True, staging_schema="risk_staging_drill_x", warehouse_root="/warehouse_hdfs/drill_sandbox", ledger_batch_id="DRILL-X"),
        dict(drill=True, staging_schema="risk_staging_drill_x", warehouse_root="/warehouse_hdfs/drill_sandbox/x", ledger_batch_id="T2-20261228-SEED42"),
        dict(drill=False, staging_schema="risk_staging_drill_x", warehouse_root="/warehouse_hdfs", ledger_batch_id="T2-20261228-SEED42"),
        dict(drill=False, staging_schema="risk_staging", warehouse_root="/warehouse_hdfs/drill_sandbox/x", ledger_batch_id="T2-20261228-SEED42"),
        dict(drill=False, staging_schema="risk_staging", warehouse_root="/warehouse_hdfs", ledger_batch_id="DRILL-X"),
        dict(drill=False, staging_schema="risk-staging;drop", warehouse_root="/warehouse_hdfs", ledger_batch_id="T2-20261228-SEED42"),
    ]
    for kwargs in bad_cases:
        with pytest.raises(ValueError):
            validate_isolation(**kwargs)


def test_publish_guard_refuses_drill_and_non_whitelist():
    guard_publish_allowed(drill=False, staging_schema="risk_staging")
    with pytest.raises(ValueError):
        guard_publish_allowed(drill=True, staging_schema="risk_staging")
    with pytest.raises(ValueError):
        guard_publish_allowed(drill=False, staging_schema="risk_staging_drill_x")
    with pytest.raises(ValueError):
        guard_publish_allowed(drill=False, staging_schema="risk_staging", target_schema="public")


def test_freshness_contract():
    now = dt.datetime(2026, 12, 28, 16, 0, tzinfo=dt.timezone.utc)
    fresh = freshness_metadata(now - dt.timedelta(hours=2), now)
    assert fresh["stale"] is False and fresh["metadata_violations"] == 0
    stale = freshness_metadata(now - dt.timedelta(hours=25), now)
    assert stale["stale"] is True and stale["metadata_violations"] == 0
    future = freshness_metadata(now + dt.timedelta(minutes=10), now)
    assert future["metadata_violations"] == 1 and future["stale"] is False
    assert freshness_metadata(None, now)["metadata_violations"] == 1


def test_split_sql_statements_handles_dollar_quotes_and_comments():
    sql = "-- comment; ignore\nCREATE TABLE a(x int);\nCREATE FUNCTION f() RETURNS void LANGUAGE plpgsql AS $fn$ BEGIN PERFORM 1; END $fn$;\nSELECT 1;"
    stmts = split_sql_statements(sql)
    assert len(stmts) == 3
    assert stmts[0].startswith("CREATE TABLE a")
    assert "BEGIN PERFORM 1; END" in stmts[1]
    ddl = split_sql_statements((ROOT / "scripts" / "sql" / "governance_ddl.sql").read_text(encoding="utf-8"))
    joined = "\n".join(ddl)
    assert len(ddl) >= 12
    assert "gov_publish_risk_mart" in joined and "gov_recon_report" in joined


def test_check_quality_argument_error_is_exit_1_not_2():
    proc = subprocess.run([sys.executable, str(ROOT / "scripts" / "check_quality.py"), "--definitely-bad"],
                          capture_output=True, text=True, cwd=str(ROOT), timeout=60)
    assert proc.returncode == 1
    payload = json.loads(proc.stdout.strip().splitlines()[-1])
    assert payload["error"] == "INVALID_ARGUMENT"
    proc2 = subprocess.run([sys.executable, str(ROOT / "scripts" / "check_quality.py"),
                            "--batch-id", "T2-20261228-SEED42", "--stat-date", "20261228"],
                           capture_output=True, text=True, cwd=str(ROOT), timeout=60)
    assert proc2.returncode == 1
    assert json.loads(proc2.stdout.strip())["error"] == "INVALID_ARGUMENT"


def test_run_pipeline_shell_contract():
    text = (ROOT / "scripts" / "run_pipeline.sh").read_text(encoding="utf-8")
    assert text.startswith("#!/usr/bin/env bash")
    assert "hold-lock" in text
    assert "GATE_RC\" -eq 2" in text and "finalize_ledger \"QUALITY_BLOCKED\" 2" in text
    assert "exit 2" in text
    # drill branch exits before publish call
    assert "drill_mode_never_publishes" in text
    assert text.index("drill_mode_never_publishes") < text.index('"$TOOL" publish --run-id')
    # serial upstream stage hooks
    for token in ("--with-ingest", "--with-warehouse", "run_t3_ingest.py", "run_t4_pipeline.py",
                  "ledger-start", "ledger-finish", "--drill requires --drill-id"):
        assert token in text, token
    # publish command is never invoked on quality block path (block exits earlier)
    assert text.index('if [ "$GATE_RC" -eq 2 ]') < text.index('"$TOOL" publish --run-id')


def test_ddl_static_atomic_publish_and_guards():
    ddl = (ROOT / "scripts" / "sql" / "governance_ddl.sql").read_text(encoding="utf-8")
    for token in ("pg_advisory_xact_lock", "SKIPPED_IDEMPOTENT", "PUBLISH_HASH_MISMATCH",
                  "DELETE FROM risk_mart.ads_portfolio_risk_d", "DELETE FROM risk_mart.dws_risk_segment_d",
                  "DELETE FROM risk_mart.ads_recon_check_d", "gov_recon_report", "gov_publish_journal",
                  "REVOKE ALL ON TABLE public.gov_publish_journal FROM PUBLIC"):
        assert token in ddl, token
    assert len(re.findall(r"INSERT INTO risk_mart\.", ddl)) == 3
    assert "GRANT " not in ddl
    assert "risk_staging.ads_portfolio_risk_d_stg" in ddl and "batch_id = p_batch_id AND stat_date = p_stat_date" in ddl


def test_model_whitelist_columns_match_risk_mart_ddl():
    ddl = (ROOT / "docker" / "fin-pg" / "init" / "02_risk_mart_ddl.sql").read_text(encoding="utf-8")
    for table, pattern in CREATE_TABLE_RE.items():
        m = re.search(pattern, ddl, re.S)
        assert m, table
        cols = []
        for line in m.group(1).splitlines():
            line = line.strip()
            if not line or line.startswith(("CHECK", "PRIMARY", ")", "(")):
                continue
            tok = re.match(r"([a-z_][a-z0-9_]*)", line)
            if tok and not line.upper().startswith(("CHECK", "PRIMARY", "CONSTRAINT")):
                cols.append(tok.group(1))
        assert set(cols) == set(WHITELIST_COLUMNS[table]), (table, sorted(set(cols) ^ set(WHITELIST_COLUMNS[table])))
    assert set(WHITELIST_COLUMNS) == set(WHITELIST_TABLES)


# ---------------- evidence contracts ----------------
def test_evidence_preliminary_structure_and_pass_flag():
    ev = _load_evidence()
    assert ev["passed"] is True, ev["errors"][:10]
    assert ev["errors"] == []
    assert ev["evidence_version"] == "t5-governance-acceptance-v1"
    assert ev["data_origin"] == "SYNTHETIC_HOME_CREDIT_SEED42" and ev["evidence_label"] == "模拟"
    assert ev["batch_id"] == "T2-20261228-SEED42" and ev["stat_date"] == "2026-12-28"
    assert len(ev["checks"]) >= 40 and all(c["ok"] for c in ev["checks"])
    names = {c["name"] for c in ev["checks"]}
    for expected in ("main_run1_23_p0_all_pass", "main_run1_quality_results_db_24",
                     "main_run1_risk_ro_denied_public_staging_and_writes",
                     "main_run2_risk_mart_hash_unchanged_including_as_of_ts",
                     "drills_every_mart_unchanged", "final_warehouse_parquet_manifest_unchanged",
                     "memory_fin_etl_effective_peak_below_85pct"):
        assert expected in names, expected


def test_evidence_main_gate_24_rules_and_quality_ledger():
    ev = _load_evidence()
    run1 = ev["main_run1"]
    rules = run1["rules"]
    assert len(rules) == 24
    keys = {"rule_id", "dimension", "severity", "passed", "observed_value", "threshold", "sample_evidence_hash"}
    for r in rules:
        assert keys.issubset(r.keys()), r["rule_id"]
        assert r["sample_evidence_hash"] and r["threshold"] and r["observed_value"] not in (None, "")
    p0 = [r for r in rules if r["severity"] == "P0"]
    p1 = [r for r in rules if r["severity"] == "P1"]
    assert len(p0) == 23 and all(r["passed"] for r in p0)
    assert len(p1) == 1 and p1[0]["rule_id"] == "GOV-TIM-001" and p1[0]["passed"] is True
    assert {r["dimension"] for r in rules} == set(DIMENSIONS)
    assert run1["gate"]["quality_status"] == "PASS" and run1["gate"]["exit_code"] == 0
    assert run1["gate"]["failed_rule_ids"] == []
    qdb = run1["quality_results_db"]
    assert qdb["rows"] == 24 and qdb["distinct_rules"] == 24 and qdb["passed_p0"] == 23
    assert qdb["null_observed"] == 0 and qdb["null_threshold"] == 0 and qdb["null_hash"] == 0
    assert qdb["distinct_origin"] == ["SYNTHETIC_HOME_CREDIT_SEED42"] and qdb["distinct_label"] == ["模拟"]


def test_evidence_main_publish_risk_ro_and_recon_report():
    ev = _load_evidence()
    run1 = ev["main_run1"]
    assert run1["publish"]["publish_status"] == "SUCCEEDED"
    assert (run1["publish"]["rows_portfolio"], run1["publish"]["rows_segment"], run1["publish"]["rows_recon"]) == (1, 18, 6)
    mart = run1["risk_mart"]["tables"]
    assert mart["ads_portfolio_risk_d"]["rows"] == 1
    assert mart["dws_risk_segment_d"]["rows"] == 18
    assert mart["ads_recon_check_d"]["rows"] == 6
    for t in WHITELIST_TABLES:
        assert mart[t]["origins"] == ["SYNTHETIC_HOME_CREDIT_SEED42"]
        assert mart[t]["labels"] == ["模拟"]
    probes = ev["risk_ro_probes"]
    for t, exp in zip(WHITELIST_TABLES, (1, 18, 6)):
        assert probes[f"select_{t}"]["ok"] is True and probes[f"select_{t}"]["stdout"] == str(exp)
    for name in ("select_public_gov_etl_runs", "select_staging_portfolio", "select_staging_dws",
                 "select_public_recon_function", "update_mart_table", "select_gov_publish_journal"):
        assert probes[name]["denied"] is True, name
    assert probes["grants"]["ok"] is True and len(probes["grants"]["list"]) == 3
    assert probes["role_config"]["ok"] is True
    assert ev["recon_report"]["rows"] == 6


def test_evidence_idempotent_republish_and_dual_attempt_ledger():
    ev = _load_evidence()
    run2 = ev["main_run2_idempotent"]
    assert run2["publish"]["publish_status"] == "SKIPPED_IDEMPOTENT"
    assert run2["publish"]["idempotent_skip"] is True
    assert run2["risk_mart"]["combined_sha256"] == ev["main_run1"]["risk_mart"]["combined_sha256"]
    assert ev["risk_mart_final"]["combined_sha256"] == ev["main_run1"]["risk_mart"]["combined_sha256"]
    journal = run2["journal_entries"]
    assert [j["status"] for j in journal][-2:] == ["SUCCEEDED", "SKIPPED_IDEMPOTENT"]
    assert journal[-1]["as_of_ts"] == journal[-2]["as_of_ts"]
    assert journal[-1]["content_sha256_after"] == journal[-2]["content_sha256_after"]
    jobs2 = {r["job_name"]: r for r in run2["ledger_rows"]}
    assert jobs2["run_pipeline"]["status"] == "SUCCEEDED" and jobs2["quality_gate"]["exit_code"] == 0
    jobs1 = {r["job_name"]: r for r in ev["main_run1"]["ledger_rows"]}
    assert jobs1["run_pipeline"]["run_id"] != jobs2["run_pipeline"]["run_id"]
    assert run2["quality_results_db"] == {"rows": 24, "distinct_rules": 24}


def test_evidence_drills_cover_fault_classes_and_block_exit2():
    ev = _load_evidence()
    drills = ev["drills"]["summary"]
    assert ev["drills"]["count"] == 14 and ev["drills"]["all_ok"] is True and len(drills) == 14
    by_name = {d["name"]: d for d in drills}
    expected = {
        "COM-ROW-MISMATCH": "GOV-COM-001", "DUP-PK": "GOV-UNQ-001", "ORPHAN": "GOV-CON-001",
        "AMT-TAMPER": "GOV-CON-003", "SENTINEL-LEAK": "GOV-ACC-003", "DPD-SIGN": "GOV-ACC-004",
        "SMALL-BUCKET": "GOV-SEC-002", "PII-LEAK": "GOV-SEC-001", "LABEL-FORGERY": "GOV-SEC-003",
        "STALE-WATERMARK": "GOV-TIM-002", "FUTURE-ASOF": "GOV-TIM-004", "CONCURRENT-WRITER": "GOV-TIM-003",
        "P1-SLA-WARN": "GOV-TIM-001", "INFRA-DB-PORT": None,
    }
    assert {d["name"] for d in drills} == set(expected)
    for name, rule in expected.items():
        d = by_name[name]
        assert d["expected_rule_id"] == rule
        assert d["ok"] is True and d["mart_unchanged"] is True
        assert d["drill_ledger_batch_id"].startswith("DRILL-")
        if rule is None:
            assert d["actual_exit_code"] == 1 and d["pipeline_status"] == "FAILED"
            assert d["publish_journal_rows_for_drill"] == 0
        elif name == "P1-SLA-WARN":
            assert d["actual_exit_code"] == 0 and d["quality_status"] == "WARN"
            assert d["pipeline_status"] == "DEGRADED"
            assert d["failed_rule_ids"] == ["GOV-TIM-001"]
        else:
            assert d["actual_exit_code"] == 2, name
            assert rule in d["failed_rule_ids"], (name, rule, d["failed_rule_ids"])
            assert d["quality_status"] == "BLOCKED"
            assert d["quality_results_rows"] == 24
            assert d["publish_journal_rows_for_drill"] == 0
            assert d["expected_rule_observed"]["passed"] is False
    # last-good hash unchanged across every drill (drill runner snapshot formula)
    run1_hash = ev["main_run1"]["risk_mart"]["combined_sha256"]
    drill_hashes_before = {d["mart_before_sha256"] for d in drills}
    drill_hashes_after = {d["mart_after_sha256"] for d in drills}
    assert len(drill_hashes_before) == 1 and drill_hashes_before == drill_hashes_after
    assert all(d["mart_before_sha256"] == d["mart_after_sha256"] for d in drills)
    assert ev["risk_mart_final"]["combined_sha256"] == run1_hash
    assert ev["risk_mart_final"]["combined_sha256"] == ev["main_run2_idempotent"]["risk_mart"]["combined_sha256"]


def test_evidence_drill_ledger_summary_and_isolation():
    ev = _load_evidence()
    s = ev["drill_ledger_summary"]
    assert s == {
        "drill_run_rows": 14, "drill_quality_gate_rows": 13, "drill_quality_blocked": 12,
        "drill_quality_warn": 1, "drill_pipeline_blocked": 12, "drill_pipeline_failed": 1,
        "drill_publish_pg_rows": 0, "drill_quality_result_rows": 312,
    }
    assert ev["staging_final"]["combined_sha256"] == ev["staging_pre"]["combined_sha256"]


def test_evidence_upstream_warehouse_untouched():
    ev = _load_evidence()
    pre = ev["warehouse_pre"]
    assert pre["by_dir"]["ods"] == 15
    assert pre["tree_sha256"] == ev["warehouse_after_main"]["tree_sha256"] == ev["warehouse_final"]["tree_sha256"]
    assert pre["file_count"] == ev["warehouse_final"]["file_count"]


def test_evidence_resource_and_memory():
    ev = _load_evidence()
    mem = ev["memory"]
    assert mem["effective_peak_below_85pct"] is True
    assert mem["effective_peak_working_set_bytes"] < mem["threshold_85pct_bytes"]
    assert mem["fin_etl_mem_limit_bytes"] == 3758096384
    assert mem["threshold_85pct_bytes"] == int(3758096384 * 0.85)
    assert mem["monitor_errors"] == []
    assert len(mem["containers_at_end"]) == 7
    assert all(c["status"] == "running" and c["oom_killed"] is False for c in mem["containers_at_end"].values())


def test_evidence_git_and_pytest_recording():
    ev = _load_evidence()
    assert re.fullmatch(r"[0-9a-f]{40}", ev["git_head_before"])
    assert ev["pytest"]["status"] in ("completed", "pending_post_update")
    if ev["pytest"]["status"] == "completed":
        assert ev["pytest"]["rc"] == 0 and ev["pytest"]["failed_count"] == 0
        assert (ev["pytest"]["passed_count"] or 0) >= 70