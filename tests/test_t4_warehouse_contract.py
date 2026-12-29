"""T4 contract tests: PySpark four-layer warehouse (ODS->DWD->DWS/ADS), anti fan-out,
HBase profile snapshot, tuning A/B evidence, PG staging boundary and acceptance proof.

Validates repository artifacts + pure-Python reference logic + logs/t4_acceptance.json.
No secrets are read and no network/database calls are made here.
"""
from __future__ import annotations

import json
import re
import sys
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
JOBS = ROOT / "spark-jobs"
SCRIPTS = ROOT / "scripts"
EVIDENCE_PATH = ROOT / "logs" / "t4_acceptance.json"
sys.path.insert(0, str(SCRIPTS))
import t4_metrics_pure as pm  # noqa: E402

ORIGIN = "SYNTHETIC_HOME_CREDIT_SEED42"
LABEL = "模拟"


def load_evidence() -> dict:
    assert EVIDENCE_PATH.is_file(), f"missing T4 acceptance evidence: {EVIDENCE_PATH}"
    return json.loads(EVIDENCE_PATH.read_text(encoding="utf-8"))


def test_t4_spark_jobs_exist_and_stop_spark():
    for name in ("spark_common.py", "job_dwd.py", "job_ads.py", "job_hbase_profile.py",
                 "exp_fanout_counterexample.py", "exp_tuning_ab.py"):
        p = JOBS / name
        assert p.is_file(), f"missing spark job: {p}"
    for name in ("job_dwd.py", "job_ads.py", "job_hbase_profile.py"):
        src = (JOBS / name).read_text(encoding="utf-8")
        assert "spark.stop()" in src, f"{name} must stop SparkSession"
        assert "SYNTHETIC_HOME_CREDIT_SEED42" in src or "sc.ORIGIN" in src
    common = (JOBS / "spark_common.py").read_text(encoding="utf-8")
    # v1.0.0-mvp default synthetic label must remain the fallback; v1.1.0-real
    # may select the Kaggle real-source labels through environment variables.
    assert 'SYNTHETIC_HOME_CREDIT_SEED42' in common and "FIN_DATA_ORIGIN" in common
    assert '模拟' in common and "FIN_EVIDENCE_LABEL" in common
    assert 'STATE_ROOT / "derby"' in common


def test_t4_pipeline_uses_local2_1536m_and_state_confined_derby():
    src = (SCRIPTS / "run_t4_pipeline.py").read_text(encoding="utf-8")
    assert '"local[2]"' in src
    assert '"1536m"' in src
    assert "derby.system.home=/warehouse_hdfs/_state/derby" in src
    assert "spark.local.dir=/warehouse_hdfs/_state/spark-tmp" in src
    # staging only, never production risk_mart
    ddl = (SCRIPTS / "run_t4_pipeline.py").read_text(encoding="utf-8")
    assert "risk_staging." in ddl
    assert "INSERT INTO risk_mart" not in ddl
    assert "UPDATE risk_mart" not in ddl


def test_t4_dwd_preaggregates_children_before_wide_join():
    src = (JOBS / "job_dwd.py").read_text(encoding="utf-8")
    # 4 pre-aggregations must exist and each must group by sk_id_curr
    for alias in ("agg_bureau", "agg_prev", "agg_inst", "agg_chan"):
        assert re.search(rf"{alias}\s*=\s*\w+\.groupBy\(\"sk_id_curr\"\)", src), f"{alias} must group by sk_id_curr"
    # wide table joins pre-aggregates, not raw child tables
    wide_block = src[src.index("wide = ("):src.index("wide_cols =")]
    assert ".join(agg_bureau" in wide_block and ".join(agg_prev" in wide_block
    assert ".join(agg_inst" in wide_block and ".join(agg_chan" in wide_block
    assert "dwd_bureau\"" not in wide_block
    # sentinel and DPD rules present
    assert "SENTINEL_DAYS_EMPLOYED = 365243" in src
    assert 'F.coalesce(F.col("days_entry_payment"), zero) - F.col("days_instalment")' in src
    assert 'F.col("days_instalment") <= 0' in src
    assert 'F.col("dpd_days") >= 30' in src


def test_t4_pure_reference_rules_match_spec():
    # sentinel 365243 -> NULL + flag
    assert pm.clean_days_employed(365243) == (None, 1)
    assert pm.clean_days_employed(-1200) == (-1200, 0)
    # DPD = COALESCE(entry,0) - instalment ; only due (instalment <= 0) counted
    dpd, due = pm.dpd_and_due(Decimal("-30.0"), Decimal("10.0"))
    assert due is True and dpd == Decimal("40.0000")
    dpd2, due2 = pm.dpd_and_due(Decimal("-30.0"), None)
    assert due2 is True and dpd2 == Decimal("30.0000")
    dpd3, due3 = pm.dpd_and_due(Decimal("15.0"), None)
    assert due3 is False and dpd3 == Decimal("-15.0000")
    # age band boundaries and invalid range
    assert pm.age_band(-6570)[1] == "<25"      # boundary -6570 days (~17.99y) is accepted, bucket <25
    assert pm.age_band(-7000)[1] == "<25"
    assert pm.age_band(-12000)[1] == "25-34"
    assert pm.age_band(-17000)[1] == "45-54"
    assert pm.age_band(-36525)[1] == "55+"
    assert pm.age_band(-100)[1] is None
    assert pm.age_band(-40000)[1] is None
    # income / education / region controlled buckets
    assert pm.income_band(Decimal("99999.99")) == "<100000"
    assert pm.income_band(Decimal("150000.00")) == "150000-199999"
    assert pm.income_band(None) == "Unknown"
    assert pm.education_segment("Higher education") == "Higher education"
    assert pm.education_segment("PhD") == "Other"
    assert pm.region_segment(2) == "2" and pm.region_segment(9) is None


def test_t4_pure_reference_suppression_and_recon():
    # build 4-dim population: one tiny bucket in EDUCATION must be merged into Other (>=50 total)
    clients = []
    for i in range(60):
        clients.append({
            "target": 0, "cash_loan": True, "amt_credit": Decimal("100000.00"),
            "amt_annuity": Decimal("1000.00"), "amt_income_total": Decimal("200000.00"),
            "annuity_eligible": True, "days_birth": -12000, "name_education_type": "Higher education",
            "region_rating_client": 1,
            **pm.blank_client(),
        })
    for i in range(3):
        c = dict(clients[0])
        c["name_education_type"] = "Academic degree"
        clients.append(c)
    published, audit = pm.segment_aggregates(clients)
    edu = {k: v for k, v in published.items() if k[0] == "EDUCATION"}
    # Academic degree (3 < 50) merges into Other -> Other inherits 3, still < 50 -> suppressed
    assert ("EDUCATION", "Academic degree") not in published
    assert ("EDUCATION", "Other") not in published
    assert any(x["segment_value"] == "Academic degree" for x in audit["merged"])
    assert any(x["segment_value"] == "Other" for x in audit["suppressed"])
    # all published buckets >= 50
    assert all(v["apply_cnt"] >= 50 for v in published.values())
    # recon
    ok = pm.recon_row("MSSQL_TO_RAW", "RECON-ROW-CNT", 100, Decimal("10.00"), 100, Decimal("10.00"))
    assert ok["recon_status"] == "PASS" and ok["cnt_diff"] == 0 and ok["amt_diff"] == Decimal("0.00")
    bad = pm.recon_row("RAW_TO_DWD", "RECON-AMT-CREDIT", 100, Decimal("10.00"), 100, Decimal("9.99"))
    assert bad["recon_status"] == "FAIL" and bad["amt_diff"] == Decimal("0.01")
    assert pm.ratio(1, 0, 8) is None
    assert pm.ratio(8488, 100000, 8) == Decimal("0.08488000")


def test_t4_staging_ddl_mirrors_whitelist_and_enforces_guardrails():
    stg = (SCRIPTS / "sql" / "t4_risk_staging_ddl.sql").read_text(encoding="utf-8")
    whitelist = (ROOT / "docker" / "fin-pg" / "init" / "02_risk_mart_ddl.sql").read_text(encoding="utf-8")
    for t in ("ads_portfolio_risk_d", "dws_risk_segment_d", "ads_recon_check_d"):
        assert f"risk_staging.{t}_stg" in stg
        assert f"risk_mart.{t}" in whitelist
    assert re.search(r"apply_cnt\s+BIGINT NOT NULL CHECK \(apply_cnt >= 50\)", stg)
    assert "segment_type IN ('AGE_BAND', 'INCOME_BAND', 'EDUCATION', 'REGION_RATING')" in stg
    for sql in (stg, whitelist):
        code = "\n".join(line for line in sql.splitlines() if not line.strip().startswith("--")).lower()
        assert re.search(r"\bsk_id\w*", code) is None
        assert "customer_id" not in code
    assert "SYNTHETIC_HOME_CREDIT_SEED42" in stg and "模拟" in stg


def test_t4_acceptance_evidence_passes_all_checks():
    ev = load_evidence()
    assert ev.get("passed") is True, ev.get("errors")
    assert ev["batch_id"] == "T2-20261228-SEED42"
    assert ev["data_origin"] == ORIGIN and ev["evidence_label"] == LABEL
    failed = [c["name"] for c in ev["checks"] if not c["passed"]]
    assert not failed, f"failed checks: {failed}"


def test_t4_all_12_metrics_match_independent_recompute():
    ev = load_evidence()
    metrics = ev["metrics"]
    assert sorted(metrics.keys()) == [f"METRIC-{i:03d}" for i in range(1, 13)]
    for mid, m in metrics.items():
        assert m.get("pass") is True, f"{mid} failed: {m}"
    # exact zero diff on all numeric metrics
    for mid in ("METRIC-001", "METRIC-002", "METRIC-003", "METRIC-004", "METRIC-005",
                "METRIC-006", "METRIC-007", "METRIC-008", "METRIC-009"):
        assert Decimal(str(metrics[mid]["abs_diff"])) <= Decimal("0.000001")
    port = ev["spark_portfolio"]
    assert int(port["apply_cnt"]) == 100000 and int(port["default_cnt"]) == 8488
    assert Decimal(str(port["default_rate"])) == Decimal("0.08488000")
    assert port["data_origin"] == ORIGIN and port["evidence_label"] == LABEL


def test_t4_amount_and_row_invariants_zero_diff():
    inv = load_evidence()["invariants"]
    assert inv["application_rows"]["pass"] and inv["application_rows"]["expected"] == 100000
    assert inv["application_sum_amt_credit"]["pass"]
    assert inv["application_sum_amt_credit"]["diff"] == "0.00"
    assert inv["installments_sum_amt_payment"]["pass"]
    assert inv["installments_sum_amt_payment"]["diff"] == "0.00"
    assert inv["dwd_client_wide"]["pass"] and inv["dwd_client_wide"]["rows"] == 100000
    assert inv["sentinel_days_employed_rows"]["pass"]
    assert inv["sentinel_days_employed_rows"]["ods_sentinel_rows"] == 18005


def test_t4_sentinel_and_min_sample_audits():
    ev = load_evidence()
    chk = {c["name"]: c for c in ev["checks"]}
    s = chk["sentinel_365243_null_and_flag_audited"]
    assert s["passed"] and s["sentinel_rows"] == 18005 and s["sentinel_leak_rows"] == 0
    g = chk["segment_min_sample_50_and_4_allowed_dims"]
    assert g["passed"] and g["threshold"] == 50
    assert sorted(g["min_apply_cnt_by_dim"].keys()) == ["AGE_BAND", "EDUCATION", "INCOME_BAND", "REGION_RATING"]
    assert all(v >= 50 for v in g["min_apply_cnt_by_dim"].values())
    assert g["suppressed"] == [] and g["merged"] == []


def test_t4_idempotent_rerun_rows_amounts_hash():
    idem = load_evidence()["idempotency"]
    assert idem["all_same"] is True
    for t, rec in idem["tables"].items():
        assert rec["same"] and rec["hash_equal"] and rec["amount_sums_equal"], f"{t} not idempotent"
        assert rec["rows_run1"] == rec["rows_run2"]
    # ADS/DWS hashes exclude only the volatile publication timestamp
    for t in ("ads_portfolio_risk_d", "dws_risk_segment_d", "ads_recon_check_d"):
        assert idem["tables"][t]["hash_exclude_columns"] == ["as_of_ts"]
    assert load_evidence()["idempotency_hbase_buffer"]["same"] is True


def test_t4_fanout_counterexample_proves_preaggregation():
    fan = load_evidence()["fanout_counterexample"]
    assert fan["status"] == "SUCCEEDED" and len(fan["children"]) == 4
    truth = fan["truth"]
    assert truth["application_rows"] == 100000
    assert truth["application_sum_amt_credit"] == "701970899450.00"
    for child, c in fan["children"].items():
        assert c["naive_rows_inflated"] and c["naive_amt_inflated"], f"{child} naive join should inflate"
        assert c["naive_join_rows"] > 100000
        assert Decimal(c["naive_join_sum_amt_credit"]) > Decimal("701970899450.00")
        assert c["preagg_rows_equal_truth"] and c["preagg_amt_equal_truth"]
        assert c["preagg_join_rows"] == 100000
        assert c["preagg_sum_amt_diff"] == "0.00"


def test_t4_tuning_ab_real_metrics_and_equivalent_output():
    ev = load_evidence()
    table = {row["metric"]: row for row in ev["tuning_ab_table"]}
    for metric in ("Wall time (s)", "Spark stages (total)", "Shuffle write (bytes)",
                   "Shuffle read (bytes)", "Output Parquet files"):
        assert metric in table
        assert table[metric]["baseline"] is not None and table[metric]["optimized"] is not None
    assert table["Output Parquet files"]["baseline"] > table["Output Parquet files"]["optimized"]
    assert table["Output Parquet files"]["optimized"] == 1
    assert table["Output rows"]["baseline"] == table["Output rows"]["optimized"] == 18
    assert table["Output logical SHA-256"]["baseline"] == table["Output logical SHA-256"]["optimized"]
    assert table["Shuffle write (bytes)"]["optimized"] < table["Shuffle write (bytes)"]["baseline"]


def test_t4_hbase_profile_snapshot_evidence():
    ev = load_evidence()
    assert ev["hbase_init"]["status"] == "SUCCEEDED" and ev["hbase_init"]["has_cf"] is True
    assert ev["hbase_count_run1"] == 100000 and ev["hbase_count_run2"] == 100000
    v = ev["hbase_verify"]
    assert v["status"] == "SUCCEEDED" and v["sample_size"] >= 20
    assert v["mismatch_fields_total"] == 0 and v["labels_ok_in_samples"] is True
    assert v["cf_fields_per_row"] >= 20
    for s in v["sample_rows"][:20]:
        assert s["batch_id"] == "T2-20261228-SEED42"
        assert s["data_origin"] == ORIGIN and s["evidence_label"] == LABEL
        assert s["salt_bucket"] in range(16)


def test_t4_pg_staging_boundary_and_ledger():
    pg = load_evidence()["pg"]
    assert pg["risk_mart_tables"] == ["ads_portfolio_risk_d", "ads_recon_check_d", "dws_risk_segment_d"]
    assert all(v == 0 for v in pg["risk_mart_row_counts_after"].values())
    assert pg["skid_like_columns_in_whitelist_or_staging"] == 0
    assert pg["staging_segment_rows_below_50"] == 0 and pg["staging_recon_non_pass_rows"] == 0
    assert pg["staging_segment_dims"] == ["AGE_BAND", "EDUCATION", "INCOME_BAND", "REGION_RATING"]
    assert pg["staging"]["ads_portfolio_risk_d"]["rows"] == 1
    assert pg["staging"]["dws_risk_segment_d"]["rows"] == 18
    assert pg["staging"]["ads_recon_check_d"]["rows"] == 6
    ledger = pg["ledger_rows"]
    assert len(ledger) == 6
    assert sorted(r["job_name"] for r in ledger) == sorted(["spark_dwd", "spark_ads", "spark_hbase_profile"] * 2)
    assert all(r["status"] == "SUCCEEDED" and r["data_origin"] == ORIGIN and r["evidence_label"] == LABEL for r in ledger)
    for r in ledger:
        if r["job_name"] == "spark_dwd":
            assert int(r["rows_read"]) == 1574341 and int(r["rows_written"]) == 1574341
        if r["job_name"] == "spark_ads":
            assert int(r["rows_written"]) == 25
        if r["job_name"] == "spark_hbase_profile":
            assert int(r["rows_written"]) == 100000
    assert load_evidence()["role_isolation"]["risk_ro_staging_denied"] is True


def test_t4_memory_oom_derby_ods_git_hygiene():
    ev = load_evidence()
    mem = ev["memory"]
    assert mem["effective_peak_below_85pct"] is True
    assert mem["effective_peak_bytes"] < mem["threshold_85pct_bytes"]
    assert mem["fin_etl_mem_limit_bytes"] == 3758096384
    assert all(c["oom_killed"] is False for c in ev["containers_at_start"].values())
    assert all(c["oom_killed"] is False and c["status"] == "running" for c in mem["containers_at_end"].values())
    d = ev["derby_residue"]
    assert d["container_forbidden_found"] == [] and d["host_repo_forbidden_found"] == []
    assert ev["ods_untouched"]["same"] is True
    assert ev["git_hygiene"]["warehouse_gitignored"] is True
    assert ev["git_hygiene"]["tracked_warehouse_files"] == []
    assert ev["git_hygiene"]["status_warehouse"] == ""
    assert ev["governance_labels"]["all_outputs_synthetic_label"] is True


def test_t4_pytest_green_and_evidence_files_present():
    ev = load_evidence()
    pt = ev["pytest"]
    assert pt["rc"] == 0 and pt["failed_count"] == 0
    if pt.get("status") == "completed":
        assert pt["passed_count"] > 0
    for name in ("t4_pipeline_RUN1.json", "t4_pipeline_RUN2.json", "t4_reference_RUN1.json",
                 "t4_reference_RUN2.json", "t4_fanout_probe.json", "t4_bench_baseline.json",
                 "t4_bench_optimized.json", "t4_hbase_verify_RUN2.json", "t4_hbase_init.json"):
        p = ROOT / "logs" / name
        assert p.is_file(), f"missing evidence log: {p}"
    # detailed logs are labelled synthetic / mock
    pipe = json.loads((ROOT / "logs" / "t4_pipeline_RUN2.json").read_text(encoding="utf-8"))
    assert pipe["data_origin"] == ORIGIN and pipe["evidence_label"] == LABEL
    for job in ("spark_dwd", "spark_ads", "spark_hbase_profile"):
        assert pipe[job]["status"] == "SUCCEEDED"
        assert pipe[job]["gov_etl_run_id"]