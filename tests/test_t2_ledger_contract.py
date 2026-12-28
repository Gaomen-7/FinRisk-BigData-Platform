"""T2 loader/reconciliation contract checks + live acceptance evidence validation."""
from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
LOGS = ROOT / "logs"


def test_loader_script_contract_static():
    src = (SCRIPTS / "load_t2_sources.py").read_text(encoding="utf-8")
    # fast bulk copy protocol + fixed point Decimal reconciliation
    assert "bulk_copy" in src
    assert "from decimal import Decimal" in src
    assert 'DECIMAL(38,2)' in src
    assert 'D("0.00")' in src
    assert "DELETE FROM core.[" in src
    assert "delete_many" in src
    # three sources & contract objects
    for token in ("fin_core", "fin_channel", "channel_events", "ux_channel_events_event_id",
                  "gov_etl_runs", "seed_source", "Latin1_General_100_CI_AS_SC_UTF8"):
        assert token in src, token
    # secrets never hardcoded
    assert "MSSQL_SA_PASSWORD" in src and "password=\"sa\"" not in src


def test_acceptance_script_contract_static():
    src = (SCRIPTS / "t2_acceptance.py").read_text(encoding="utf-8")
    for token in ("detect_data_source.py", "generate_home_credit.py", "load_t2_sources.py",
                  "SYNTHETIC_HOME_CREDIT_SEED42", "t2_acceptance.json", "RUN1", "RUN2"):
        assert token in src, token
    assert "same_seed_twice_identical" in src
    assert "row_counts_consistent" in src
    assert "amount_sums_consistent" in src


def test_t1_risk_ro_privilege_evidence_present():
    ev = json.loads((LOGS / "t1_infra_acceptance.json").read_text(encoding="utf-8"))
    assert ev["passed"] is True
    priv = ev["smokes"]["fin_pg"]["risk_ro_table_privileges"]
    assert priv["ok"] is True
    expected = {"ads_portfolio_risk_d", "dws_risk_segment_d", "ads_recon_check_d"}
    assert set(priv["matrix"]) == expected
    for table, matrix in priv["matrix"].items():
        assert matrix["SELECT"] is True
        for p in ("INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER"):
            assert matrix[p] is False, f"{table}:{p} must be false"
    assert sorted(priv["role_table_grants"]) == sorted(f"risk_mart.{t}|SELECT" for t in expected)


def test_t2_acceptance_evidence_contract():
    ev_path = LOGS / "t2_acceptance.json"
    assert ev_path.is_file(), "logs/t2_acceptance.json missing - run scripts/t2_acceptance.py first"
    ev = json.loads(ev_path.read_text(encoding="utf-8"))
    assert ev["passed"] is True, ev.get("errors")
    assert ev["errors"] == []
    assert ev["batch_id"] == "T2-20261228-SEED42"
    assert ev["data_origin"] == "SYNTHETIC_HOME_CREDIT_SEED42"
    assert ev["evidence_label"] == "模拟"
    assert ev["seed"] == 42
    # source detection recorded (not found -> fallback generator)
    assert ev["source_detection"]["found"] is False
    # input manifest
    sm = ev["source_manifest"]
    assert sm["applications"] >= 100000
    tables = ["application", "bureau", "previous_application", "installments_payments"]
    assert set(sm["tables"]) == set(tables)
    assert sm["tables"]["application"]["rows"] == sm["applications"]
    for t in tables:
        assert sm["tables"][t]["rows"] > 0
        assert len(sm["tables"][t]["content_sha256"]) == 64
    assert sm["channel_events"]["rows"] > 0
    # generator log labels
    gen = ev["generator"]
    assert gen["exit_code"] == 0
    assert "SYNTHETIC_HOME_CREDIT_SEED42" in gen["first_line"] and "模拟" in gen["first_line"]
    assert "SYNTHETIC_HOME_CREDIT_SEED42" in gen["last_line"] and "模拟" in gen["last_line"]
    # determinism
    det = ev["determinism"]
    assert det["checked"] is True
    assert det["same_seed_twice_identical"] is True
    assert all(det["table_content_equal"].values())
    assert det["channel_events_content_equal"] is True
    assert det["different_seed_changes_hash"] is True
    # runs
    for tag in ("RUN1", "RUN2"):
        rr = ev["runs"][tag]["result"]
        assert ev["runs"][tag]["exit_code"] == 0
        assert rr["passed"] is True
        assert rr["errors"] == []
        assert rr["data_origin"] == "SYNTHETIC_HOME_CREDIT_SEED42"
        assert rr["evidence_label"] == "模拟"
        for t in tables:
            r = rr["mssql_reconciliation"][t]
            assert r["input_rows"] == r["loaded_rows"] == sm["tables"][t]["rows"]
            assert r["row_diff"] == 0
            assert r["pk_unique_loaded"] is True
            assert r["label_mismatch_rows"] == 0
            for f, a in r["amounts"].items():
                assert a["input_sum"] == a["db_sum"]
                assert a["diff"] == "0.00"
                assert a["abs_diff"] == "0.00"
                assert a["match"] is True
            if t == "application":
                assert r["invalid_target_or_credit_rows"] == 0
        mg = rr["mongo_reconciliation"]
        assert mg["input_docs"] == mg["loaded_docs"] == sm["channel_events"]["rows"]
        assert mg["row_diff"] == 0
        assert mg["distinct_event_ids"] == mg["loaded_docs"]
        assert mg["unique_index_ok"] is True
        assert mg["orphan_sk_id_curr"] == 0
        assert mg["label_mismatch_docs"] == 0
        assert rr["pg"]["status"] == "SUCCEEDED"
        assert rr["pg"]["exit_code"] == 0
        assert rr["pg"]["rows_read"] == rr["pg"]["rows_written"]
    # rerun consistency
    rc = ev["rerun_consistency"]
    assert rc["row_counts_consistent"] is True
    assert rc["amount_sums_consistent"] is True
    assert rc["mongo_docs_consistent"] is True
    assert rc["pg_two_attempts_tracked"] is True
    # explicit credit / repayment fixed-point zero diff
    rs = ev["reconciliation_summary"]
    assert rs["credit_amount"]["table"] == "application"
    assert rs["credit_amount"]["field"] == "AMT_CREDIT"
    assert rs["credit_amount"]["diff"] == "0.00"
    assert rs["repayment_amount"]["table"] == "installments_payments"
    assert rs["repayment_amount"]["field"] == "AMT_PAYMENT"
    assert rs["repayment_amount"]["diff"] == "0.00"
    assert rs["mongo"]["unique_index_name"] == "ux_channel_events_event_id"
    # drill sandbox isolated
    sb = ev["drill_sandbox"]
    assert sb["sandbox_only"] is True
    assert sb["data_origin"] == "DRILL_FAULT_SAMPLE"
    assert sb["loaded_into_main_batch"] is False
    assert ev["gitignore_csv_blocked"] is True