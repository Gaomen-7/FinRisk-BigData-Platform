"""T3 contract tests: SeaTunnel Zeta ODS ingest, masking, reconciliation, idempotency, ledger.

These tests validate the committed job templates/orchestrator plus the acceptance evidence
produced by scripts/t3_acceptance.py (logs/t3_acceptance.json). They never read secrets
or production whitelist data.
"""
from __future__ import annotations

import hashlib
import json
import sys
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TEMPLATES = ROOT / "seatunnel" / "jobs"
EVIDENCE_PATH = ROOT / "logs" / "t3_acceptance.json"
BATCH_ID = "T2-20261228-SEED42"
ORIGIN = "SYNTHETIC_HOME_CREDIT_SEED42"
LABEL = "模拟"
EXPECTED_ROWS = {
    "application": 100000,
    "bureau": 257086,
    "previous_application": 190284,
    "installments_payments": 827372,
    "channel_events": 199599,
}
EXPECTED_MASKS = {
    "application": ["SK_ID_CURR"],
    "bureau": ["SK_ID_CURR", "SK_ID_BUREAU"],
    "previous_application": ["SK_ID_PREV", "SK_ID_CURR"],
    "installments_payments": ["SK_ID_PREV", "SK_ID_CURR"],
    "channel_events": ["event_id", "SK_ID_CURR"],
}
EXPECTED_AMOUNTS = {
    "application": {
        "AMT_CREDIT": "701970899450.00",
        "AMT_ANNUITY": "43643678502.41",
        "AMT_INCOME_TOTAL": "171589800450.00",
        "AMT_GOODS_PRICE": "596330877145.05",
    },
    "bureau": {
        "AMT_CREDIT_SUM": "263390144239.28",
        "AMT_CREDIT_SUM_DEBT": "69539398460.33",
        "AMT_CREDIT_SUM_LIMIT": "65695271609.99",
        "AMT_CREDIT_SUM_OVERDUE": "159560249.00",
        "AMT_CREDIT_MAX_OVERDUE": "662108782.00",
        "AMT_ANNUITY": "2990095506.00",
    },
    "previous_application": {
        "AMT_ANNUITY": "16777067105.48",
        "AMT_APPLICATION": "290601626225.00",
        "AMT_CREDIT": "191070429285.00",
        "AMT_DOWN_PAYMENT": "23603803668.26",
        "AMT_GOODS_PRICE": "278978389216.00",
    },
    "installments_payments": {
        "AMT_INSTALMENT": "102950855450.30",
        "AMT_PAYMENT": "89909234717.14",
    },
    "channel_events": {},
}


def load_evidence() -> dict:
    assert EVIDENCE_PATH.is_file(), f"missing T3 acceptance evidence: {EVIDENCE_PATH}"
    return json.loads(EVIDENCE_PATH.read_text(encoding="utf-8"))


def test_t3_job_templates_are_fixed_and_masked():
    assert sorted(p.name for p in TEMPLATES.glob("ods_*.conf")) == sorted(
        f"ods_{t}.conf" for t in EXPECTED_ROWS
    )
    for table in EXPECTED_ROWS:
        text = (TEMPLATES / f"ods_{table}.conf").read_text(encoding="utf-8")
        # SeaTunnel Zeta local batch + LocalFile Parquet sink with staging/tmp placeholders
        assert "job.mode = \"BATCH\"" in text
        assert "parallelism = 1" in text
        assert "LocalFile {" in text
        assert 'file_format_type = "parquet"' in text
        assert "__STAGING_PATH__" in text and "__TMP_PATH__" in text
        # Calcite masking inside the SeaTunnel link, salt version fixed
        assert "Calcite {" in text
        assert "MASK_HASH('finrisk-hash-v1:' ||" in text
        for col in EXPECTED_MASKS[table]:
            assert f"AS {col.lower()}" in text
        assert "risk_mart" not in text.lower()
        # no real credential in committed template
        if table == "channel_events":
            assert "MongoDB {" in text
            assert 'database = "fin_channel"' in text
            assert 'collection = "channel_events"' in text
            assert "match.query" in text and "batch_id" in text
            assert "__MONGO_URI__" in text
            assert "schema = {" in text and "fields {" in text
            for f in ("event_id", "SK_ID_CURR", "batch_id", "data_origin", "evidence_label"):
                assert f"{f} =" in text
            assert "password = " not in text
        else:
            assert "Jdbc {" in text
            assert "com.microsoft.sqlserver.jdbc.SQLServerDriver" in text
            assert f"core.[{table}]" in text
            assert "WHERE batch_id = '__BATCH_ID__'" in text
            assert "__MSSQL_SA_PASSWORD__" in text
            assert 'password = "__MSSQL_SA_PASSWORD__"' in text
    # Mongo event_id and SK_ID_CURR are both masked
    mongo = (TEMPLATES / "ods_channel_events.conf").read_text(encoding="utf-8")
    assert "MASK_HASH('finrisk-hash-v1:' || event_id) AS event_id" in mongo
    assert "MASK_HASH('finrisk-hash-v1:' || CAST(sk_id_curr AS VARCHAR(64))) AS sk_id_curr" in mongo


def test_t3_orchestrator_is_real_seatunnel_not_pandas_or_pyspark():
    src = (ROOT / "scripts" / "run_t3_ingest.py").read_text(encoding="utf-8")
    assert "/opt/seatunnel/bin/seatunnel.sh" in src
    assert '"-e", "local"' in src
    assert "subprocess.run" in src
    low = src.lower()
    for forbidden in ("import pandas", "import pyspark", "from pyspark", "read_sql", "spark.read"):
        assert forbidden not in low, f"forbidden fake-ingest dependency: {forbidden}"
    # T3 only writes PG governance ledger (gov_etl_runs), never risk_mart.*
    assert "INSERT INTO public.gov_etl_runs" in src
    assert "UPDATE public.gov_etl_runs" in src
    assert "risk_mart" not in low
    # masking salt + staging->target atomic rename are explicit in code
    assert 'HASH_SALT = "finrisk-hash-v1:"' in src
    assert "os.rename(staging_table, target)" in src
    assert "_SUCCESS" in src and "manifest.json" in src


def test_t3_masking_hash_and_config_helpers(tmp_path):
    sys.path.insert(0, str(ROOT / "scripts"))
    import run_t3_ingest as ingest  # noqa: WPS433

    exp_curr = hashlib.sha256(b"finrisk-hash-v1:100001").hexdigest()
    assert ingest.expected_hash_for_key("application", "SK_ID_CURR", 100001) == exp_curr
    assert ingest.expected_hash_for_key("channel_events", "SK_ID_CURR", 100001) == exp_curr
    exp_event = hashlib.sha256(b"finrisk-hash-v1:EVT-T2-20261228-SEED42-00000001").hexdigest()
    assert ingest.expected_hash_for_key("channel_events", "event_id", "EVT-T2-20261228-SEED42-00000001") == exp_event
    assert ingest.json_safe(Decimal("123.40")) == "123.40"
    env = {"MSSQL_SA_PASSWORD": 'p@ss"word', "MONGO_INITDB_ROOT_USERNAME": "root",
           "MONGO_INITDB_ROOT_PASSWORD": "mongo pw", "MONGO_HOST": "fin-mongo", "MONGO_PORT": "27017"}
    tpl = 'password = "__MSSQL_SA_PASSWORD__"\nuri = "__MONGO_URI__"\npath = "__STAGING_PATH__"\ntmp = "__TMP_PATH__"\nq="__BATCH_ID__"'
    rendered = ingest.render_config(tpl, BATCH_ID, tmp_path / "stg", tmp_path / "tmp", env)
    assert "__" not in rendered
    assert r'p@ss\"word' in rendered
    assert "mongodb://root:mongo+pw@fin-mongo:27017/?authSource=admin" in rendered
    assert str(tmp_path / "stg") in rendered and BATCH_ID in rendered
    tpls = {t: (TEMPLATES / f"ods_{t}.conf").read_text(encoding="utf-8") for t in EXPECTED_ROWS}
    h1 = ingest.config_hash(tpls, BATCH_ID, "schedule-hash")
    h2 = ingest.config_hash(tpls, BATCH_ID, "schedule-hash")
    assert h1 == h2 and len(h1) == 64


def test_t3_acceptance_passed_and_labels_preserved():
    ev = load_evidence()
    assert ev["passed"] is True and ev["errors"] == []
    assert ev["batch_id"] == BATCH_ID
    assert ev["data_origin"] == ORIGIN and ev["evidence_label"] == LABEL and ev["seed"] == 42
    assert ev["config_hash"] and len(ev["config_hash"]) == 64
    assert len(ev["job_configs"]["files"]) == 5
    assert ev["idempotency"]["no_duplication_total_rows"] is True
    assert ev["idempotency"]["total_rows_run1"] == ev["idempotency"]["total_rows_run2"] == 1574341


def test_t3_runs_use_real_seatunnel_exit0_and_expected_stats():
    ev = load_evidence()
    for tag, expected_replaced in (("RUN1", False), ("RUN2", True)):
        run = ev["runs"][tag]
        assert run["exit_code"] == 0 and run["result"]["passed"] is True
        assert run["result"]["errors"] == []
        assert len(run["result"]["jobs"]) == 5
        for table, expected_rows in EXPECTED_ROWS.items():
            j = run["result"]["jobs"][table]
            assert j["exit_code"] == 0
            assert j["final_state"] == "FINISHED"
            assert str(j["job_id"]).isdigit()
            assert j["elapsed_sec"] > 0
            assert "Apache SeaTunnel 3.1.0 Zeta" in j["engine"]
            assert "seatunnel.sh -e local" in j["engine"]
            assert j["config_template"] == f"seatunnel/jobs/ods_{table}.conf"
            assert j["statistics"] == {
                "total_read_count": expected_rows,
                "total_write_count": expected_rows,
                "total_failed_count": 0,
            }
            pub = j["publish"]
            assert pub["mechanism"] == "staging_rename_atomic_replace"
            assert pub["staging_visible_to_consumers"] is False
            assert pub["replaced_existing_partition"] is expected_replaced
            assert j["staging"]["rows"] == expected_rows
            assert j["staging"]["mask_format_bad_rows"] == 0
    jids1 = {str(ev["runs"]["RUN1"]["result"]["jobs"][t]["job_id"]) for t in EXPECTED_ROWS}
    jids2 = {str(ev["runs"]["RUN2"]["result"]["jobs"][t]["job_id"]) for t in EXPECTED_ROWS}
    assert len(jids1 | jids2) == 10 and jids1.isdisjoint(jids2)


def test_t3_row_and_fixed_point_amount_reconciliation_zero_diff():
    ev = load_evidence()
    for tag in ("RUN1", "RUN2"):
        res = ev["runs"][tag]["result"]
        rec = res["reconciliation"]
        assert rec["all_row_diff_zero"] is True and rec["all_amount_diff_zero"] is True
        assert rec["total_rows"] == rec["expected_total_rows"] == 1574341
        assert rec["total_diff_ods_minus_t2"] == 0
        for table, expected_rows in EXPECTED_ROWS.items():
            row = rec["tables"][table]
            assert row["source_rows"] == row["t2_expected_rows"] == row["ods_rows"] == expected_rows
            assert row["diff_ods_minus_source"] == 0 and row["diff_ods_minus_t2"] == 0
            assert row["match"] is True
        amounts = {(a["table"], a["field"]): a for a in rec["amounts"]}
        total_fields = sum(len(v) for v in EXPECTED_AMOUNTS.values())
        assert len(amounts) == total_fields == 17
        for table, fields in EXPECTED_AMOUNTS.items():
            for field, expected_sum in fields.items():
                a = amounts[(table, field)]
                assert a["source_sum"] == a["t2_sum"] == a["ods_sum"] == expected_sum
                assert a["diff_ods_minus_source"] == "0.00"
                assert a["diff_ods_minus_t2"] == "0.00"
                assert a["abs_diff"] == "0.00" and a["match"] is True
        # explicit headline sums required by T3
        assert amounts[("application", "AMT_CREDIT")]["ods_sum"] == "701970899450.00"
        assert amounts[("installments_payments", "AMT_PAYMENT")]["ods_sum"] == "89909234717.14"


def test_t3_masking_output_has_no_plaintext_and_join_keys_consistent():
    ev = load_evidence()
    mv = ev["masking"]
    for table in EXPECTED_ROWS:
        m = mv["masking"][table]
        assert m["masked_fields"] == EXPECTED_MASKS[table]
        assert m["masked_fields_physical"] == [c.lower() for c in EXPECTED_MASKS[table]]
        assert m["mask_format_bad_rows"] == 0 and m["mask_null_rows"] == 0
        assert m["all_samples_match"] is True
        assert m["plaintext_sample_leak_count"] == 0
        assert m["samples"], f"{table}: missing before/after masking samples"
        for s in m["samples"]:
            assert s["salt_version"] == "finrisk-hash-v1"
            assert len(s["after_sha256"]) == 64
            assert s["present_in_ods"] is True and s["plaintext_value_in_ods"] is False
            assert s["before"] and s["after_sha256"]
            if s["field"] == "event_id":
                payload = "finrisk-hash-v1:" + str(s["before"])
            else:
                payload = "finrisk-hash-v1:" + str(int(s["before"]))
            assert s["after_sha256"] == hashlib.sha256(payload.encode("utf-8")).hexdigest()
        dm = mv["distinct_match_source"][table]
        assert dm and all(dm.values())
        assert all(int(v) == 0 for v in mv["join_orphans"][table].values())
    # same customer key hashes identically across MSSQL tables and Mongo channel events
    sample_hashes = {}
    for table, m in mv["masking"].items():
        for s in m["samples"]:
            if s["field"] == "SK_ID_CURR" and s["before"] == "100001":
                sample_hashes[table] = s["after_sha256"]
    assert len(sample_hashes) == 5 and len(set(sample_hashes.values())) == 1
    # and no plaintext original identifier appears as a parquet masked value set member
    for table in EXPECTED_ROWS:
        assert mv["masking"][table]["plaintext_sample_leak_count"] == 0


def test_t3_run1_run2_partition_idempotency():
    ev = load_evidence()
    idem = ev["idempotency"]
    assert idem["all_rows_equal"] is True
    assert idem["all_amounts_equal"] is True
    assert idem["all_logical_hash_equal"] is True
    assert idem["no_duplication_total_rows"] is True
    assert idem["total_rows_run1"] == idem["total_rows_run2"] == 1574341
    assert idem["all_job_ids_distinct_across_runs"] is True
    for table, expected_rows in EXPECTED_ROWS.items():
        v = idem["per_table"][table]
        assert v["rows_run1"] == v["rows_run2"] == expected_rows
        assert v["rows_equal"] is True
        assert v["amount_sums_run1"] == v["amount_sums_run2"]
        assert v["amount_sums_equal"] is True
        assert v["logical_content_sha256_run1"] == v["logical_content_sha256_run2"]
        assert len(v["logical_content_sha256_run1"]) == 64
        assert v["logical_hash_equal"] is True
        assert v["partition_replaced_on_run2"] is True
        assert v["file_count_run1"] == v["file_count_run2"] == 1
    # Mongo output bytes are fully deterministic; MSSQL files may differ in physical row order/footer,
    # therefore the order-independent row-level logical hash is the authoritative equality proof.
    assert idem["per_table"]["channel_events"]["parquet_set_sha256_equal"] is True


def test_t3_ods_final_layout_clean_and_success_markers():
    ev = load_evidence()
    ods = ev["ods_final_state"]
    assert ods["top_level_entries"] == sorted(EXPECTED_ROWS)
    assert ods["unexpected_residue"] == []
    assert ods["no_tmp_or_staging_residue"] is True
    for table in EXPECTED_ROWS:
        p = ods["partitions"][table]
        assert p["batch_dirs"] == [f"batch_id={BATCH_ID}"]
        assert p["has_success"] is True and p["has_manifest"] is True
        assert p["parquet_file_count"] == 1


def test_t3_pg_ledger_two_succeeded_and_whitelist_untouched():
    ev = load_evidence()
    pg = ev["pg_ledger"]
    assert pg["two_succeeded"] is True and pg["labels_preserved"] is True
    rows = pg["selected_rows"]
    assert len(rows) == 2
    run_ids = {r["run_id"] for r in rows}
    assert run_ids == set(ev["pg_ledger"]["run_ids"])
    assert len(run_ids) == 2
    for r in rows:
        assert r["job_name"] == "seatunnel_ingest"
        assert r["status"] == "SUCCEEDED" and r["exit_code"] == 0
        assert r["data_origin"] == ORIGIN and r["evidence_label"] == LABEL
        assert r["batch_id"] == BATCH_ID
        assert r["rows_read"] == r["rows_written"] == 1574341
        assert r["quality_status"] == "PASS"
        assert r["config_hash"] == ev["config_hash"]
        assert r["started_at"] and r["finished_at"]
    assert pg["risk_mart_row_counts_pre"] == pg["risk_mart_row_counts_post"]
    assert pg["risk_mart_untouched"] is True
    assert all(v == 0 for v in pg["risk_mart_row_counts_pre"].values())


def test_t3_memory_and_oom_redlines():
    ev = load_evidence()
    mem = ev["memory"]
    assert mem["fin_etl_mem_limit_bytes"] == int(3.5 * 1024 ** 3)
    assert mem["threshold_85pct_bytes"] == int(int(3.5 * 1024 ** 3) * 0.85)
    assert mem["effective_peak_below_85pct"] is True
    assert 0 < mem["effective_peak_bytes"] < mem["threshold_85pct_bytes"]
    assert mem["fin_etl_sampled_peak_bytes"] < mem["threshold_85pct_bytes"]
    assert mem["memory_samples_run1"] > 0 and mem["memory_samples_run2"] > 0
    c = ev["containers_final"]
    assert c["all_oom_killed_false"] is True
    assert c["all_running"] is True
    assert len(c["containers"]) == 7
    assert c["total_memory_limit_bytes"] == 10 * 1024 ** 3 - 1  # Docker 0.7g floor: T1 10 GiB - 1 B
    assert c["total_memory_limit_gib"] == 10.0
    for name in ("fin-pg", "fin-mssql", "fin-mongo", "fin-hbase", "fin-etl", "fin-api", "fin-web"):
        assert c["containers"][name]["oom_killed"] is False