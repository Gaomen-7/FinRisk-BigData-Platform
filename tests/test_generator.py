"""T2 contract tests: schema, detect_data_source, deterministic seed=42 generator, drill sandbox."""
from __future__ import annotations

import csv
import json
import subprocess
import sys
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
sys.path.insert(0, str(SCRIPTS))

from home_credit_common import (  # noqa: E402
    TABLE_ORDER,
    column_names,
    load_schema,
    schema_hash,
)

SCHEMA = load_schema()


def gen(tmp_path: Path, apps: int = 120, seed: int = 42, batch: str = "TEST-SEED42",
        extra: list[str] | None = None, name: str = "out") -> tuple[Path, subprocess.CompletedProcess]:
    out = tmp_path / name
    cmd = [sys.executable, str(SCRIPTS / "generate_home_credit.py"),
           "--output-dir", str(out), "--applications", str(apps),
           "--seed", str(seed), "--batch-id", batch] + (extra or [])
    proc = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", timeout=180)
    assert proc.returncode == 0, proc.stderr
    return out, proc


# ---------------- schema contract ----------------
def test_schema_contract_counts_and_keys():
    assert len(SCHEMA["tables"]["application"]["columns"]) == 122
    assert len(SCHEMA["tables"]["bureau"]["columns"]) == 17
    assert len(SCHEMA["tables"]["previous_application"]["columns"]) == 37
    assert len(SCHEMA["tables"]["installments_payments"]["columns"]) == 8
    assert sum(len(SCHEMA["tables"][t]["columns"]) for t in TABLE_ORDER) == 184

    assert SCHEMA["tables"]["application"]["primary_key"] == ["SK_ID_CURR"]
    assert SCHEMA["tables"]["bureau"]["primary_key"] == ["SK_ID_BUREAU"]
    assert SCHEMA["tables"]["previous_application"]["primary_key"] == ["SK_ID_PREV"]
    assert SCHEMA["tables"]["installments_payments"]["primary_key"] == [
        "SK_ID_PREV", "NUM_INSTALMENT_NUMBER", "NUM_INSTALMENT_VERSION"]

    # FKs
    assert SCHEMA["tables"]["bureau"]["foreign_keys"][0]["columns"] == ["SK_ID_CURR"]
    assert SCHEMA["tables"]["previous_application"]["foreign_keys"][0]["columns"] == ["SK_ID_CURR"]
    inst_fks = [fk["columns"] for fk in SCHEMA["tables"]["installments_payments"]["foreign_keys"]]
    assert ["SK_ID_CURR"] in inst_fks and ["SK_ID_PREV"] in inst_fks

    # amount fields
    assert "AMT_CREDIT" in SCHEMA["tables"]["application"]["amount_fields"]
    assert SCHEMA["tables"]["application"]["credit_amount_field"] == "AMT_CREDIT"
    assert "AMT_PAYMENT" in SCHEMA["tables"]["installments_payments"]["amount_fields"]
    assert SCHEMA["tables"]["installments_payments"]["repayment_amount_field"] == "AMT_PAYMENT"
    assert SCHEMA["tables"]["bureau"]["amount_fields"]

    # enums / units
    cols = {c["name"]: c for c in SCHEMA["tables"]["application"]["columns"]}
    assert cols["TARGET"]["enum"] == [0, 1]
    assert cols["AMT_CREDIT"]["unit"] == "amount"
    assert cols["DAYS_BIRTH"]["unit"] == "days"
    prev_cols = {c["name"]: c for c in SCHEMA["tables"]["previous_application"]["columns"]}
    assert prev_cols["NAME_CONTRACT_STATUS"]["enum"] == ["Approved", "Refused", "Canceled", "Unused offer"]
    assert prev_cols["NAME_YIELD_GROUP"]["enum"] == ["low_normal", "middle", "high", "XNA"]
    for t in TABLE_ORDER:
        for c in SCHEMA["tables"][t]["columns"]:
            assert c["kaggle_dtype"] in ("int64", "float64", "object")
            assert c["sql_type"]
            assert isinstance(c["nullable"], bool)
            assert c["unit"]

    # source ownership (HLD 4.1 / 5.1 S0): 4 core tables in MSSQL, channel events in Mongo, ledger in PG
    own = SCHEMA["source_ownership"]
    assert set(own["fin-mssql"]["tables"]) == set(TABLE_ORDER)
    assert own["fin-mongo"]["collection"] == "channel_events"
    assert own["fin-mongo"]["unique_index"] == "ux_channel_events_event_id"
    assert own["fin-pg"]["ledger_table"] == "gov_etl_runs"


# ---------------- detect_data_source ----------------
def write_headers_only(dirpath: Path, schema: dict, app_name: str = "application_train.csv"):
    for t in TABLE_ORDER:
        cols = column_names(schema, t)
        fname = app_name if t == "application" else schema["tables"][t]["kaggle_source_filename"]
        with open(dirpath / fname, "w", encoding="utf-8", newline="") as fh:
            w = csv.writer(fh, lineterminator="\n")
            w.writerow(cols)
            if t == "application":
                row = [""] * len(cols)
                row[cols.index("SK_ID_CURR")] = "1"
                w.writerow(row)


def test_detect_missing_dir_exit_10(tmp_path):
    r = subprocess.run([sys.executable, str(SCRIPTS / "detect_data_source.py"),
                        "--csv-dir", str(tmp_path / "nope")], capture_output=True, text=True, encoding="utf-8")
    assert r.returncode == 10
    data = json.loads(r.stdout)
    assert data["found"] is False
    assert data["files"] == {}


def test_detect_valid_kaggle_set(tmp_path):
    d = tmp_path / "kaggle"
    d.mkdir()
    write_headers_only(d, SCHEMA)
    out = tmp_path / "manifest.json"
    r = subprocess.run([sys.executable, str(SCRIPTS / "detect_data_source.py"),
                        "--csv-dir", str(d), "--manifest-out", str(out)],
                       capture_output=True, text=True, encoding="utf-8")
    assert r.returncode == 0, r.stdout
    m = json.loads(out.read_text(encoding="utf-8"))
    assert m["found"] is True
    assert m["data_origin"] == "KAGGLE_HOME_CREDIT"
    assert m["evidence_label"] == "实测"
    assert m["schema_hash"] == schema_hash(SCHEMA)
    assert set(m["files"]) == set(TABLE_ORDER)
    assert m["files"]["application"]["rows"] == 1
    assert m["files"]["application"]["filename"] == "application_train.csv"
    for f in m["files"].values():
        assert len(f["sha256"]) == 64
        assert f["header_equal_contract"] is True


def test_detect_bad_header_exit_11(tmp_path):
    d = tmp_path / "kaggle_bad"
    d.mkdir()
    write_headers_only(d, SCHEMA)
    p = d / "bureau.csv"
    p.write_text("SK_ID_CURR,SK_ID_BUREAU\n1,2\n", encoding="utf-8")
    r = subprocess.run([sys.executable, str(SCRIPTS / "detect_data_source.py"), "--csv-dir", str(d)],
                       capture_output=True, text=True, encoding="utf-8")
    assert r.returncode == 11
    m = json.loads(r.stdout)
    assert m["found"] is False
    assert m["invalid_header_tables"] == ["bureau"]


# ---------------- generator ----------------
def read_csv(path: Path):
    with open(path, "r", encoding="utf-8", newline="") as fh:
        r = csv.reader(fh)
        header = next(r)
        return header, list(r)


def test_generator_headers_rows_labels_and_determinism(tmp_path):
    out1, proc1 = gen(tmp_path, apps=120, name="a")
    out2, proc2 = gen(tmp_path, apps=120, name="b")
    m1 = json.loads((out1 / "manifest.json").read_text(encoding="utf-8"))
    m2 = json.loads((out2 / "manifest.json").read_text(encoding="utf-8"))

    assert m1["data_origin"] == "SYNTHETIC_HOME_CREDIT_SEED42"
    assert m1["evidence_label"] == "模拟"
    assert m1["seed"] == 42
    assert m1["applications"] == 120
    assert m1["schema_hash"] == schema_hash(SCHEMA)
    for t in TABLE_ORDER:
        assert m1["tables"][t]["rows"] >= 120 if t == "application" else m1["tables"][t]["rows"] > 0
        assert m1["tables"][t]["rows"] == m2["tables"][t]["rows"]
        assert m1["tables"][t]["content_sha256"] == m2["tables"][t]["content_sha256"]
        assert m1["tables"][t]["file_sha256"] == m2["tables"][t]["file_sha256"]
    assert m1["channel_events"]["rows"] == m2["channel_events"]["rows"]
    assert m1["channel_events"]["content_sha256"] == m2["channel_events"]["content_sha256"]
    assert m1["input_manifest_hash"] == m2["input_manifest_hash"]

    # first + last log line carry data_origin / evidence_label
    lines = [ln for ln in proc1.stdout.splitlines() if ln.strip()]
    first, last = lines[0], lines[-1]
    assert "SYNTHETIC_HOME_CREDIT_SEED42" in first and "模拟" in first
    assert "SYNTHETIC_HOME_CREDIT_SEED42" in last and "模拟" in last

    # different seed -> different content
    out3, _ = gen(tmp_path, apps=120, seed=43, name="c")
    m3 = json.loads((out3 / "manifest.json").read_text(encoding="utf-8"))
    assert m3["tables"]["application"]["content_sha256"] != m1["tables"]["application"]["content_sha256"]
    assert m3["seed"] == 43


def test_generator_schema_pk_fk_domain_rules(tmp_path):
    out, _ = gen(tmp_path, apps=150, name="d")
    schema = SCHEMA
    data = {}
    for t in TABLE_ORDER:
        path = out / schema["tables"][t]["csv_filename"]
        header, rows = read_csv(path)
        assert header == column_names(schema, t)
        data[t] = [dict(zip(header, r)) for r in rows]

    apps = data["application"]
    assert len(apps) == 150
    ids = [r["SK_ID_CURR"] for r in apps]
    assert len(set(ids)) == len(ids)
    app_ids = set(ids)
    for r in apps:
        assert r["TARGET"] in ("0", "1")
        assert Decimal(r["AMT_CREDIT"]) > 0
        assert Decimal(r["AMT_INCOME_TOTAL"]) > 0
        assert -36525 <= int(r["DAYS_BIRTH"]) <= -6570
        assert int(r["DAYS_EMPLOYED"]) == 365243 or int(r["DAYS_EMPLOYED"]) <= 0
        assert r["NAME_CONTRACT_TYPE"] in ("Cash loans", "Revolving loans")
        assert r["REGION_RATING_CLIENT"] in ("1", "2", "3")
        if r["AMT_ANNUITY"] != "":
            assert Decimal(r["AMT_ANNUITY"]) > 0

    # null rate checks per governance rules
    null_annuity = sum(1 for r in apps if r["AMT_ANNUITY"] == "")
    assert null_annuity / len(apps) <= 0.02
    assert sum(1 for r in apps if r["AMT_INCOME_TOTAL"] == "") / len(apps) <= 0.001

    # bureau
    b_ids = set()
    for r in data["bureau"]:
        assert r["SK_ID_CURR"] in app_ids
        assert r["SK_ID_BUREAU"] not in b_ids
        b_ids.add(r["SK_ID_BUREAU"])
        assert r["CREDIT_ACTIVE"] in ("Active", "Closed", "Sold", "Bad debt")
        assert int(r["CREDIT_DAY_OVERDUE"]) >= 0
        for f in ("AMT_CREDIT_SUM", "AMT_CREDIT_SUM_DEBT", "AMT_CREDIT_SUM_LIMIT", "AMT_CREDIT_SUM_OVERDUE"):
            if r[f] != "":
                assert Decimal(r[f]) >= 0

    # previous_application
    prev_ids = set()
    prev_curr = {}
    for r in data["previous_application"]:
        assert r["SK_ID_CURR"] in app_ids
        assert r["SK_ID_PREV"] not in prev_ids
        prev_ids.add(r["SK_ID_PREV"])
        prev_curr[r["SK_ID_PREV"]] = r["SK_ID_CURR"]
        assert r["NAME_CONTRACT_STATUS"] in ("Approved", "Refused", "Canceled", "Unused offer")
        assert Decimal(r["AMT_APPLICATION"]) > 0

    # installments_payments
    triples = set()
    for r in data["installments_payments"]:
        assert r["SK_ID_PREV"] in prev_ids
        assert r["SK_ID_CURR"] in app_ids
        assert r["SK_ID_CURR"] == prev_curr[r["SK_ID_PREV"]]
        key = (r["SK_ID_PREV"], r["NUM_INSTALMENT_NUMBER"], r["NUM_INSTALMENT_VERSION"])
        assert key not in triples
        triples.add(key)
        assert Decimal(r["AMT_INSTALMENT"]) > 0
        if r["AMT_PAYMENT"] != "":
            assert Decimal(r["AMT_PAYMENT"]) > 0
        if r["DAYS_ENTRY_PAYMENT"] != "":
            assert r["DAYS_INSTALMENT"] != ""

    # amount columns always two decimal places and sums match manifest
    m = json.loads((out / "manifest.json").read_text(encoding="utf-8"))
    for t in TABLE_ORDER:
        for f in schema["tables"][t]["amount_fields"]:
            total = sum(Decimal(r[f]) for r in data[t] if r[f] != "")
            assert total.quantize(Decimal("0.01")) == Decimal(m["tables"][t]["amount_sums"][f])
            for r in data[t]:
                if r[f] != "":
                    assert r[f].split(".")[1].__len__() == 2


def test_generator_channel_events(tmp_path):
    out, _ = gen(tmp_path, apps=100, name="ev", batch="TEST-EVT")
    docs = [json.loads(ln) for ln in (out / "channel_events.jsonl").read_text(encoding="utf-8").splitlines()]
    assert len(docs) >= 100
    ev_ids = [d["event_id"] for d in docs]
    assert len(set(ev_ids)) == len(ev_ids)
    enums = SCHEMA["channel_events"]["enums"]
    required = set(SCHEMA["channel_events"]["fields"])
    for d in docs:
        assert required <= set(d)
        assert d["batch_id"] == "TEST-EVT"
        assert d["data_origin"] == "SYNTHETIC_HOME_CREDIT_SEED42"
        assert d["evidence_label"] == "模拟"
        assert d["event_id"].startswith("EVT-TEST-EVT-")
        assert d["channel"] in enums["channel"]
        assert d["event_type"] in enums["event_type"]
        assert d["status"] in enums["status"]
        assert 100001 <= int(d["SK_ID_CURR"]) <= 100100


def test_fault_samples_only_in_drill_sandbox(tmp_path):
    out = tmp_path / "main"
    sandbox = tmp_path / "drill"
    cmd = [sys.executable, str(SCRIPTS / "generate_home_credit.py"),
           "--output-dir", str(out), "--applications", "30", "--seed", "42",
           "--batch-id", "TEST-SB", "--drill-sandbox", str(sandbox)]
    r = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8")
    assert r.returncode == 0, r.stderr
    assert (sandbox / "application_faults.csv").is_file()
    assert (sandbox / "bureau_orphan_faults.csv").is_file()
    sb = json.loads((sandbox / "drill_fault_manifest.json").read_text(encoding="utf-8"))
    assert sb["sandbox_only"] is True
    assert sb["data_origin"] == "DRILL_FAULT_SAMPLE"
    assert sb["evidence_label"] == "模拟"
    assert len(sb["fault_cases"]) >= 6
    # main dir contains only contract files: no fault files / sandbox markers
    main_files = sorted(p.name for p in out.iterdir())
    assert main_files == ["application.csv", "bureau.csv", "channel_events.jsonl",
                          "installments_payments.csv", "manifest.json", "previous_application.csv"]
    manifest = json.loads((out / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["data_origin"] == "SYNTHETIC_HOME_CREDIT_SEED42"
    assert "900001" not in (out / "application.csv").read_text(encoding="utf-8")

    # sandbox inside main output must be rejected
    bad = subprocess.run([sys.executable, str(SCRIPTS / "generate_home_credit.py"),
                          "--output-dir", str(out), "--applications", "5",
                          "--drill-sandbox", str(out / "nested")],
                         capture_output=True, text=True, encoding="utf-8")
    assert bad.returncode != 0


def test_generated_output_is_gitignored():
    r = subprocess.run(["git", "check-ignore", "-q", "warehouse_hdfs/landing/home_credit/T2-20261228-SEED42/application.csv"],
                       cwd=str(ROOT), capture_output=True, text=True)
    assert r.returncode == 0