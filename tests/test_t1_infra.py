"""T1 infrastructure contract tests for FinRisk-BigData-Platform.

Static tests only (no Docker daemon required):
  - Compose has exactly 7 services, mem_limit budget == 10.0 GiB, 127.0.0.1-only ports
  - fin-etl/fin-hbase Dockerfiles & configs encode the baked toolchain red lines
  - PG bootstrap DDL matches docs/bank_risk_metrics.md whitelist tables
  - .gitignore keeps .env / large data out while allowing logs/t*.json evidence
Live acceptance evidence (optional): logs/t1_infra_acceptance.json exists and passed.
"""
from __future__ import annotations

import json
import re
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import check_infra  # noqa: E402

COMPOSE = yaml.safe_load((ROOT / "docker" / "docker-compose.yml").read_text(encoding="utf-8"))
SERVICES = COMPOSE["services"]

EXPECTED_SERVICES = {
    "fin-pg",
    "fin-mssql",
    "fin-mongo",
    "fin-hbase",
    "fin-etl",
    "fin-api",
    "fin-web",
}
EXPECTED_MEM_GIB = {
    "fin-pg": 0.7,
    "fin-mssql": 2.0,
    "fin-mongo": 0.8,
    "fin-hbase": 1.5,
    "fin-etl": 3.5,
    "fin-api": 1.0,
    "fin-web": 0.5,
}
EXPECTED_PORTS = {
    "fin-pg": {"5433": 5432},
    "fin-mssql": {"1434": 1433},
    "fin-mongo": {"27018": 27017},
    "fin-hbase": {"16010": 16010, "9090": 9090, "8085": 8085},
    "fin-etl": {},
    "fin-api": {"8001": 8000},
    "fin-web": {"8081": 80},
}
GIB = 1024 ** 3


def test_compose_has_exactly_seven_services():
    assert set(SERVICES) == EXPECTED_SERVICES
    for name, svc in SERVICES.items():
        assert svc["container_name"] == name
    # No 8th residency (no independent ZK, Redis, Mage, etc.)
    assert len(SERVICES) == 7


@pytest.mark.parametrize("name", sorted(EXPECTED_SERVICES))
def test_mem_limit_per_service(name):
    actual = check_infra._parse_size_bytes(SERVICES[name]["mem_limit"])
    expected = int(round(EXPECTED_MEM_GIB[name] * GIB))
    assert abs(actual - expected) <= 4


def test_mem_limit_total_is_exactly_ten_gib():
    total = sum(check_infra._parse_size_bytes(SERVICES[n]["mem_limit"]) for n in EXPECTED_SERVICES)
    assert abs(total - 10 * GIB) <= 4 * len(EXPECTED_SERVICES)
    assert sum(EXPECTED_MEM_GIB.values()) == pytest.approx(10.0)


@pytest.mark.parametrize("name", sorted(EXPECTED_SERVICES))
def test_ports_bound_to_loopback_and_exact(name):
    port_map = {}
    for entry in SERVICES[name].get("ports") or []:
        host_ip, host_port, container_port = check_infra._parse_port_entry(entry)
        assert host_ip == "127.0.0.1", f"{name} publishes {entry!r} not on 127.0.0.1"
        port_map[str(host_port)] = container_port
    assert port_map == EXPECTED_PORTS[name]


def test_all_host_ports_exact_set_and_no_etl_port():
    host_ports = set()
    for svc in SERVICES.values():
        for entry in svc.get("ports") or []:
            _, hport, _ = check_infra._parse_port_entry(entry)
            host_ports.add(hport)
    assert host_ports == {5433, 1434, 27018, 16010, 9090, 8085, 8001, 8081}
    assert not SERVICES["fin-etl"].get("ports")
    # Forbidden previous-project default ports
    assert not host_ports & {5432, 1433, 27017, 2181}


def test_mongo_command_has_wired_tiger_cache_and_bind():
    cmd = SERVICES["fin-mongo"]["command"]
    assert isinstance(cmd, list)
    joined = " ".join(cmd)
    assert "--wiredTigerCacheSizeGB" in joined
    idx = cmd.index("--wiredTigerCacheSizeGB")
    assert cmd[idx + 1] == "0.25"
    assert "--bind_ip_all" in cmd


def test_mssql_memory_limit_and_accept_eula():
    env = SERVICES["fin-mssql"]["environment"]
    assert env["ACCEPT_EULA"] == "Y"
    assert env["MSSQL_PID"] == "Developer"
    assert str(env["MSSQL_MEMORY_LIMIT_MB"]) == "1408"


def test_hbase_env_and_no_separate_zookeeper():
    env = SERVICES["fin-hbase"]["environment"]
    assert env["HBASE_HEAPSIZE"] == "768M"
    assert str(env["HBASE_MANAGES_ZK"]).lower() == "true"
    # Built-in standalone ZK: no dedicated zookeeper service or 2181 mapping
    assert not any("zookeeper" in name or "zk" == name for name in SERVICES)
    assert "2181" not in " ".join(SERVICES["fin-hbase"]["ports"])


def test_env_example_exists_and_contains_no_real_secrets():
    text = (ROOT / "env.example").read_text(encoding="utf-8")
    for key in [
        "POSTGRES_USER",
        "POSTGRES_PASSWORD",
        "POSTGRES_DB",
        "FIN_RISK_RO_PASSWORD",
        "MSSQL_SA_PASSWORD",
        "MSSQL_MEMORY_LIMIT_MB",
        "MONGO_INITDB_ROOT_USERNAME",
        "MONGO_INITDB_ROOT_PASSWORD",
    ]:
        assert re.search(rf"^{key}=", text, re.M), f"env.example missing {key}"
    assert "CHANGE_ME" in text or "change_me" in text
    assert "FinRiskPg_Local_2026!" not in text
    assert "FinRisk_MsSql_2026!" not in text
    assert "FinRisk_Mongo_2026!" not in text


def test_env_and_large_artifacts_are_gitignored():
    def ignored(path: str) -> bool:
        proc = subprocess.run(
            ["git", "check-ignore", "-q", "--no-index", path],
            cwd=ROOT,
            capture_output=True,
            text=True,
        )
        return proc.returncode == 0

    assert ignored(".env")
    assert ignored("warehouse_hdfs/")
    assert ignored("chroma_db/")
    assert ignored("node_modules/")
    assert ignored("dist/")
    assert ignored("metastore_db/")
    assert ignored("derby.log")
    assert ignored("data/raw/application_train.csv")
    assert ignored("wheels/numpy.whl")
    # Evidence JSON must be tracked while ordinary run logs stay ignored.
    proc = subprocess.run(["git", "check-ignore", "-q", "--no-index", "logs/t1_infra_acceptance.json"], cwd=ROOT)
    assert proc.returncode != 0
    assert ignored("logs/run.log")


def test_fin_etl_dockerfile_bakes_toolchain_without_syntax_directive():
    text = (ROOT / "docker" / "fin-etl" / "Dockerfile").read_text(encoding="utf-8")
    assert not re.search(r"^\s*#\s*syntax\s*=", text, re.M)
    assert "FROM python:3.10-slim-bookworm" in text
    assert "openjdk-17-jre-headless" in text
    assert "apache-seatunnel-${SEATUNNEL_VERSION}-bin.tar.gz" in text
    assert "ca855b7934c375146cdaec9ff0f86e030350210b1391c4fbebea10d472008046b4ca7d05bc4decd5fd2e5f8e57bcde22de79f26ad21bf2d00efbc018c5b613d8" in text
    assert "sha512sum -c -" in text
    assert "install-plugin.sh" in text
    # Baked at build time only: no apt/pip install in CMD/ENTRYPOINT
    cmd_part = text.split("CMD", 1)[1] if "CMD" in text else ""
    assert "apt-get install" not in cmd_part and "pip install" not in cmd_part

    req = (ROOT / "docker" / "fin-etl" / "requirements.txt").read_text(encoding="utf-8")
    for needle in ["pyspark==3.5.3", "pyarrow==", "sqlglot==", "pytest=="]:
        assert needle in req, f"fin-etl requirements missing pinned {needle}"

    plugin_cfg = (ROOT / "docker" / "fin-etl" / "plugin_config").read_text(encoding="utf-8")
    for connector in ["connector-jdbc", "connector-mongodb", "connector-file-local", "connector-fake", "connector-console"]:
        assert connector in plugin_cfg


def test_fin_hbase_configs_encode_standalone_red_lines():
    env_text = (ROOT / "docker" / "fin-hbase" / "conf" / "hbase-env.sh").read_text(encoding="utf-8")
    assert "HBASE_HEAPSIZE=768M" in env_text
    assert "HBASE_MANAGES_ZK=true" in env_text

    site_text = (ROOT / "docker" / "fin-hbase" / "conf" / "hbase-site.xml").read_text(encoding="utf-8")
    assert "<name>hbase.cluster.distributed</name>" in site_text
    assert re.search(r"<name>hbase\.cluster\.distributed</name>\s*<value>false</value>", site_text)
    assert re.search(r"<name>hbase\.rest\.port</name>\s*<value>8085</value>", site_text)
    # REST WEB UI info port moved off 8085 to avoid colliding with hbase.rest.port
    assert re.search(r"<name>hbase\.rest\.info\.port</name>\s*<value>8086</value>", site_text)
    assert re.search(r"<name>hbase\.master\.info\.port</name>\s*<value>16010</value>", site_text)
    assert re.search(r"<name>hbase\.thrift\.port</name>\s*<value>9090</value>", site_text)
    assert "hbase.zookeeper.property.clientPort" in site_text

    dockerfile = (ROOT / "docker" / "fin-hbase" / "Dockerfile").read_text(encoding="utf-8")
    assert not re.search(r"^\s*#\s*syntax\s*=", dockerfile, re.M)
    assert "hbase-${HBASE_VERSION}-bin.tar.gz" in dockerfile
    assert "ARG HBASE_VERSION=2.6.7" in dockerfile
    assert "sha512sum -c -" in dockerfile


def test_sqlglot_pyarrow_pyspark_imports_in_fin_etl_image():
    """Static mirror of the runtime import contract (executed live in T1 acceptance)."""
    req = (ROOT / "docker" / "fin-etl" / "requirements.txt").read_text(encoding="utf-8")
    assert "pyspark==3.5.3" in req
    assert "pyarrow==18.1.0" in req
    assert "sqlglot==25.34.1" in req


def test_api_health_placeholders_exist():
    main_py = (ROOT / "api-service" / "app" / "main.py").read_text(encoding="utf-8")
    assert '"/health"' in main_py
    assert '"/healthz"' in main_py
    nginx = (ROOT / "web-dashboard" / "nginx.conf").read_text(encoding="utf-8")
    assert "location = /health" in nginx
    assert "location = /healthz" in nginx
    assert "fin-api:8000" in nginx


def test_pg_init_ddl_covers_three_whitelist_tables_and_risk_ro():
    metrics_doc = (ROOT / "docs" / "bank_risk_metrics.md").read_text(encoding="utf-8")
    whitelist = ["ads_portfolio_risk_d", "dws_risk_segment_d", "ads_recon_check_d"]
    for table in whitelist:
        assert table in metrics_doc
        assert table in (ROOT / "docker" / "fin-pg" / "init" / "02_risk_mart_ddl.sql").read_text(encoding="utf-8")

    gov_ddl = (ROOT / "docker" / "fin-pg" / "init" / "03_governance_ddl.sql").read_text(encoding="utf-8")
    assert "CREATE TABLE IF NOT EXISTS public.gov_etl_runs" in gov_ddl
    assert "failed_rule_ids" in gov_ddl and "JSONB" in gov_ddl
    assert "gov_quality_results" in gov_ddl

    grants = (ROOT / "docker" / "fin-pg" / "init" / "04_grants.sql").read_text(encoding="utf-8")
    for table in whitelist:
        assert f"risk_mart.{table}" in grants
    assert "GRANT SELECT ON TABLE" in grants
    assert "TO risk_ro" in grants
    assert "REVOKE ALL ON ALL TABLES IN SCHEMA risk_mart FROM risk_ro" in grants

    roles = (ROOT / "docker" / "fin-pg" / "init" / "01_create_roles.sh").read_text(encoding="utf-8")
    assert "NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT" in roles
    assert "default_transaction_read_only = on" in roles
    assert "statement_timeout = '5s'" in roles


def test_static_checker_passes():
    result = check_infra.static_checks()
    assert result["passed"], result["errors"]
    assert result["service_count"] == 7
    assert result["total_mem_limit_gib"] == pytest.approx(10.0, abs=1e-6)


def test_t1_acceptance_evidence_passed_if_present():
    evidence = ROOT / "logs" / "t1_infra_acceptance.json"
    if not evidence.exists():
        pytest.skip("T1 live acceptance evidence not generated yet")
    data = json.loads(evidence.read_text(encoding="utf-8"))
    assert data.get("passed") is True, data.get("errors")
    live = data["live"]
    assert live["passed"] is True
    assert len(live["containers"]) == 7
    for container in live["containers"]:
        assert container["running"] is True
        assert container["health"] == "healthy"
        assert container["oom_killed"] is False
        assert container["port_bindings"] == EXPECTED_PORTS[container["name"]]
        if container["name"] != "fin-etl":
            assert container["host_ip_set"] == ["127.0.0.1"]
    assert live["total_mem_limit_gib"] == pytest.approx(10.0, abs=1e-6)
    assert data.get("smokes", {}).get("all_passed") is True
    peak = data.get("stats_peak_during_smokes", {})
    assert set(peak.get("samples", {})) == set(EXPECTED_SERVICES)
    assert peak.get("total_peak_used_mib", 1e9) <= 9.2 * 1024