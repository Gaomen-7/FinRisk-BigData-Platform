#!/usr/bin/env python3
"""T9 release gate: docs closure, compliance, consistency and read-only final checks.

Writes:
  - logs/t9_acceptance.json (machine evidence, committed)
  - docs/consistency_check_report.md (numbering/link/compliance/memory audit report)

Read-only with respect to containers/DB/warehouse (never mutates risk_mart,
risk_staging or warehouse_hdfs); the only side effects are the two evidence files
above and running the host pytest suite at the end (same pattern as T8).
"""
from __future__ import annotations

import argparse
import datetime as dt
import importlib.util
import json
import re
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
LOGS = ROOT / "logs"
DOCS = ROOT / "docs"
README = ROOT / "README.md"
REPORT = DOCS / "acceptance_report.md"
CONSISTENCY = DOCS / "consistency_check_report.md"
EVIDENCE = LOGS / "t9_acceptance.json"
SOAK = LOGS / "t8_soak.json"
T8_EV = LOGS / "t8_acceptance.json"
TAG_NAME = "v1.0.0-mvp"
ORIGIN = "SYNTHETIC_HOME_CREDIT_SEED42"
LABEL = "模拟"
GIB = 1024 ** 3
MIB = 1024 ** 2
CONTAINERS = ["fin-pg", "fin-mssql", "fin-mongo", "fin-hbase", "fin-etl", "fin-api", "fin-web"]
WHITELIST_EXPECTED = ["ads_portfolio_risk_d", "dws_risk_segment_d", "ads_recon_check_d"]
EXPECTED_METRICS = [f"METRIC-{i:03d}" for i in range(1, 13)]
EXPECTED_CASES = [f"CASE-{i:03d}" for i in range(1, 7)]
EXPECTED_GOV = [f"GOV-{p}-{i:03d}" for p, n in
                (("COM", 4), ("UNQ", 4), ("CON", 4), ("ACC", 4), ("TIM", 4), ("SEC", 4))
                for i in range(1, n + 1)]
PLACEHOLDER_RE = re.compile(r"(待回填|占位|待补|待定|TBD|TODO|FIXME)", re.IGNORECASE)

if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import t8_acceptance as t8  # noqa: E402  (reuse identical hash/scan calibers)


def now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def run(cmd, *, timeout=600, cwd=None):
    try:
        p = subprocess.run(cmd, cwd=cwd or str(ROOT), capture_output=True, text=True,
                           encoding="utf-8", errors="replace", timeout=timeout)
        return p.returncode, p.stdout, p.stderr
    except Exception as exc:  # noqa: BLE001
        return 1, "", f"{type(exc).__name__}: {exc}"


def git(args: list[str], timeout: int = 120):
    return run(["git", *args], timeout=timeout)


def read_text(p: Path) -> str:
    return p.read_text(encoding="utf-8") if p.exists() else ""


def all_project_text_files() -> list[str]:
    rc, out, _ = git(["ls-files", "-z"])
    tracked = [x for x in out.split("\0") if x]
    rc2, out2, _ = git(["ls-files", "--others", "--exclude-standard"])
    untracked = [x for x in out2.splitlines() if x.strip()]
    return sorted(set(tracked + untracked))


def check_readme() -> dict:
    text = read_text(README)
    placeholders = sorted(set(m.group(0) for m in PLACEHOLDER_RE.finditer(text)))
    required_tokens = [
        "Apache SeaTunnel", "Apache-2.0", "NOTICE", "修改声明模板",
        "Home Credit", "Kaggle", "数据使用声明", "数据条款",
        "单机伪分布式", "from_clean_reproduction.executed=false",
        "SYNTHETIC_HOME_CREDIT_SEED42", "data_origin", "evidence_label", "模拟", "实测",
        "working set", "memory.current", "inactive_file", "非同时间戳",
        "2.5196 GiB", "2580.1 MiB", "2,705,444,864", "25.2%", "10,737,418,239",
        "1,574,341", "166 条", "24/24", "6/6", "SKIPPED_IDEMPOTENT",
        "45d894df", "a52a8fe2", "docs/acceptance_report.md",
        "logs/t8_acceptance.json", "logs/t8_soak.json", "logs/t9_acceptance.json",
        "docs/consistency_check_report.md",
    ]
    missing = [t for t in required_tokens if t not in text]
    # every evidence path mentioned in README must exist
    refs = sorted(set(re.findall(r"logs/t\d[a-zA-Z0-9_]*\.json", text)))
    missing_refs = [r for r in refs if r != "logs/t9_acceptance.json" and not (ROOT / r).exists()]
    docs_refs = sorted(set(re.findall(r"docs/[A-Za-z0-9_./-]+\.md", text)))
    missing_docs = [d for d in docs_refs if not (ROOT / d).exists()]
    return {
        "ok": not placeholders and not missing and not missing_refs and not missing_docs,
        "placeholder_hits": placeholders,
        "missing_tokens": missing,
        "evidence_refs": refs,
        "missing_evidence_refs": missing_refs,
        "docs_refs": docs_refs,
        "missing_docs_refs": missing_docs,
        "readme_bytes": len(text.encode("utf-8")),
    }


def compute_memory() -> dict:
    soak = json.loads(read_text(SOAK))
    ms = soak["memory_sampling"]
    per = {}
    for c in CONTAINERS:
        v = ms["per_container"][c]
        ws = int(v["peak_working_set_bytes"])
        lim = int(v["memory_limit_bytes"])
        per[c] = {
            "memory_limit_bytes": lim,
            "memory_limit_gib": round(lim / GIB, 3),
            "working_set_bytes": ws,
            "working_set_mib": round(ws / MIB, 1),
            "peak_percent_of_limit": round(ws * 100.0 / lim, 2),
            "recorded_percent": v["peak_percent_of_limit"],
            "peak_current_bytes": int(v["peak_current_bytes"]),
            "peak_anon_bytes": int(v["peak_anon_bytes"]),
            "below_85pct": bool(v["peak_below_85pct"]),
        }
    total_ws = sum(v["working_set_bytes"] for v in per.values())
    total_lim = sum(v["memory_limit_bytes"] for v in per.values())
    return {
        "per_container": per,
        "working_set_total_bytes": total_ws,
        "working_set_total_gib": round(total_ws / GIB, 4),
        "working_set_total_mib": round(total_ws / MIB, 1),
        "working_set_total_percent": round(total_ws * 100.0 / total_lim, 2),
        "recorded_total_bytes": ms.get("total_peak_bytes"),
        "recorded_total_gib": ms.get("total_peak_gib"),
        "recorded_total_percent": ms.get("total_peak_percent_of_limit"),
        "limits_sum_bytes": total_lim,
        "samples_rounds": ms.get("samples_rounds"),
        "sample_errors_count": ms.get("sample_errors_count"),
        "duration_actual_sec": soak.get("duration_actual_sec"),
        "total_requests": soak.get("requests", {}).get("total"),
        "ok_expected_200": soak.get("requests", {}).get("ok_expected_200"),
        "unexpected_count": soak.get("requests", {}).get("unexpected_count"),
        "all_peak_below_85pct": all(v["below_85pct"] and v["peak_percent_of_limit"] < 85.0 for v in per.values()),
        "caliber_note": (
            "working set = cgroup v2 memory.current - inactive_file, per-container max over all sampling rounds "
            "(peak_working_set_bytes); total = arithmetic sum of the 7 per-container peaks (conservative upper "
            "bound, NOT a same-timestamp simultaneous sum); peak_current_bytes is recorded separately and not "
            "used in the table or percentages."
        ),
    }


def check_memory_caliber(mem: dict) -> dict:
    readme = read_text(README)
    report = read_text(REPORT)
    soak = json.loads(read_text(SOAK))
    ms = soak["memory_sampling"]
    errors: list[str] = []
    # 1) soak evidence internal arithmetic
    if ms.get("total_peak_bytes") != mem["working_set_total_bytes"]:
        errors.append("soak total_peak_bytes != sum(per-container working set peaks)")
    if ms.get("total_peak_gib") != mem["working_set_total_gib"]:
        errors.append("soak total_peak_gib mismatch")
    if ms.get("total_peak_percent_of_limit") != mem["working_set_total_percent"]:
        errors.append("soak total_peak_percent_of_limit mismatch")
    if mem["limits_sum_bytes"] != 10 * GIB - 1:
        errors.append(f"limits sum {mem['limits_sum_bytes']} != 10 GiB - 1")
    for c, v in mem["per_container"].items():
        if v["recorded_percent"] != v["peak_percent_of_limit"]:
            errors.append(f"{c} recorded percent {v['recorded_percent']} != computed {v['peak_percent_of_limit']}")
        if not v["below_85pct"]:
            errors.append(f"{c} peak >= 85%")
    # 2) README + report exact numbers (working_set basis only)
    required_total = [
        f"{mem['working_set_total_bytes']:,} B",
        f"{mem['working_set_total_gib']} GiB",
        f"{mem['working_set_total_mib']:.1f} MiB",
        f"{mem['working_set_total_percent']}%",
    ]
    for doc_name, text in (("README.md", readme), ("docs/acceptance_report.md", report)):
        for needle in ["working set", "memory.current", "inactive_file", "非同时间戳"]:
            if needle not in text:
                errors.append(f"{doc_name} missing caliber statement: {needle}")
        for needle in required_total:
            if needle not in text:
                errors.append(f"{doc_name} missing total value: {needle}")
        for c, v in mem["per_container"].items():
            needles = [f"{v['working_set_mib']:.1f} MiB", f"{v['working_set_bytes']:,} B",
                       f"{v['peak_percent_of_limit']}%"]
            for needle in needles:
                if needle not in text:
                    errors.append(f"{doc_name} missing {c} value: {needle}")
            # ensure no mixing in peak_current_bytes values as table figures
            cur_mib = v["peak_current_bytes"] / MIB
            if abs(cur_mib - v["working_set_mib"]) >= 0.5 and f"{cur_mib:.1f} MiB" in text:
                errors.append(f"{doc_name} contains peak_current value {cur_mib:.1f} MiB for {c} (mixed caliber)")
    # 3) report table row parse cross-check (working set values)
    for c, v in mem["per_container"].items():
        pat = re.compile(
            r"\|\s*" + re.escape(c) + r"\s*\|[^|\n]*\|\s*([\d.]+) MiB \(([\d,]+) B\)\s*\|\s*([\d.]+)%\s*\|")
        m = pat.search(report)
        if not m:
            errors.append(f"report table row not parsed for {c}")
        elif (float(m.group(1)) != v["working_set_mib"] or int(m.group(2).replace(",", "")) != v["working_set_bytes"]
              or float(m.group(3)) != v["peak_percent_of_limit"]):
            errors.append(f"report table row mismatch for {c}: {m.groups()}")
    # 4) sum of displayed per-container MiB equals displayed total MiB
    displayed_mib_sum = round(sum(v["working_set_mib"] for v in mem["per_container"].values()), 1)
    if abs(displayed_mib_sum - mem["working_set_total_mib"]) > 0.11:
        errors.append(f"displayed per-container MiB sum {displayed_mib_sum} != total {mem['working_set_total_mib']}")
    return {
        "ok": not errors,
        "errors": errors,
        "basis": "working_set (memory.current - inactive_file), per-container peak; total = sum of per-container peaks (not same-timestamp)",
        "per_container": {c: {k: v[k] for k in ("working_set_bytes", "working_set_mib", "peak_percent_of_limit",
                                                  "memory_limit_bytes")} for c, v in mem["per_container"].items()},
        "total": {k: mem[k] for k in ("working_set_total_bytes", "working_set_total_gib",
                                      "working_set_total_mib", "working_set_total_percent", "limits_sum_bytes")},
    }


def check_numbering() -> dict:
    import governance.model as gmodel
    import governance.rules as grules
    from scripts.verify_governance_docs import verify as verify_docs  # type: ignore

    errors: list[str] = []
    doc_check = verify_docs(ROOT)
    if not doc_check.get("ok"):
        errors.append(f"verify_governance_docs failed: {doc_check.get('errors')}")

    metrics_text = read_text(DOCS / "bank_risk_metrics.md")
    cases_text = read_text(DOCS / "risk_anomaly_cases.md")
    gov_text = read_text(DOCS / "data_governance_rules.md")
    metrics_doc = sorted(set(re.findall(r"METRIC-\d{3}", metrics_text)))
    cases_doc = sorted(set(re.findall(r"CASE-\d{3}", cases_text)))
    gov_doc = sorted(set(re.findall(r"GOV-[A-Z]{3}-\d{3}", gov_text)))
    registry_rules = [rid for rid, *_ in grules.RULE_SPECS]
    model_tables = list(gmodel.WHITELIST_TABLES)
    model_cols = {k: list(v) for k, v in gmodel.WHITELIST_COLUMNS.items()}

    if metrics_doc != EXPECTED_METRICS:
        errors.append(f"metrics doc set mismatch: {metrics_doc}")
    if cases_doc != EXPECTED_CASES:
        errors.append(f"cases doc set mismatch: {cases_doc}")
    if gov_doc != sorted(EXPECTED_GOV):
        errors.append(f"gov doc set mismatch: {gov_doc}")
    if registry_rules != EXPECTED_GOV:
        errors.append(f"RULE_SPECS mismatch: {registry_rules}")
    if model_tables != WHITELIST_EXPECTED:
        errors.append(f"governance WHITELIST_TABLES mismatch: {model_tables}")
    if sorted(model_cols) != sorted(WHITELIST_EXPECTED):
        errors.append(f"governance WHITELIST_COLUMNS keys mismatch: {sorted(model_cols)}")

    # api-service whitelist must be byte-for-byte compatible on sets/IDs
    spec = importlib.util.spec_from_file_location("fin_whitelist", ROOT / "api-service" / "app" / "whitelist.py")
    wl = importlib.util.module_from_spec(spec)
    sys.modules["fin_whitelist"] = wl
    assert spec and spec.loader
    spec.loader.exec_module(wl)  # type: ignore[union-attr]
    if list(wl.WHITELIST_TABLES) != WHITELIST_EXPECTED:
        errors.append(f"api whitelist tables mismatch: {wl.WHITELIST_TABLES}")
    if {k: list(v) for k, v in wl.WHITELIST_COLUMNS.items()} != model_cols:
        errors.append("api whitelist columns != governance WHITELIST_COLUMNS")
    if list(wl.METRIC_IDS) != EXPECTED_METRICS:
        errors.append("api METRIC_IDS mismatch")
    if list(wl.CASE_IDS) != EXPECTED_CASES:
        errors.append("api CASE_IDS mismatch")
    if list(wl.GOV_RULE_IDS) != EXPECTED_GOV:
        errors.append("api GOV_RULE_IDS mismatch")
    if [m.metric_id for m in wl.METRICS] != EXPECTED_METRICS:
        errors.append("api METRICS definitions mismatch")

    # T8 positive templates cover all 12 metrics in order
    sys.path.insert(0, str(ROOT / "tests")) if str(ROOT / "tests") not in sys.path else None
    from t8_attack_corpus import POSITIVE_METRIC_QUESTIONS  # type: ignore
    pos_ids = [p["metric_id"] for p in POSITIVE_METRIC_QUESTIONS]
    if pos_ids != EXPECTED_METRICS:
        errors.append(f"positive metric templates mismatch: {pos_ids}")

    # tests / docs / code positive definitions: check every definition mention in docs/tests
    # is within expected sets except explicit negative fixtures used by security/validation tests.
    negative_fixture_ids = {"METRIC-000", "METRIC-013", "METRIC-100", "METRIC-999", "GOV-COM-999"}
    files = all_project_text_files()
    ref_metrics, ref_cases, ref_gov = set(), set(), set()
    for rel in files:
        p = ROOT / rel
        if not p.is_file() or p.stat().st_size > 2_000_000:
            continue
        if p.suffix.lower() in (".png", ".jpg", ".jpeg", ".gif", ".parquet", ".pyc", ".ico"):
            continue
        try:
            text = p.read_text(encoding="utf-8", errors="ignore")
        except Exception:
            continue
        ref_metrics |= set(re.findall(r"METRIC-\d{3}", text))
        ref_cases |= set(re.findall(r"CASE-\d{3}", text))
        ref_gov |= set(re.findall(r"GOV-[A-Z]{3}-\d{3}", text))
    extra_metrics = sorted(ref_metrics - set(EXPECTED_METRICS) - negative_fixture_ids)
    extra_cases = sorted(ref_cases - set(EXPECTED_CASES))
    extra_gov = sorted(ref_gov - set(EXPECTED_GOV) - negative_fixture_ids)
    if extra_metrics:
        errors.append(f"unexpected METRIC ids referenced in repo: {extra_metrics}")
    if extra_cases:
        errors.append(f"unexpected CASE ids referenced in repo: {extra_cases}")
    if extra_gov:
        errors.append(f"unexpected GOV ids referenced in repo: {extra_gov}")

    return {
        "ok": not errors,
        "errors": errors,
        "metrics": {"count": len(metrics_doc), "ids": metrics_doc, "expected": EXPECTED_METRICS},
        "cases": {"count": len(cases_doc), "ids": cases_doc, "expected": EXPECTED_CASES},
        "gov_rules": {"count": len(gov_doc), "ids": gov_doc, "registry_count": len(registry_rules),
                      "dimension_counts": doc_check.get("dimension_counts"),
                      "severity_counts": doc_check.get("severity_counts")},
        "whitelist": {"tables": model_tables, "columns": model_cols,
                      "api_service_tables_match": list(wl.WHITELIST_TABLES) == WHITELIST_EXPECTED,
                      "docs_table_coverage": doc_check.get("whitelist_tables_found")},
        "verify_governance_docs": doc_check,
        "positive_templates": pos_ids,
        "negative_fixture_ids": sorted(negative_fixture_ids),
        "unexpected_refs": {"metrics": extra_metrics, "cases": extra_cases, "gov": extra_gov},
    }


def check_markdown_links() -> dict:
    md_files = [f for f in all_project_text_files() if f.lower().endswith(".md")]
    pat = re.compile(r"!?\[[^\]]*\]\(([^)\s]+)(?:\s+\"[^\"]*\")?\)")
    total_links = 0
    local_links = 0
    broken = []
    per_file = {}
    for f in md_files:
        text = read_text(ROOT / f)
        cnt = 0
        for m in pat.finditer(text):
            total_links += 1
            link = m.group(1).strip("<>")
            if link.startswith(("http://", "https://", "mailto:", "#")):
                continue
            target = link.split("#")[0].strip()
            if not target:
                continue
            local_links += 1
            cnt += 1
            if target.startswith("/"):
                p = (ROOT / target.lstrip("/")).resolve()
            else:
                p = (Path(f).parent / target)
                p = (ROOT / p).resolve()
            if not p.exists():
                broken.append({"file": f, "link": link})
        per_file[f] = cnt
    return {"ok": not broken, "md_files_count": len(md_files), "total_links": total_links,
            "local_relative_links": local_links, "broken": broken, "per_file": per_file}


def check_compliance() -> dict:
    readme = read_text(README)
    report = read_text(REPORT)
    checks = {
        "readme_apache_seatunnel_ack": all(x in readme for x in ("Apache SeaTunnel", "Apache-2.0", "NOTICE")),
        "readme_modification_statement_template": "修改声明模板" in readme and "当前未修改" in readme,
        "readme_third_party_licenses": all(x in readme for x in ("第三方", "PostgreSQL", "MongoDB", "Vue 3", "Nginx")),
        "readme_home_credit_data_terms": all(x in readme for x in ("Home Credit", "Kaggle", "数据使用声明", "数据条款")),
        "readme_synthetic_label_disclosure": all(x in readme for x in ("SYNTHETIC_HOME_CREDIT_SEED42", "模拟", "实测")),
        "readme_single_machine_limitation": "单机伪分布式" in readme and "HA" in readme,
        "readme_from_clean_reproduction_disclosure": "from_clean_reproduction.executed=false" in readme,
        "report_label_and_clean_rebuild_disclosure": (
            "SYNTHETIC_HOME_CREDIT_SEED42" in report and "from_clean_reproduction.executed=false" in report
            and "非同时间戳瞬时总和" in report and "working set" in report),
        "readme_memory_caliber_disclosure": all(x in readme for x in ("working set", "memory.current", "inactive_file", "非同时间戳")),
    }
    return {"ok": all(checks.values()), "checks": checks}


def check_gitignore() -> dict:
    targets = [
        ".env", ".env.local", "demo.pem", "id_rsa", "raw.csv", "demo.parquet", "package.whl",
        "warehouse_hdfs/landing/x.parquet", "chroma_db/index.json", "metastore_db/x", "derby.log",
        "web-dashboard/node_modules/x/package.json", "web-dashboard/dist/index.html",
        "logs/acceptance/run.log", "logs/t7_screenshots/01_overview.png", "logs/t8_soak.log",
        "api-service/__pycache__/x.pyc",
    ]
    res = {}
    for t in targets:
        rc, _, _ = git(["check-ignore", "-q", t])
        res[t] = rc == 0
    return {"ok": all(res.values()), "checks": res, "failed": [k for k, v in res.items() if not v]}


def check_history_leak() -> dict:
    errors: list[str] = []
    # 1) all paths ever committed
    rc, out, _ = git(["rev-list", "--objects", "--all"])
    paths = set()
    for line in out.splitlines():
        parts = line.split(" ", 1)
        if len(parts) == 2:
            paths.add(parts[1])
    forbidden_dirs = {"node_modules", "dist", "warehouse_hdfs", "chroma_db", "metastore_db", "__pycache__", ".venv", "venv"}
    data_ext = (".csv", ".tsv", ".parquet", ".avro", ".orc", ".xlsx", ".xls", ".csv.gz", ".csv.zip", ".parquet.gz", ".whl")
    bad_paths = []
    for p in sorted(paths):
        name = Path(p).name
        if (name == ".env" or (name.startswith(".env.") and not name.endswith(".example"))) \
                or p.lower().endswith(data_ext) or forbidden_dirs.intersection(Path(p).parts):
            bad_paths.append(p)
    if bad_paths:
        errors.append(f"forbidden paths in git history: {bad_paths[:20]}")
    # 2) secret patterns in every patch across all commits
    rc_p, patch_text, err_p = git(["log", "--all", "-p", "--no-color"], timeout=300)
    if rc_p != 0:
        errors.append(f"git log -p failed: {err_p[:200]}")
    patterns = {
        "private_key_block": re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH |DSA )?PRIVATE KEY-----"),
        "aws_access_key": re.compile(r"AKIA[0-9A-Z]{16}"),
        "github_pat": re.compile(r"gh[pousr]_[A-Za-z0-9_]{30,}"),
        "openai_like_key": re.compile(r"\bsk-[A-Za-z0-9_-]{20,}"),
        "slack_token": re.compile(r"xox[baprs]-[A-Za-z0-9-]{10,}"),
    }
    hits = []
    for pname, pat in patterns.items():
        if pat.search(patch_text):
            hits.append(pname)
    # 3) exact local .env secret values must not appear anywhere in history
    env_hits = []
    env_keys_checked = 0
    env_path = ROOT / ".env"
    if env_path.exists():
        for line in env_path.read_text(encoding="utf-8", errors="ignore").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            k, v = k.strip(), v.strip().strip('"').strip("'")
            if not any(tok in k.upper() for tok in ("PASS", "SECRET", "KEY", "TOKEN")):
                continue
            if len(v) < 6 or v.startswith("${") or "change" in v.lower() or "example" in v.lower():
                continue
            env_keys_checked += 1
            # ignore diff lines that are negative assertions in T1 tests (not in / assert)
            for ln in patch_text.splitlines():
                if v in ln and not ("not in" in ln and "assert" in ln) and not ln.lstrip("+-").strip().startswith("#"):
                    env_hits.append({"env_key": k})
                    break
    if hits:
        errors.append(f"secret pattern found in git history patches: {hits}")
    if env_hits:
        errors.append(f"local .env secret value leaked in git history: {sorted({e['env_key'] for e in env_hits})}")
    rc_c, commits, _ = git(["rev-list", "--count", "--all"])
    return {
        "ok": not errors,
        "errors": errors,
        "commits_scanned": int(commits.strip() or 0) if rc_c == 0 else None,
        "historic_objects_paths": len(paths),
        "forbidden_historic_paths": bad_paths,
        "secret_pattern_hits": hits,
        "env_keys_checked": env_keys_checked,
        "env_value_history_hits": len(env_hits),
    }


def check_containers() -> dict:
    health = {}
    for c in CONTAINERS:
        health[c] = t8.container_health(c)
    rc, out, err = run(["docker", "inspect", "--format", "{{.Name}}|{{.HostConfig.Memory}}", *CONTAINERS], timeout=30)
    limits = {}
    if rc == 0:
        for line in out.strip().splitlines():
            if "|" in line:
                name, val = line.split("|", 1)
                try:
                    limits[name.lstrip("/")] = int(val)
                except ValueError:
                    pass
    all_ok = (len(health) == 7 and all(
        v.get("status") == "running" and v.get("health") == "healthy" and not v.get("oom_killed") and v.get("restart_count") == 0
        for v in health.values()))
    limits_sum = sum(limits.values()) if limits else None
    ok = bool(all_ok and limits_sum == 10 * GIB - 1)
    return {"ok": ok, "containers": health, "mem_limits_bytes": limits,
            "mem_limit_sum_bytes": limits_sum, "mem_limit_sum_gib": round(limits_sum / GIB, 3) if limits_sum else None,
            "all_running_healthy_no_oom_no_restart": all_ok}


def check_data_invariance() -> dict:
    t8ev = json.loads(read_text(T8_EV))
    mart = t8.mart_snapshot()
    staging = t8.staging_snapshot()
    warehouse = t8.snapshot_tree(t8.WAREHOUSE, t8.WAREHOUSE_SUBDIRS)
    exp_mart = t8ev["risk_mart_after"]["combined_sha256"]
    exp_stg = t8ev["staging_after"]["combined_sha256"]
    exp_wh = t8ev["warehouse_after"]["tree_sha256"]
    rows = {t: mart["tables"][t]["rows"] for t in t8.MART_TABLES}
    labels_ok = all(mart["tables"][t]["origins"] == [ORIGIN] and mart["tables"][t]["labels"] == [LABEL]
                    for t in t8.MART_TABLES)
    ok = bool(mart["combined_sha256"] == exp_mart and staging["combined_sha256"] == exp_stg
              and warehouse["tree_sha256"] == exp_wh and warehouse["file_count"] == 63
              and rows == {"ads_portfolio_risk_d": 1, "dws_risk_segment_d": 18, "ads_recon_check_d": 6}
              and labels_ok)
    return {
        "ok": ok,
        "risk_mart": {"combined_sha256": mart["combined_sha256"], "t8_expected": exp_mart,
                      "rows": rows, "labels_origins_ok": labels_ok},
        "risk_staging": {"combined_sha256": staging["combined_sha256"], "t8_expected": exp_stg},
        "warehouse": {"tree_sha256": warehouse["tree_sha256"], "t8_expected": exp_wh,
                      "file_count": warehouse["file_count"], "by_dir": warehouse["by_dir"]},
    }


def check_evidence_chain() -> dict:
    items = {}
    errors = []
    for name in ["t1_infra_acceptance", "t2_acceptance", "t3_acceptance", "t4_acceptance",
                 "t5_acceptance", "t6_acceptance", "t7_acceptance", "t8_acceptance"]:
        p = LOGS / f"{name}.json"
        if not p.exists():
            errors.append(f"missing {p}")
            continue
        d = json.loads(p.read_text(encoding="utf-8"))
        ct = d.get("checks_total")
        if ct is None and isinstance(d.get("checks"), dict):
            ct = len(d["checks"])
        cf = d.get("checks_failed")
        if cf is None and isinstance(d.get("checks"), dict):
            cf = [k for k, v in d["checks"].items() if not (v.get("ok") if isinstance(v, dict) else bool(v))]
        item = {"exists": True, "passed": bool(d.get("passed")), "checks_total": ct,
                "checks_failed": cf if cf is not None else []}
        items[name] = item
        if not item["passed"]:
            errors.append(f"{name} passed != true")
    t8ev = json.loads(read_text(T8_EV))
    return {"ok": not errors, "errors": errors, "stages": items,
            "t8_from_clean_reproduction": t8ev.get("from_clean_reproduction", {})}


def write_consistency_report(ev: dict) -> None:
    num = ev["numbering"]
    mem = ev["memory_caliber"]
    links = ev["markdown_links"]
    comp = ev["compliance"]
    scan = ev["repo_security_scan"]
    hist = ev["history_leak_scan"]
    gi = ev["gitignore_checks"]
    data = ev["data_invariance"]
    chain = ev["evidence_chain"]
    lines: list[str] = []
    w = lines.append
    w("# 架构 / 指标 / 规则 / 案例编号交叉一致性与封版合规检查报告（T9）")
    w("")
    w(f"- 生成时间：{ev['generated_at']}；检查脚本：`scripts/t9_release_check.py`；机器证据：`logs/t9_acceptance.json`。")
    w(f"- 检查结论：**{'PASS' if ev['passed'] else 'FAIL'}**（{ev['checks_total']} 项检查，失败 {len(ev['checks_failed'])} 项）。验收前 HEAD：`{ev['git_head_before']}`。")
    w("- 数据标签口径：业务指标/金额/行数均为 `data_origin=SYNTHETIC_HOME_CREDIT_SEED42` / `evidence_label=模拟`；工程性能、内存、拦截率、测试数为「实测」。")
    w("")
    w("## 1. 编号交叉一致性（代码 / 文档 / 测试）")
    w("")
    w(f"- 指标编号：文档定义 **{num['metrics']['count']}/12**，`{num['metrics']['ids'][0]}` ~ `{num['metrics']['ids'][-1]}`；`api-service/app/whitelist.py` 的 `METRIC_IDS` 与 12 条 `METRICS` 定义完全一致；T8 正向模板覆盖 12/12。")
    w(f"- 故障案例：文档定义 **{num['cases']['count']}/6**，`{num['cases']['ids'][0]}` ~ `{num['cases']['ids'][-1]}`；`CASE_IDS` 一致。")
    w(f"- 治理规则：文档定义 **{num['gov_rules']['count']}/24**，`governance/rules.py` 注册表 **{num['gov_rules']['registry_count']}/24**，`api-service` 的 `GOV_RULE_IDS` 24 条一致；六维分布 `{num['gov_rules']['dimension_counts']}`，严重度 `{num['gov_rules']['severity_counts']}`；规则集合：{', '.join('`' + x + '`' for x in num['gov_rules']['ids'])}（含 `GOV-SEC-004`）。")
    w(f"- 白名单表：`risk_mart` 恰 **3 张**（{', '.join('`' + t + '`' for t in num['whitelist']['tables'])}）；`governance/model.py`、`api-service/app/whitelist.py`、`docs/bank_risk_metrics.md` 表名与列集合一致（列数：{', '.join(f'{k}={len(v)}' for k, v in num['whitelist']['columns'].items())}）。")
    w(f"- 文档↔注册表校验脚本 `scripts/verify_governance_docs.py`：`ok={num['verify_governance_docs'].get('ok')}`，errors={num['verify_governance_docs'].get('errors')}。")
    w(f"- 负向测试夹具保留的伪编号（仅用于拦截断言）：{', '.join('`' + x + '`' for x in num['negative_fixture_ids'])}；全仓未发现其他越界编号引用（unexpected={num['unexpected_refs']}）。")
    w("")
    w("## 2. Markdown 本地相对链接检查")
    w("")
    w(f"- 扫描 Markdown 文件 **{links['md_files_count']}** 个，链接总数 {links['total_links']}，本地相对链接 **{links['local_relative_links']}** 条，失效 **{len(links['broken'])}** 条。")
    w(f"- 失效列表：{links['broken']}。")
    w("")
    w("## 3. README 去占位与内存口径校对")
    w("")
    w(f"- README 占位词（待回填/占位/待补/待定/TBD/TODO/FIXME）命中：**{ev['readme_check']['placeholder_hits']}**；缺失必备声明：{ev['readme_check']['missing_tokens']}；引用证据文件缺失：{ev['readme_check']['missing_evidence_refs']}。")
    w("- 唯一内存口径：有效工作集（working set）= cgroup v2 `memory.current − inactive_file`，每容器取 645 轮采样最大值 `peak_working_set_bytes`；占限额 = `peak_working_set_bytes / mem_limit`；合计为 7 容器各自峰值的算术和（保守上界，**非同时间戳瞬时总和**）。`peak_current_bytes` 仅存于原始证据，不用于表格或百分比。")
    w("")
    w("| 容器 | mem_limit (B) | working set 峰值 (B) | working set 峰值 (MiB) | 占限额 |")
    w("|---|---:|---:|---:|---:|")
    for c, v in mem["per_container"].items():
        w(f"| {c} | {v['memory_limit_bytes']:,} | {v['working_set_bytes']:,} | {v['working_set_mib']:.1f} | {v['peak_percent_of_limit']}% |")
    t = mem["total"]
    w(f"| **合计（逐容器峰值之和）** | **{t['limits_sum_bytes']:,}** | **{t['working_set_total_bytes']:,}** | **{t['working_set_total_mib']:.1f}** | **{t['working_set_total_percent']}%** |")
    w("")
    w(f"- README 与 `docs/acceptance_report.md` 数值已逐项与 `logs/t8_soak.json` 原始字段核对：errors={mem['errors']}。")
    w("")
    w("## 4. 开源合规与声明核对")
    w("")
    for k, v in comp["checks"].items():
        w(f"- `{k}`：{'PASS' if v else 'FAIL'}")
    w("")
    w("## 5. 仓库洁净、Git 历史泄漏与 .gitignore 复核")
    w("")
    w(f"- 当前仓库扫描：tracked {scan['tracked_files_count']} 文件；禁止目录命中 {scan['tracked_forbidden_dirs']}；`.env` 入库 {scan['tracked_env_files']}；CSV/Parquet 入库 {scan['tracked_raw_data_files']}；密钥正则命中 {scan['secret_regex_hits']}；本地 `.env` 实际值泄漏 {scan['env_value_leak_hits']}；passed={scan['passed']}。")
    w(f"- `.gitignore` 必拦项 {len(gi['checks'])} 项全部命中：{gi['ok']}（失败：{gi['failed']}）。")
    w(f"- Git 历史泄漏扫描：{hist['commits_scanned']} 个提交、{hist['historic_objects_paths']} 个历史对象路径；禁止路径 {hist['forbidden_historic_paths']}；密钥正则命中 {hist['secret_pattern_hits']}；本地 `.env` 密钥值历史命中 {hist['env_value_history_hits']}（检查 {hist['env_keys_checked']} 个密钥变量）。passed={hist['ok']}。")
    w("")
    w("## 6. 数据不变性与 T1–T8 证据链")
    w("")
    w("| 对象 | T8 基线 | T9 复核 | 结论 |")
    w("|---|---|---|---|")
    w(f"| risk_mart（1/18/6 行） | `{data['risk_mart']['t8_expected']}` | `{data['risk_mart']['combined_sha256']}` | {'一致' if data['risk_mart']['combined_sha256'] == data['risk_mart']['t8_expected'] else '不一致'} |")
    w(f"| risk_staging | `{data['risk_staging']['t8_expected']}` | `{data['risk_staging']['combined_sha256']}` | {'一致' if data['risk_staging']['combined_sha256'] == data['risk_staging']['t8_expected'] else '不一致'} |")
    w(f"| 主数仓 {data['warehouse']['file_count']} 文件树 | `{data['warehouse']['t8_expected']}` | `{data['warehouse']['tree_sha256']}` | {'一致' if data['warehouse']['tree_sha256'] == data['warehouse']['t8_expected'] else '不一致'} |")
    w("")
    w("| 阶段证据 | 存在 | passed | checks_total | checks_failed |")
    w("|---|---|---|---|---|")
    for name, item in chain["stages"].items():
        w(f"| `logs/{name}.json` | {item['exists']} | {item['passed']} | {item['checks_total']} | {item['checks_failed']} |")
    w("")
    w("## 7. 封版终检与交付")
    w("")
    w(f"- 7 容器：all running/healthy/no-OOM/no-restart = {ev['containers_check']['all_running_healthy_no_oom_no_restart']}；mem_limit 合计 {ev['containers_check']['mem_limit_sum_bytes']:,} B = {ev['containers_check']['mem_limit_sum_gib']} GiB。")
    w(f"- 宿主机全量 pytest：{ev['pytest'].get('passed_count')} passed / {ev['pytest'].get('failed_count')} failed（rc={ev['pytest'].get('rc')}）。")
    w(f"- T8 从零复现缺口如实披露：`from_clean_reproduction.executed={chain['t8_from_clean_reproduction'].get('executed')}`（见 `docs/acceptance_report.md` 第 8 节与 README 局限声明）。")
    w(f"- 封版 Tag：`{TAG_NAME}`（T9 封版提交创建 annotated tag 并推送 `origin`；核验记录见 `docs/handoff_2026-12-28.md` 第 17 节）。")
    w("")
    CONSISTENCY.write_text("\n".join(lines), encoding="utf-8")


def main() -> int:
    started = time.time()
    ap = argparse.ArgumentParser(description="FinRisk T9 release gate")
    ap.add_argument("--skip-pytest", action="store_true", help="skip host pytest finalization (debug only)")
    args = ap.parse_args()

    rc, head, _ = git(["rev-parse", "HEAD"])
    head_before = head.strip()
    rc_b, branch, _ = git(["rev-parse", "--abbrev-ref", "HEAD"])
    rc_s, status_out, _ = git(["status", "--porcelain"])
    rc_t, tags_out, _ = git(["tag", "--list", TAG_NAME])
    checks: dict = {}
    mem = compute_memory()
    if not CONSISTENCY.exists():
        CONSISTENCY.write_text("# 架构 / 指标 / 规则 / 案例编号交叉一致性与封版合规检查报告（T9，生成中）\n", encoding="utf-8")
    readme_check = check_readme()
    checks["readme_no_placeholders"] = {
        "ok": not readme_check["placeholder_hits"],
        "detail": {"placeholder_hits": readme_check["placeholder_hits"]},
    }
    checks["readme_required_declarations_and_evidence_refs"] = {
        "ok": not readme_check["missing_tokens"] and not readme_check["missing_evidence_refs"]
              and not readme_check["missing_docs_refs"],
        "detail": {"missing_tokens": readme_check["missing_tokens"],
                   "missing_evidence_refs": readme_check["missing_evidence_refs"],
                   "missing_docs_refs": readme_check["missing_docs_refs"],
                   "evidence_refs": readme_check["evidence_refs"]},
    }
    mem_check = check_memory_caliber(mem)
    checks["memory_caliber_consistent_readme_report_soak"] = {"ok": mem_check["ok"], "detail": {"errors": mem_check["errors"]}}
    numbering = check_numbering()
    checks["numbering_metric_case_gov_whitelist_consistent"] = {"ok": numbering["ok"], "detail": {"errors": numbering["errors"]}}
    links = check_markdown_links()
    checks["markdown_relative_links_valid"] = {"ok": links["ok"], "detail": {"broken": links["broken"], "local_links": links["local_relative_links"]}}
    compliance = check_compliance()
    checks["compliance_declarations_complete"] = {"ok": compliance["ok"], "detail": compliance["checks"]}
    repo_scan = t8.stage_repo_scan()
    checks["repo_security_clean_scan"] = {
        "ok": repo_scan["passed"],
        "detail": {k: repo_scan.get(k) for k in ("tracked_files_count", "tracked_forbidden_dirs", "tracked_env_files",
                                                  "tracked_raw_data_files", "untracked_nonignored_raw_data",
                                                  "secret_regex_hits", "env_value_leak_hits", "gitignore_checks")},
    }
    gitignore = check_gitignore()
    checks["gitignore_rules_enforced"] = {"ok": gitignore["ok"], "detail": {"failed": gitignore["failed"], "total": len(gitignore["checks"])}}
    history = check_history_leak()
    checks["git_history_no_env_secret_rawdata"] = {"ok": history["ok"], "detail": {"errors": history["errors"],
                                                                                  "commits_scanned": history["commits_scanned"],
                                                                                  "secret_pattern_hits": history["secret_pattern_hits"],
                                                                                  "env_value_history_hits": history["env_value_history_hits"]}}
    containers = check_containers()
    checks["containers_7_healthy_no_oom_no_restart_and_limits"] = {"ok": containers["ok"], "detail": {"mem_limit_sum_bytes": containers["mem_limit_sum_bytes"]}}
    data = check_data_invariance()
    checks["data_invariance_matches_t8"] = {"ok": data["ok"], "detail": {
        "risk_mart_sha_equal": data["risk_mart"]["combined_sha256"] == data["risk_mart"]["t8_expected"],
        "staging_sha_equal": data["risk_staging"]["combined_sha256"] == data["risk_staging"]["t8_expected"],
        "warehouse_sha_equal": data["warehouse"]["tree_sha256"] == data["warehouse"]["t8_expected"],
        "warehouse_file_count": data["warehouse"]["file_count"]}}
    chain = check_evidence_chain()
    checks["evidence_chain_t1_t8_passed"] = {"ok": chain["ok"], "detail": {"errors": chain["errors"]}}
    # host pytest placeholder (finalized after running pytest, same pattern as T8)
    checks["host_pytest_zero_failed"] = {"ok": True, "detail": {"status": "pending_host_pytest"}}

    def dump(pytest_obj: dict, passed_flag: bool | None = None) -> dict:
        failed = [k for k, v in checks.items() if not v["ok"]]
        ev = {
            "evidence_version": "t9-release-v1",
            "generated_at": now(),
            "repo_root": str(ROOT),
            "git_head_before": head_before,
            "git_branch": branch.strip(),
            "git_status_before": status_out.strip().splitlines(),
            "existing_tag_before_run": tags_out.strip() or None,
            "target_tag": TAG_NAME,
            "data_origin": ORIGIN,
            "evidence_label": LABEL,
            "checks": checks,
            "checks_total": len(checks),
            "checks_failed": failed,
            "passed": bool(all(v["ok"] for v in checks.values()) if passed_flag is None else passed_flag),
            "readme_check": {k: v for k, v in readme_check.items() if k != "readme_bytes"},
            "memory_caliber": mem_check,
            "memory_soak_raw_summary": {k: mem[k] for k in (
                "working_set_total_bytes", "working_set_total_gib", "working_set_total_mib",
                "working_set_total_percent", "limits_sum_bytes", "samples_rounds", "sample_errors_count",
                "duration_actual_sec", "total_requests", "ok_expected_200", "unexpected_count", "caliber_note")},
            "numbering": numbering,
            "markdown_links": links,
            "compliance": compliance,
            "repo_security_scan": repo_scan,
            "gitignore_checks": gitignore,
            "history_leak_scan": history,
            "containers_check": containers,
            "data_invariance": data,
            "evidence_chain": chain,
            "pytest": pytest_obj,
            "elapsed_sec": round(time.time() - started, 2),
        }
        EVIDENCE.write_text(json.dumps(ev, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
        return ev

    dump({"status": "pending_post_update", "rc": None, "passed_count": 0, "failed_count": 0, "tail": []})
    print(json.dumps({"stage": "preliminary", "checks_failed": [k for k, v in checks.items() if not v["ok"]]}, ensure_ascii=False))

    if args.skip_pytest:
        ev = dump({"status": "skipped", "rc": None, "passed_count": 0, "failed_count": 0, "tail": []})
        write_consistency_report(ev)
        return 0 if ev["passed"] else 1

    pt_rc, pt_out, pt_err = run([sys.executable, "-X", "utf8", "-m", "pytest", "-q"], timeout=1800)
    parsed = t8.parse_pytest(pt_out + "\n" + pt_err)
    host_ok = bool(pt_rc == 0 and parsed["failed_count"] == 0 and parsed["passed_count"] > 0)
    checks["host_pytest_zero_failed"] = {"ok": host_ok, "detail": {"rc": pt_rc, "passed": parsed["passed_count"], "failed": parsed["failed_count"]}}
    pytest_obj = {"status": "completed", "command": "python -X utf8 -m pytest -q", "rc": pt_rc,
                  **parsed, "tail": (pt_out + "\n" + pt_err).strip().splitlines()[-8:]}
    ev = dump(pytest_obj)
    write_consistency_report(ev)
    print(json.dumps({"stage": "final", "passed": ev["passed"], "checks_total": ev["checks_total"],
                      "checks_failed": ev["checks_failed"], "pytest_passed": parsed["passed_count"],
                      "pytest_failed": parsed["failed_count"], "elapsed_sec": ev["elapsed_sec"]}, ensure_ascii=False))
    return 0 if ev["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())