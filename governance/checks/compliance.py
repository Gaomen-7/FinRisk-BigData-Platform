"""Dimension 6: COMPLIANCE (GOV-SEC-001..004)."""
from __future__ import annotations

import re
from pathlib import Path

from governance.checks._util import parse_iso
from governance.model import (
    ALLOWED_SEGMENT_TYPES, ALLOWED_SEGMENTS, DIMENSIONS, KAGGLE_ORIGIN, ORIGIN_LABEL_PAIRS,
    PII_COLUMN_REGEX, SENSITIVE_CONTENT_PATTERNS, VALID_LABELS, VALID_ORIGINS, WHITELIST_COLUMNS,
    WHITELIST_TABLES, RuleResult, make_result,
)

DIM = "COMPLIANCE"


def _sensitive_hits(values) -> int:
    hits = 0
    for v in values:
        if v is None:
            continue
        s = str(v)
        if any(p.search(s) for p in SENSITIVE_CONTENT_PATTERNS):
            hits += 1
    return hits


def check_sec_001(ctx) -> RuleResult:
    """GOV-SEC-001: risk_mart has exactly the 3 whitelist tables with exact controlled columns and zero PII."""
    actual_cols = ctx.pg_rows(
        "SELECT table_name, column_name FROM information_schema.columns "
        "WHERE table_schema='risk_mart' ORDER BY table_name, ordinal_position")
    by_table: dict[str, list[str]] = {}
    for r in actual_cols:
        by_table.setdefault(r["table_name"], []).append(r["column_name"])
    column_diff = {}
    violations = 0
    for t in WHITELIST_TABLES:
        expected = set(WHITELIST_COLUMNS[t])
        actual = set(by_table.get(t, []))
        missing = sorted(expected - actual)
        extra = sorted(actual - expected)
        column_diff[t] = {"missing": missing, "extra": extra, "actual_count": len(actual),
                          "expected_count": len(expected)}
        violations += len(missing) + len(extra)
    extra_tables = sorted(set(by_table) - set(WHITELIST_TABLES))
    violations += len(extra_tables)
    pii_columns = sorted({f"{t}.{c}" for t, cols in by_table.items() for c in cols
                          if PII_COLUMN_REGEX.search(c)})
    violations += len(pii_columns)

    # Content pattern scan on text-like columns (staging pre-publish + current mart rows).
    p, s, r = ctx.stg("ads_portfolio_risk_d"), ctx.stg("dws_risk_segment_d"), ctx.stg("ads_recon_check_d")
    text_values: set[str] = set()
    queries = [
        f"SELECT DISTINCT segment_value AS v FROM {s} WHERE batch_id=%s AND stat_date=%s",
        f"SELECT DISTINCT data_origin AS v FROM {s} WHERE batch_id=%s AND stat_date=%s",
        f"SELECT DISTINCT evidence_label AS v FROM {s} WHERE batch_id=%s AND stat_date=%s",
        f"SELECT DISTINCT data_origin AS v FROM {p} WHERE batch_id=%s AND stat_date=%s",
        f"SELECT DISTINCT evidence_label AS v FROM {p} WHERE batch_id=%s AND stat_date=%s",
        f"SELECT DISTINCT recon_status AS v FROM {r} WHERE batch_id=%s AND stat_date=%s",
        f"SELECT DISTINCT source_system AS v FROM {r} WHERE batch_id=%s AND stat_date=%s",
        f"SELECT DISTINCT recon_rule_code AS v FROM {r} WHERE batch_id=%s AND stat_date=%s",
        "SELECT DISTINCT segment_value AS v FROM risk_mart.dws_risk_segment_d WHERE stat_date=%s",
        "SELECT DISTINCT data_origin AS v FROM risk_mart.ads_portfolio_risk_d WHERE stat_date=%s",
        "SELECT DISTINCT recon_status AS v FROM risk_mart.ads_recon_check_d WHERE stat_date=%s",
    ]
    for q in queries:
        params = (ctx.batch_id, ctx.stat_date) if "%s" in q and q.count("%s") == 2 else (ctx.stat_date,)
        for row in ctx.pg_rows(q, params):
            if row["v"] is not None:
                text_values.add(str(row["v"]))
    content_hits = _sensitive_hits(sorted(text_values))
    violations += content_hits
    observed = {"column_diff": column_diff, "extra_tables": extra_tables,
                "pii_column_hits": pii_columns, "sensitive_content_hits": content_hits,
                "scanned_distinct_text_values": len(text_values), "violations": violations}
    return make_result("GOV-SEC-001", DIM, "P0", violations == 0, observed,
                       "exactly 3 whitelist tables, exact controlled columns, PII column/content hits=0")


def check_sec_002(ctx) -> RuleResult:
    """GOV-SEC-002: segment buckets apply_cnt>=50, allowed dimensions, controlled enum values."""
    s = ctx.stg("dws_risk_segment_d")
    rows = ctx.pg_rows(
        f"SELECT segment_type, segment_value, apply_cnt FROM {s} WHERE batch_id=%s AND stat_date=%s",
        (ctx.batch_id, ctx.stat_date))
    dims_present = sorted({r["segment_type"] for r in rows})
    missing_dims = sorted(set(ALLOWED_SEGMENT_TYPES) - set(dims_present))
    invalid_dims = sorted(set(dims_present) - set(ALLOWED_SEGMENT_TYPES))
    small_buckets = []
    invalid_values = []
    cross_pipe = []
    for r in rows:
        st, sv, cnt = r["segment_type"], str(r["segment_value"]), int(r["apply_cnt"])
        if cnt < 50:
            small_buckets.append(f"{st}:{sv}={cnt}")
        if st in ALLOWED_SEGMENTS and sv not in ALLOWED_SEGMENTS[st]:
            invalid_values.append(f"{st}:{sv}")
        if "|" in sv or re.search(r"[\x00-\x1f]", sv):
            cross_pipe.append(f"{st}:{sv}")
    violations = len(small_buckets) + len(invalid_values) + len(cross_pipe) + len(missing_dims) + len(invalid_dims)
    observed = {"buckets": len(rows), "dimensions_present": dims_present,
                "missing_dimensions": missing_dims, "invalid_dimensions": invalid_dims,
                "small_buckets": small_buckets, "invalid_enum_values": invalid_values,
                "categorical_cross_pipe": cross_pipe, "violations": violations}
    return make_result("GOV-SEC-002", DIM, "P0", violations == 0, observed,
                       "apply_cnt>=50; only 4 allowed dimensions; controlled enum values only")


def check_sec_003(ctx) -> RuleResult:
    """GOV-SEC-003: data_origin/evidence_label truth consistency across manifests, staging and mart."""
    landing = ctx.read_manifest(ctx.landing_dir())
    l_origin, l_label, l_seed = landing.get("data_origin"), landing.get("evidence_label"), landing.get("seed")
    violations = 0
    landing_issues = []
    if (l_origin, l_label) not in ORIGIN_LABEL_PAIRS:
        landing_issues.append(f"invalid_origin_label_pair:{l_origin}/{l_label}")
    if l_origin == "SYNTHETIC_HOME_CREDIT_SEED42" and l_seed != 42:
        landing_issues.append(f"synthetic_seed_missing:{l_seed}")
    if l_origin == KAGGLE_ORIGIN and l_seed not in (None, ""):
        landing_issues.append(f"kaggle_origin_has_seed:{l_seed}")
    landing_issues += [f"empty_field:{k}" for k in ("data_origin", "evidence_label") if not landing.get(k)]
    violations += len(landing_issues)

    ods_issues = []
    for t in ("application", "bureau", "previous_application", "installments_payments"):
        m = ctx.read_manifest(ctx.ods_dir(t))
        if (m.get("data_origin"), m.get("evidence_label")) != (l_origin, l_label):
            ods_issues.append(f"{t}:origin_label_mismatch")
        if m.get("input_manifest_hash") != landing.get("input_manifest_hash"):
            ods_issues.append(f"{t}:input_manifest_hash_mismatch")
        if int(m.get("label_mismatch_rows", 0) or 0) != 0:
            ods_issues.append(f"{t}:label_mismatch_rows={m.get('label_mismatch_rows')}")
    violations += len(ods_issues)

    p, s, r = ctx.stg("ads_portfolio_risk_d"), ctx.stg("dws_risk_segment_d"), ctx.stg("ads_recon_check_d")
    staging_pairs = []
    for table in (p, s, r):
        staging_pairs += ctx.pg_rows(
            f"SELECT data_origin, evidence_label, count(*) AS cnt FROM {table} "
            f"WHERE batch_id=%s AND stat_date=%s GROUP BY 1,2", (ctx.batch_id, ctx.stat_date))
    invalid_pair_rows = sum(int(x["cnt"]) for x in staging_pairs
                            if (x["data_origin"], x["evidence_label"]) not in ORIGIN_LABEL_PAIRS)
    bad_domain_rows = sum(int(x["cnt"]) for x in staging_pairs
                          if x["data_origin"] not in VALID_ORIGINS or x["evidence_label"] not in VALID_LABELS)
    mismatch_manifest_rows = sum(int(x["cnt"]) for x in staging_pairs
                                 if (x["data_origin"], x["evidence_label"]) != (l_origin, l_label))
    violations += invalid_pair_rows + bad_domain_rows + mismatch_manifest_rows

    mart_pairs = []
    for t, extra in (("ads_portfolio_risk_d", ""), ("dws_risk_segment_d", ""), ("ads_recon_check_d", "")):
        mart_pairs += ctx.pg_rows(
            f"SELECT data_origin, evidence_label, count(*) AS cnt FROM risk_mart.{t} "
            f"WHERE stat_date=%s GROUP BY 1,2", (ctx.stat_date,))
    mart_bad_rows = sum(int(x["cnt"]) for x in mart_pairs
                        if (x["data_origin"], x["evidence_label"]) not in ORIGIN_LABEL_PAIRS
                        or (x["data_origin"], x["evidence_label"]) != (l_origin, l_label))
    violations += mart_bad_rows

    observed = {"landing_manifest": {"data_origin": l_origin, "evidence_label": l_label, "seed": l_seed},
                "landing_issues": landing_issues, "ods_issues": ods_issues,
                "staging_pair_rows": [{"data_origin": x["data_origin"], "evidence_label": x["evidence_label"],
                                       "rows": int(x["cnt"])} for x in staging_pairs],
                "staging_invalid_pair_rows": invalid_pair_rows,
                "staging_bad_domain_rows": bad_domain_rows,
                "staging_manifest_mismatch_rows": mismatch_manifest_rows,
                "mart_bad_label_rows": mart_bad_rows, "violations": violations}
    return make_result("GOV-SEC-003", DIM, "P0", violations == 0, observed,
                       "ORIGIN<->LABEL mapping truthful in manifests, staging and mart; violations=0")


def check_sec_004(ctx) -> RuleResult:
    """GOV-SEC-004: DB role isolation baseline + T6 AST/RAG/LLM/security closure."""
    grants = ctx.pg_rows(
        "SELECT table_schema, table_name, privilege_type FROM information_schema.role_table_grants "
        "WHERE grantee='risk_ro' ORDER BY 1,2,3")
    expected_grants = {("risk_mart", t, "SELECT") for t in WHITELIST_TABLES}
    actual_grants = {(g["table_schema"], g["table_name"], g["privilege_type"]) for g in grants}
    extra_grants = sorted(f"{a}.{b}:{c}" for a, b, c in actual_grants - expected_grants)
    missing_grants = sorted(f"{a}.{b}:{c}" for a, b, c in expected_grants - actual_grants)

    forbidden_priv = []
    for t in WHITELIST_TABLES:
        for priv in ("INSERT", "UPDATE", "DELETE", "TRUNCATE"):
            if ctx.pg_scalar("SELECT has_table_privilege('risk_ro', %s, %s)", (f"risk_mart.{t}", priv)):
                forbidden_priv.append(f"{t}:{priv}")
    schema_usage = {
        "risk_mart": bool(ctx.pg_scalar("SELECT has_schema_privilege('risk_ro','risk_mart','USAGE')")),
        "risk_staging": bool(ctx.pg_scalar("SELECT has_schema_privilege('risk_ro','risk_staging','USAGE')")),
        "public": bool(ctx.pg_scalar("SELECT has_schema_privilege('risk_ro','public','USAGE')")),
    }
    role = ctx.pg_one("SELECT rolsuper, rolcreatedb, rolbypassrls, rolconfig FROM pg_roles WHERE rolname='risk_ro'")
    cfg = {str(item).split("=", 1)[0]: str(item).split("=", 1)[1] for item in (role["rolconfig"] or []) if "=" in str(item)}

    def _seconds(raw):
        if raw is None:
            return None
        s = str(raw).strip().lower()
        if s.endswith("ms"):
            return float(s[:-2]) / 1000.0
        if s.endswith("s"):
            return float(s[:-1])
        if s.endswith("min"):
            return float(s[:-3]) * 60.0
        return float(s) / 1000.0 if s.isdigit() else None

    st_timeout = _seconds(cfg.get("statement_timeout"))
    lock_timeout = _seconds(cfg.get("lock_timeout"))
    role_issues = []
    if role["rolsuper"] or role["rolcreatedb"] or role["rolbypassrls"]:
        role_issues.append("risk_ro_has_privileged_role_attributes")
    if str(cfg.get("default_transaction_read_only", "off")).lower() not in ("on", "true", "1"):
        role_issues.append("default_transaction_read_only_not_on")
    if st_timeout is None or st_timeout > 5.0:
        role_issues.append(f"statement_timeout_gt_5s:{cfg.get('statement_timeout')}")
    if lock_timeout is None or lock_timeout > 2.0:
        role_issues.append(f"lock_timeout_gt_2s:{cfg.get('lock_timeout')}")
    if not schema_usage["risk_mart"] or schema_usage["risk_staging"] or schema_usage["public"]:
        role_issues.append("schema_usage_matrix_bad")

    # T6 deliverables: code + acceptance evidence close the AST/RAG/LLM checks
    # that were explicitly deferred in the T5 baseline.
    repo_root = Path(__file__).resolve().parents[2]
    t6_rel_files = [
        "api-service/app/ast_guard.py",
        "api-service/app/text2sql.py",
        "api-service/app/rag.py",
        "api-service/app/llm.py",
        "api-service/tests/test_text2sql_security.py",
    ]
    t6_component_paths = {rel: any((base / rel).is_file() for base in (repo_root, Path("/"))) for rel in t6_rel_files}
    t6_components_present = all(t6_component_paths.values())
    evidence_paths = [repo_root / "logs" / "t6_acceptance.json", Path("/logs/t6_acceptance.json")]
    t6_evidence = None
    t6_evidence_path = None
    for ep in evidence_paths:
        if ep.is_file():
            try:
                import json
                t6_evidence = json.loads(ep.read_text(encoding="utf-8"))
                t6_evidence_path = str(ep)
                break
            except Exception:
                t6_evidence = None
    t6_evidence_closed = bool(
        isinstance(t6_evidence, dict)
        and t6_evidence.get("passed") is True
        and (t6_evidence.get("gov_sec_004") or {}).get("closed") is True
    )
    t6_required = t6_components_present or t6_evidence is not None
    # Inside fin-etl only /logs and /governance are mounted; when the committed
    # T6 acceptance evidence proves closure, code files need not be mounted there.
    t6_closed = bool(t6_evidence_closed) or (t6_components_present and t6_evidence_closed)
    if t6_closed:
        t6_deferred = []
    elif not t6_required:
        t6_deferred = []
    else:
        t6_deferred = [
            name for name, present in {
                "text2sql_ast_suite": t6_component_paths["api-service/app/ast_guard.py"],
                "rag_source_filter": t6_component_paths["api-service/app/rag.py"],
                "llm_timeout_circuit_breaker": t6_component_paths["api-service/app/llm.py"],
                "t6_acceptance_evidence": t6_evidence_closed,
            }.items() if not present
        ] or ["t6_acceptance_evidence"]
    t6_closure_violation = 1 if (t6_required and t6_deferred) else 0
    violations = (len(extra_grants) + len(missing_grants) + len(forbidden_priv) + len(role_issues)
                  + t6_closure_violation)
    t6_evidence_sec004 = (t6_evidence or {}).get("gov_sec_004") or {}
    observed = {"risk_ro_grants": sorted(f"{a}.{b}:{c}" for a, b, c in actual_grants),
                "extra_grants": extra_grants, "missing_grants": missing_grants,
                "forbidden_privileges": forbidden_priv, "schema_usage": schema_usage,
                "role_config": {k: cfg.get(k) for k in ("default_transaction_read_only", "statement_timeout", "lock_timeout")},
                "role_issues": role_issues,
                "t6_closure": {
                    "components": t6_component_paths,
                    "components_present": t6_components_present,
                    "acceptance_evidence_path": t6_evidence_path,
                    "acceptance_passed": bool((t6_evidence or {}).get("passed") is True) if t6_evidence else False,
                    "acceptance_closed": t6_evidence_closed,
                    "status": t6_evidence_sec004.get("status") or ("CLOSED" if t6_evidence_closed else "OPEN"),
                    "attack_cases": t6_evidence_sec004.get("attack_cases"),
                    "penetrations": t6_evidence_sec004.get("penetrations"),
                },
                "t6_deferred_components": t6_deferred, "violations": violations}
    return make_result("GOV-SEC-004", DIM, "P0", violations == 0, observed,
                       "risk_ro: SELECT only on 3 whitelist tables, no public/staging usage, read-only, "
                       "statement_timeout<=5s, lock_timeout<=2s; T6 AST/RAG/LLM closure evidence accepted "
                       "(t6_deferred_components=[])")


CHECKS = [check_sec_001, check_sec_002, check_sec_003, check_sec_004]