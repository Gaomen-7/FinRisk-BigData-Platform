#!/usr/bin/env python3
"""Verify governance docs <-> code registry consistency (T5 traceability matrix).

Checks: 24 rule IDs + dimensions + severities, 3 whitelist tables + columns, 12 metrics, 6 cases.
Exit 0 on success, 1 on any mismatch.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from governance.model import WHITELIST_COLUMNS, WHITELIST_TABLES  # noqa: E402
from governance.rules import RULE_SPECS  # noqa: E402

PREFIX_TO_DIM = {
    "COM": "COMPLETENESS", "UNQ": "UNIQUENESS", "CON": "CONSISTENCY",
    "ACC": "ACCURACY", "TIM": "TIMELINESS", "SEC": "COMPLIANCE",
}
RULE_HEADING_RE = re.compile(r"^###\s*\[(GOV-([A-Z]{3})-\d{3})\]", re.M)


def parse_rules(governance_text: str) -> list[dict]:
    matches = list(RULE_HEADING_RE.finditer(governance_text))
    rules = []
    for i, m in enumerate(matches):
        start = m.end()
        end = matches[i + 1].start() if i + 1 < len(matches) else len(governance_text)
        block = governance_text[start:end]
        sev_m = re.search(r"严重度\s*/\s*Exit\s*Code\*\*[：:]\s*`?(P0|P1)`?", block)
        rules.append({
            "rule_id": m.group(1),
            "dimension": PREFIX_TO_DIM.get(m.group(2), "UNKNOWN"),
            "severity": sev_m.group(1) if sev_m else None,
        })
    return rules


def verify_texts(governance_text: str, metrics_text: str, cases_text: str) -> dict:
    errors: list[str] = []
    doc_rules = parse_rules(governance_text)
    doc_ids = [r["rule_id"] for r in doc_rules]
    reg_ids = [rid for rid, _, _, _ in RULE_SPECS]
    if len(doc_ids) != 24:
        errors.append(f"doc rule heading count={len(doc_ids)}, expected 24")
    if len(set(doc_ids)) != len(doc_ids):
        errors.append("doc contains duplicate rule headings")
    if doc_ids != reg_ids:
        errors.append(f"rule id/order mismatch: doc_only={sorted(set(doc_ids) - set(reg_ids))} "
                      f"registry_only={sorted(set(reg_ids) - set(doc_ids))}")
    reg_map = {rid: (dim, sev) for rid, dim, sev, _ in RULE_SPECS}
    dim_counts: dict[str, int] = {}
    sev_counts = {"P0": 0, "P1": 0}
    for r in doc_rules:
        dim_counts[r["dimension"]] = dim_counts.get(r["dimension"], 0) + 1
        if r["severity"] in sev_counts:
            sev_counts[r["severity"]] += 1
        if r["rule_id"] in reg_map:
            exp_dim, exp_sev = reg_map[r["rule_id"]]
            if r["dimension"] != exp_dim:
                errors.append(f"{r['rule_id']} dimension doc={r['dimension']} registry={exp_dim}")
            if r["severity"] != exp_sev:
                errors.append(f"{r['rule_id']} severity doc={r['severity']} registry={exp_sev}")
    for dim in set(PREFIX_TO_DIM.values()):
        if dim_counts.get(dim, 0) != 4:
            errors.append(f"dimension {dim} doc count={dim_counts.get(dim, 0)} expected 4")
    if sev_counts != {"P0": 23, "P1": 1}:
        errors.append(f"severity counts={sev_counts}, expected P0=23 P1=1")

    metrics_found = sorted(set(re.findall(r"METRIC-\d{3}", metrics_text)))
    expected_metrics = [f"METRIC-{i:03d}" for i in range(1, 13)]
    if metrics_found != expected_metrics:
        errors.append(f"metrics mismatch: found={metrics_found}")
    cases_found = sorted(set(re.findall(r"CASE-\d{3}", cases_text)))
    expected_cases = [f"CASE-{i:03d}" for i in range(1, 7)]
    if cases_found != expected_cases:
        errors.append(f"cases mismatch: found={cases_found}")

    tables_found = []
    for t in WHITELIST_TABLES:
        if f"risk_mart.{t}" in metrics_text:
            tables_found.append(t)
        else:
            errors.append(f"whitelist table missing in docs: risk_mart.{t}")
    missing_cols = {}
    for t, cols in WHITELIST_COLUMNS.items():
        miss = [c for c in cols if c not in metrics_text]
        if miss:
            missing_cols[t] = miss
            errors.append(f"columns missing in metrics docs for {t}: {miss}")
    return {
        "ok": not errors,
        "errors": errors,
        "rule_count_doc": len(doc_ids),
        "rule_count_registry": len(reg_ids),
        "dimension_counts": dim_counts,
        "severity_counts": sev_counts,
        "metrics_found": len(metrics_found),
        "cases_found": len(cases_found),
        "whitelist_tables_found": tables_found,
        "whitelist_columns_missing": missing_cols,
    }


def verify(repo_root: Path) -> dict:
    docs = repo_root / "docs"
    return verify_texts(
        (docs / "data_governance_rules.md").read_text(encoding="utf-8"),
        (docs / "bank_risk_metrics.md").read_text(encoding="utf-8"),
        (docs / "risk_anomaly_cases.md").read_text(encoding="utf-8"),
    )


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--repo-root", default=str(ROOT))
    ap.add_argument("--out", default=None)
    args = ap.parse_args()
    result = verify(Path(args.repo_root))
    text = json.dumps(result, ensure_ascii=False, indent=2)
    if args.out:
        Path(args.out).write_text(text + "\n", encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False))
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())