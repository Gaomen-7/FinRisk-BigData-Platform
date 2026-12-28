"""Unified registry + executor for the 24 governance rules (T5).

Importable on the host without pyarrow/psycopg so static contract tests can
inspect rule metadata and exit-code semantics.
"""
from __future__ import annotations

from typing import Callable

from governance.checks import accuracy, completeness, compliance, consistency, timeliness, uniqueness
from governance.model import DIMENSIONS, RuleResult, make_result

# (rule_id, dimension, severity, check_function)
RULE_SPECS: list[tuple[str, str, str, Callable]] = [
    ("GOV-COM-001", "COMPLETENESS", "P0", completeness.check_com_001),
    ("GOV-COM-002", "COMPLETENESS", "P0", completeness.check_com_002),
    ("GOV-COM-003", "COMPLETENESS", "P0", completeness.check_com_003),
    ("GOV-COM-004", "COMPLETENESS", "P0", completeness.check_com_004),
    ("GOV-UNQ-001", "UNIQUENESS", "P0", uniqueness.check_unq_001),
    ("GOV-UNQ-002", "UNIQUENESS", "P0", uniqueness.check_unq_002),
    ("GOV-UNQ-003", "UNIQUENESS", "P0", uniqueness.check_unq_003),
    ("GOV-UNQ-004", "UNIQUENESS", "P0", uniqueness.check_unq_004),
    ("GOV-CON-001", "CONSISTENCY", "P0", consistency.check_con_001),
    ("GOV-CON-002", "CONSISTENCY", "P0", consistency.check_con_002),
    ("GOV-CON-003", "CONSISTENCY", "P0", consistency.check_con_003),
    ("GOV-CON-004", "CONSISTENCY", "P0", consistency.check_con_004),
    ("GOV-ACC-001", "ACCURACY", "P0", accuracy.check_acc_001),
    ("GOV-ACC-002", "ACCURACY", "P0", accuracy.check_acc_002),
    ("GOV-ACC-003", "ACCURACY", "P0", accuracy.check_acc_003),
    ("GOV-ACC-004", "ACCURACY", "P0", accuracy.check_acc_004),
    ("GOV-TIM-001", "TIMELINESS", "P1", timeliness.check_tim_001),
    ("GOV-TIM-002", "TIMELINESS", "P0", timeliness.check_tim_002),
    ("GOV-TIM-003", "TIMELINESS", "P0", timeliness.check_tim_003),
    ("GOV-TIM-004", "TIMELINESS", "P0", timeliness.check_tim_004),
    ("GOV-SEC-001", "COMPLIANCE", "P0", compliance.check_sec_001),
    ("GOV-SEC-002", "COMPLIANCE", "P0", compliance.check_sec_002),
    ("GOV-SEC-003", "COMPLIANCE", "P0", compliance.check_sec_003),
    ("GOV-SEC-004", "COMPLIANCE", "P0", compliance.check_sec_004),
]

_INFRA_EXCEPTIONS = {"OperationalError", "InterfaceError", "ConnectionError", "ConnectionResetError",
                     "BrokenPipeError", "TimeoutError"}


def rule_metadata() -> list[dict]:
    return [{"rule_id": rid, "dimension": dim, "severity": sev, "function": fn.__name__}
            for rid, dim, sev, fn in RULE_SPECS]


def rule_ids() -> list[str]:
    return [rid for rid, _, _, _ in RULE_SPECS]


def run_all(ctx, on_result: Callable[[RuleResult], None] | None = None) -> list[RuleResult]:
    results: list[RuleResult] = []
    for rid, dim, sev, fn in RULE_SPECS:
        try:
            res = fn(ctx)
            if not isinstance(res, RuleResult):
                raise TypeError(f"{fn.__name__} returned {type(res).__name__}, expected RuleResult")
            if res.rule_id != rid or res.dimension != dim or res.severity != sev:
                raise ValueError(f"{fn.__name__} metadata mismatch: got {res.rule_id}/{res.dimension}/{res.severity}")
        except Exception as exc:  # noqa: BLE001 - classify infra vs rule failure
            if type(exc).__name__ in _INFRA_EXCEPTIONS:
                raise
            res = make_result(rid, dim, sev, False, {"error": f"{type(exc).__name__}: {exc}"},
                              "rule executed without error")
        results.append(res)
        if on_result is not None:
            on_result(res)
    return results


def summarize(results: list[RuleResult]) -> dict:
    from governance.model import decide_exit
    p0_failed = [r.rule_id for r in results if r.severity == "P0" and not r.passed]
    p1_failed = [r.rule_id for r in results if r.severity == "P1" and not r.passed]
    exit_code, quality_status, ledger_status = decide_exit(p0_failed, p1_failed)
    return {
        "p0_failed": p0_failed,
        "p1_failed": p1_failed,
        "failed_rule_ids": p0_failed + p1_failed,
        "exit_code": exit_code,
        "quality_status": quality_status,
        "ledger_status": ledger_status,
        "counts": {
            "total": len(results),
            "passed": sum(1 for r in results if r.passed),
            "failed": sum(1 for r in results if not r.passed),
            "p0_total": sum(1 for r in results if r.severity == "P0"),
            "p0_passed": sum(1 for r in results if r.severity == "P0" and r.passed),
            "p1_total": sum(1 for r in results if r.severity == "P1"),
            "p1_passed": sum(1 for r in results if r.severity == "P1" and r.passed),
        },
    }


__all__ = ["RULE_SPECS", "DIMENSIONS", "rule_metadata", "rule_ids", "run_all", "summarize"]