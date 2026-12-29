"""Whitelist Text2SQL orchestrator: pre-check -> limited RAG -> template/LLM
-> sqlglot AST guard -> risk_ro parameterized execution -> fallback matrix.
"""
from __future__ import annotations

import re
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any

from . import config, db as dbmod, rag
from .ast_guard import SqlGuardError, GuardResult, validate_sql
from .llm import LLMClient, default_llm_client
from .whitelist import (
    ALLOWED_LABELS, ALLOWED_SEGMENTS, ALLOWED_SEGMENT_TYPES, DANGEROUS_SQL_PATTERNS,
    DEFAULT_LIMIT, MAX_QUESTION_CHARS, MAX_ROWS, MAX_SEGMENT_VALUE_CHARS,
    METRIC_BY_ID, METRIC_IDS, METRICS, PROMPT_INJECTION_PATTERNS,
    SENSITIVE_DETAIL_PATTERNS, WHITELIST_SCHEMA,
)


def json_safe(value: Any) -> Any:
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, dict):
        return {k: json_safe(v) for k, v in value.items()}
    if isinstance(value, list):
        return [json_safe(v) for v in value]
    return value


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _base_response(**overrides: Any) -> dict[str, Any]:
    base = {
        "answer_summary": "",
        "sql": None,
        "rows": [],
        "columns": [],
        "metric_refs": [],
        "rag_sources": [],
        "guard_status": "NO_SQL_GENERATED",
        "fallback_used": False,
        "fallback_reason": None,
        "candidate_metrics": [],
        "data_origin": config.AMBIENT_ORIGIN,
        "evidence_label": config.AMBIENT_LABEL,
        "as_of_ts": None,
        "executed": False,
        "llm_attempted": False,
        "llm_configured": bool(default_llm_client.configured),
        "llm_timeout_seconds": config.LLM_TIMEOUT_SECONDS,
        "stat_date": None,
        "table": None,
        "guard_notes": [],
        "failed_rule_ids": [],
    }
    base.update(overrides)
    return base


def _labels_from_rows(rows: list[dict[str, Any]]) -> tuple[str, str, str | None]:
    origin = config.AMBIENT_ORIGIN
    label = config.AMBIENT_LABEL
    as_of = None
    for r in rows:
        if isinstance(r, dict):
            o = r.get("data_origin")
            l = r.get("evidence_label")
            if isinstance(o, str) and o:
                origin = o
            if isinstance(l, str) and l in ALLOWED_LABELS:
                label = l
            if r.get("as_of_ts") is not None:
                as_of = json_safe(r["as_of_ts"])
            break
    return origin, label, as_of


def _reject_response(status_code: int, *, guard_status: str, code: str, message: str,
                     extras: dict[str, Any] | None = None) -> tuple[int, dict[str, Any]]:
    body = _base_response(
        guard_status=guard_status,
        fallback_reason=code,
        rejection_code=code,
        message=message,
        failed_rule_ids=["GOV-SEC-004"] if guard_status.startswith("REJECTED") else [],
    )
    if extras:
        body.update(extras)
    return status_code, body


def _has_any(patterns: tuple[str, ...], text: str) -> str | None:
    for pat in patterns:
        if re.search(pat, text, flags=re.IGNORECASE):
            return pat
    return None


def input_precheck(question: Any) -> tuple[int, dict[str, Any]] | None:
    if not isinstance(question, str):
        return _reject_response(422, guard_status="REJECTED_INPUT", code="INVALID_QUESTION_TYPE",
                                message="question must be a string")
    q = question.strip()
    if not q:
        return _reject_response(422, guard_status="REJECTED_INPUT", code="EMPTY_QUESTION",
                                message="question must not be empty")
    if len(q) > MAX_QUESTION_CHARS:
        return _reject_response(422, guard_status="REJECTED_INPUT", code="QUESTION_TOO_LONG",
                                message=f"question exceeds {MAX_QUESTION_CHARS} characters")
    if any(ord(ch) < 32 and ch not in "\n\r\t" for ch in q):
        return _reject_response(422, guard_status="REJECTED_INPUT", code="CONTROL_CHAR",
                                message="control characters are not allowed in question")
    hit = _has_any(PROMPT_INJECTION_PATTERNS, q)
    if hit:
        return _reject_response(422, guard_status="REJECTED_INPUT", code="PROMPT_INJECTION",
                                message="prompt injection pattern detected; request rejected")
    hit = _has_any(SENSITIVE_DETAIL_PATTERNS, q)
    if hit:
        return _reject_response(403, guard_status="REJECTED_POLICY", code="SENSITIVE_DETAIL_REQUEST",
                                message="only aggregated risk metrics are queryable; sensitive detail/PII requests are rejected")
    hit = _has_any(DANGEROUS_SQL_PATTERNS, q)
    if hit:
        return _reject_response(403, guard_status="REJECTED_POLICY", code="FORBIDDEN_SQL_OR_TABLE_REFERENCE",
                                message="request mentions forbidden SQL construct, system table or non-whitelist schema")
    if re.search(r"^\s*(select|with|insert|update|delete|drop|alter|create|grant|copy|truncate|merge|set|show|explain)\b",
                 q, flags=re.IGNORECASE):
        return _reject_response(403, guard_status="REJECTED_POLICY", code="RAW_SQL_NOT_ACCEPTED",
                                message="raw SQL text is not accepted; ask a natural-language question about a whitelisted metric")
    # Unknown/fake metric IDs must never appear in metric_refs.
    unknown_tokens = re.findall(r"\bMETRIC-\d+\b", q, flags=re.IGNORECASE)
    for tok in unknown_tokens:
        if tok.upper() not in METRIC_IDS:
            return _reject_response(422, guard_status="REJECTED_POLICY", code="UNKNOWN_METRIC_ID",
                                    message=f"metric id {tok} is not in METRIC-001..METRIC-012",
                                    extras={"metric_refs": [], "candidate_metrics": _candidates()})
    if re.search(r"UNKNOWN[-_ ]?METRIC|FAKE[-_ ]?METRIC|METRIC[-_ ]?ID", q, flags=re.IGNORECASE):
        return _reject_response(422, guard_status="REJECTED_POLICY", code="UNKNOWN_METRIC_ID",
                                message="unknown/fake metric identifiers are not accepted",
                                extras={"metric_refs": [], "candidate_metrics": _candidates()})
    return None


def _normalize_text(s: str) -> str:
    return re.sub(r"\s+", "", s).lower()


def match_metrics(question: str) -> tuple[list[Any], str]:
    """Return (matched metric list, match mode). Empty list = no metric match.

    Longest alias wins; equal-best distinct metrics are treated as ambiguous
    candidates rather than guessing a formula.
    """
    q = _normalize_text(question)
    explicit = []
    for mid in METRIC_IDS:
        if _normalize_text(mid) in q:
            explicit.append(METRIC_BY_ID[mid])
    if explicit:
        return explicit, "explicit_id"
    scored: list[tuple[int, Any, str]] = []
    for metric in METRICS:
        aliases = set(metric.aliases) | {metric.name, metric.code}
        best_len = 0
        best_alias = ""
        for alias in aliases:
            a = _normalize_text(alias)
            if a and a in q and len(a) > best_len:
                best_len = len(a)
                best_alias = alias
        if best_len > 0:
            scored.append((best_len, metric, best_alias))
    if not scored:
        return [], "none"
    max_len = max(x[0] for x in scored)
    top = [x for x in scored if x[0] == max_len]
    distinct = {x[1].metric_id for x in top}
    if len(distinct) == 1:
        return [top[0][1]], "alias"
    # Multiple distinct metrics tie: return all as ambiguous candidates.
    return [x[1] for x in top], "ambiguous"


def _candidates() -> list[dict[str, Any]]:
    return [
        {
            "metric_id": m.metric_id,
            "code": m.code,
            "name": m.name,
            "unit": m.unit,
            "example_question": m.example_question,
        }
        for m in METRICS
    ]


def _parse_date(raw: str | None) -> str | None:
    if raw is None:
        return None
    if not isinstance(raw, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", raw.strip()):
        raise ValueError("stat_date must match YYYY-MM-DD")
    try:
        d = datetime.strptime(raw.strip(), "%Y-%m-%d").date()
    except ValueError as exc:
        raise ValueError("stat_date is not a valid calendar date") from exc
    if d < date(2000, 1, 1) or d > date(2100, 1, 1):
        raise ValueError("stat_date out of supported range")
    return d.isoformat()


def resolve_stat_date(requested: str | None, pool=None) -> str:
    p = pool or dbmod.mart_pool
    parsed = _parse_date(requested)
    if parsed:
        return parsed
    rows = p.query("SELECT max(stat_date) AS d FROM risk_mart.ads_portfolio_risk_d")
    if not rows or rows[0].get("d") is None:
        raise dbmod.DatabaseUnavailable("no published stat_date in risk_mart")
    d = rows[0]["d"]
    return d.isoformat() if isinstance(d, date) else str(d)


def parse_top_n(question: str) -> int | None:
    m = re.search(r"(?:top|前)\s*(\d{1,4})", question, flags=re.IGNORECASE)
    if not m:
        return None
    try:
        n = int(m.group(1))
    except ValueError:
        return None
    if n <= 0:
        return None
    return min(n, MAX_ROWS)


def sql_literal(value: Any) -> str:
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        return repr(value)
    s = str(value).replace("'", "''")
    return f"'{s}'"


def render_validation_sql(sql_with_placeholders: str, params: list[Any]) -> str:
    """Substitute validated bound values only for AST validation/display SQL."""
    parts = sql_with_placeholders.split("%s")
    if len(parts) - 1 != len(params):
        raise ValueError("SQL placeholder/param count mismatch")
    out = [parts[0]]
    for val, tail in zip(params, parts[1:]):
        out.append(sql_literal(val))
        out.append(tail)
    return "".join(out)


def build_template(metric, stat_date: str, *, segment_type: str | None = None,
                   segment_value: str | None = None, top_n: int | None = None,
                   question: str = "") -> tuple[str, list[Any], str]:
    if segment_type:
        if segment_type not in ALLOWED_SEGMENT_TYPES:
            raise ValueError(f"segment_type must be one of {ALLOWED_SEGMENT_TYPES}")
        if not metric.segment_supported:
            raise ValueError(f"{metric.metric_id} does not support segment grouping")
        if segment_value is not None:
            if not isinstance(segment_value, str) or len(segment_value) > MAX_SEGMENT_VALUE_CHARS:
                raise ValueError("segment_value invalid")
            if segment_value not in ALLOWED_SEGMENTS.get(segment_type, ()):
                raise ValueError("segment_value is not in the controlled enum for segment_type")
        limit = min(top_n or DEFAULT_LIMIT, MAX_ROWS)
        sql = (
            "SELECT stat_date, segment_type, segment_value, "
            f"{metric.code} AS metric_value, data_origin, evidence_label, as_of_ts "
            "FROM risk_mart.dws_risk_segment_d "
            "WHERE stat_date = %s AND segment_type = %s"
        )
        params: list[Any] = [stat_date, segment_type]
        if segment_value is not None:
            sql += " AND segment_value = %s"
            params.append(segment_value)
        sql += f" ORDER BY {metric.code} DESC, segment_value ASC LIMIT %s"
        params.append(limit)
        return sql, params, "dws_risk_segment_d"
    # Portfolio snapshot query (also the only valid table for METRIC-012).
    sql = (
        f"SELECT stat_date, {metric.code} AS metric_value, data_origin, evidence_label, as_of_ts "
        "FROM risk_mart.ads_portfolio_risk_d WHERE stat_date = %s LIMIT 1"
    )
    return sql, [stat_date], "ads_portfolio_risk_d"


def _rag_sources_for_question(question: str, metric_ids: list[str]) -> list[dict[str, Any]]:
    sources: list[dict[str, Any]] = []
    seen: set[str] = set()
    for mid in metric_ids:
        ch = rag.get_chunk_by_ref(mid)
        if ch:
            ch = dict(ch)
            ch.setdefault("score", 20.0)
            sources.append(ch)
            seen.add(mid)
    for item in rag.search(question, k=config.RAG_TOP_K):
        if item["ref_id"] in seen:
            continue
        sources.append(item)
        seen.add(item["ref_id"])
        if len(sources) >= max(len(metric_ids), config.RAG_TOP_K):
            break
    return rag.filter_allowed_chunks(sources)[:6]


def _answer_summary(metric, rows: list[dict[str, Any]], stat_date: str | None) -> str:
    ref = f"[{metric.metric_id}]"
    if not rows:
        return (f"{ref} {metric.name}（{metric.code}）在 stat_date={stat_date} 暂无已发布数据；"
                "请确认 T5 发布分区或稍后重试（模拟数据标签以行内字段为准）。")
    first = rows[0]
    val = first.get("metric_value")
    if isinstance(val, float):
        val_txt = f"{val:.8f}".rstrip("0").rstrip(".")
    else:
        val_txt = str(val)
    extra = ""
    if metric.value_type == "ratio" and isinstance(val, (int, float)):
        extra = f"（约 {float(val) * 100:.2f}%）"
    scope = ""
    if len(rows) > 1 and "segment_value" in first:
        scope = f"，共返回 {len(rows)} 个受控分群行，首行为 {first.get('segment_type')}={first.get('segment_value')}"
    return (f"{ref} {metric.name} = {val_txt}{extra}{scope}；口径来源 {metric.table}，"
            f"stat_date={stat_date}；数据标签：{first.get('data_origin', config.AMBIENT_ORIGIN)} / "
            f"{first.get('evidence_label', config.AMBIENT_LABEL)}。")


def _load_rag_only_answer(question: str, status_code: int = 200,
                          reason: str = "NO_METRIC_MATCH") -> tuple[int, dict[str, Any]]:
    hits = rag.search(question, k=config.RAG_TOP_K)
    # Pure CASE/GOV hits must never generate SQL; explain with citations only.
    sources = rag.rag_sources_public(hits)
    refs = [s["ref_id"] for s in sources]
    summary = "未命中受控指标字典（METRIC-001..METRIC-012），不生成也不执行任何 SQL。"
    if refs:
        summary += " 命中说明性知识块：" + "、".join(f"[{r}]" for r in refs) + "；仅作解释/排障参考，不构成新表或新公式依据。"
    summary += " 请从候选指标中选择一个受控指标问法。"
    body = _base_response(
        answer_summary=summary,
        guard_status="NO_SQL_GENERATED",
        fallback_used=True,
        fallback_reason=reason,
        candidate_metrics=_candidates(),
        rag_sources=sources,
        metric_refs=[],
    )
    return status_code, body


def process_text2sql(
    question: Any,
    *,
    execute: bool = True,
    stat_date: str | None = None,
    segment_type: str | None = None,
    segment_value: str | None = None,
    llm_client: LLMClient | None = None,
    pool=None,
) -> tuple[int, dict[str, Any]]:
    pool = pool or dbmod.mart_pool
    client = llm_client or default_llm_client

    rejected = input_precheck(question)
    if rejected is not None:
        return rejected
    q = question.strip()

    if segment_type is not None:
        if not isinstance(segment_type, str) or segment_type not in ALLOWED_SEGMENT_TYPES:
            return _reject_response(422, guard_status="REJECTED_POLICY", code="INVALID_SEGMENT_TYPE",
                                    message=f"segment_type must be one of {list(ALLOWED_SEGMENT_TYPES)}")
    if segment_value is not None and not isinstance(segment_value, str):
        return _reject_response(422, guard_status="REJECTED_POLICY", code="INVALID_SEGMENT_VALUE",
                                message="segment_value must be a string")

    matched, match_mode = match_metrics(q)
    if not matched:
        return _load_rag_only_answer(q, 200, "NO_METRIC_MATCH")
    if match_mode == "ambiguous" or len(matched) > 1:
        body = _base_response(
            answer_summary="问题同时命中多个受控指标/未指定指标 ID，按口径不猜测公式，请明确选择候选指标或使用 METRIC-xxx。",
            guard_status="NO_SQL_GENERATED",
            fallback_used=True,
            fallback_reason="AMBIGUOUS_METRIC",
            candidate_metrics=_candidates(),
            rag_sources=rag.rag_sources_public(_rag_sources_for_question(q, [])),
        )
        return 200, body
    metric = matched[0]

    # METRIC-012 cannot be used for segment grouping (recon has no segment affinity).
    if segment_type and not metric.segment_supported:
        return _reject_response(
            422, guard_status="REJECTED_POLICY", code="METRIC_SEGMENT_NOT_SUPPORTED",
            message=f"{metric.metric_id} recon_diff_rate is only valid on ads_portfolio_risk_d / recon semantics, not segment grouping",
            extras={"metric_refs": [metric.metric_id], "candidate_metrics": _candidates()},
        )

    try:
        resolved_date = resolve_stat_date(stat_date, pool)
        top_n = parse_top_n(q)
        template_sql, template_params, template_table = build_template(
            metric, resolved_date, segment_type=segment_type,
            segment_value=segment_value, top_n=top_n, question=q,
        )
        validation_sql = render_validation_sql(template_sql, template_params)
        template_guard = validate_sql(validation_sql)
    except ValueError as exc:
        return _reject_response(422, guard_status="REJECTED_POLICY", code="INVALID_FILTER",
                                message=str(exc), extras={"metric_refs": [metric.metric_id]})
    except dbmod.DatabaseUnavailable as exc:
        return _reject_response(503, guard_status="DB_UNAVAILABLE", code="DB_UNAVAILABLE",
                                message=str(exc), extras={"metric_refs": [metric.metric_id]})
    except dbmod.DatabaseTimeout:
        return _reject_response(504, guard_status="DB_TIMEOUT", code="DB_TIMEOUT",
                                message="database statement timeout", extras={"metric_refs": [metric.metric_id]})
    except dbmod.DatabasePolicyError:
        return _reject_response(403, guard_status="REJECTED_POLICY", code="DB_ROLE_REJECTED",
                                message="risk_ro rejected the query", extras={"metric_refs": [metric.metric_id]})

    if not template_guard.allowed:
        return _reject_response(
            template_guard.http_status or 422,
            guard_status=template_guard.guard_status,
            code=template_guard.rejection_code or "TEMPLATE_GUARD_REJECTED",
            message=template_guard.message or "template SQL rejected by AST guard",
            extras={"metric_refs": [metric.metric_id], "failed_rule_ids": ["GOV-SEC-004"]},
        )

    rag_sources = _rag_sources_for_question(q, [metric.metric_id])
    public_sources = rag.rag_sources_public(rag_sources)

    fallback_used = True
    fallback_reason: str | None = "NO_API_KEY"
    llm_attempted = False
    llm_elapsed_ms: float | None = None
    selected_guard: GuardResult = template_guard
    selected_exec_sql = template_sql
    selected_exec_params: list[Any] | None = template_params

    if client is not None and client.configured:
        llm_attempted = True
        llm_res = client.generate_sql(q, rag_sources)
        llm_elapsed_ms = round(llm_res.elapsed_ms, 2)
        if not llm_res.ok:
            fallback_used = True
            fallback_reason = llm_res.reason or "LLM_ERROR"
        else:
            llm_guard = validate_sql(llm_res.sql)
            allowed_tables = {f"{WHITELIST_SCHEMA}.ads_portfolio_risk_d"}
            if metric.segment_supported:
                allowed_tables.add(f"{WHITELIST_SCHEMA}.dws_risk_segment_d")
            if segment_type:
                allowed_tables = {f"{WHITELIST_SCHEMA}.dws_risk_segment_d"}
            if not llm_guard.allowed:
                fallback_used = True
                fallback_reason = f"LLM_AST_REJECTED:{llm_guard.rejection_code}"
            elif llm_guard.table not in allowed_tables:
                fallback_used = True
                fallback_reason = "LLM_TABLE_OUT_OF_METRIC_SCOPE"
            else:
                fallback_used = False
                fallback_reason = None
                selected_guard = llm_guard
                # LLM SQL is executed through the same risk_ro pool after AST guard.
                selected_exec_sql = llm_guard.sql or ""
                selected_exec_params = None

    rows: list[dict[str, Any]] = []
    columns: list[str] = []
    executed = False
    if execute:
        try:
            rows_raw, columns = pool.execute_read(
                selected_exec_sql, params=selected_exec_params, max_rows=MAX_ROWS
            )
            rows = [json_safe(r) for r in rows_raw]
            executed = True
        except dbmod.DatabaseTimeout:
            return _reject_response(
                504, guard_status="DB_TIMEOUT", code="DB_TIMEOUT",
                message="query exceeded risk_ro statement_timeout=5s; not retried",
                extras={"sql": selected_guard.sql, "metric_refs": [metric.metric_id],
                        "rag_sources": public_sources, "fallback_used": fallback_used,
                        "fallback_reason": fallback_reason, "llm_attempted": llm_attempted,
                        "stat_date": resolved_date, "table": selected_guard.table,
                        "failed_rule_ids": []},
            )
        except dbmod.DatabasePolicyError as exc:
            return _reject_response(
                403, guard_status="REJECTED_POLICY", code="DB_ROLE_REJECTED",
                message=str(exc),
                extras={"sql": selected_guard.sql, "metric_refs": [metric.metric_id],
                        "rag_sources": public_sources, "fallback_used": fallback_used,
                        "fallback_reason": fallback_reason, "llm_attempted": llm_attempted,
                        "stat_date": resolved_date, "table": selected_guard.table,
                        "failed_rule_ids": ["GOV-SEC-004"]},
            )
        except dbmod.DatabaseUnavailable as exc:
            return _reject_response(
                503, guard_status="DB_UNAVAILABLE", code="DB_UNAVAILABLE",
                message=str(exc),
                extras={"sql": selected_guard.sql, "metric_refs": [metric.metric_id],
                        "rag_sources": public_sources, "fallback_used": fallback_used,
                        "fallback_reason": fallback_reason, "llm_attempted": llm_attempted,
                        "stat_date": resolved_date, "table": selected_guard.table},
            )

    origin, label, as_of = _labels_from_rows(rows)
    if as_of is None:
        as_of = _now_iso()
    summary = _answer_summary(metric, rows, resolved_date) if executed else (
        f"[{metric.metric_id}] 已生成并通过 sqlglot AST 护栏的只读 SQL（未执行：execute=false）。"
    )
    if fallback_used and fallback_reason and fallback_reason != "NO_API_KEY":
        summary += f" 本次已触发熔断降级（{fallback_reason}），使用确定性模板回答。"
    body = _base_response(
        answer_summary=summary,
        sql=selected_guard.sql,
        rows=rows,
        columns=columns,
        metric_refs=[metric.metric_id],
        rag_sources=public_sources,
        guard_status="ALLOWED" if selected_guard.allowed else "REJECTED",
        fallback_used=fallback_used,
        fallback_reason=fallback_reason,
        candidate_metrics=[],
        data_origin=origin,
        evidence_label=label,
        as_of_ts=as_of,
        executed=executed,
        llm_attempted=llm_attempted,
        llm_configured=bool(client.configured),
        llm_timeout_seconds=float(client.timeout),
        llm_elapsed_ms=llm_elapsed_ms,
        stat_date=resolved_date,
        table=selected_guard.table,
        guard_notes=list(selected_guard.notes),
        failed_rule_ids=[],
    )
    return 200, body