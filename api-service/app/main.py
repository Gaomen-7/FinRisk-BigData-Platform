"""FinRisk FastAPI service (T6).

Endpoints:
  GET  /health, /healthz         liveness + dependency/degradation flags
  GET  /ready                    readiness (PG mart+gov & RAG index)
  GET  /api/v1/overview          组合概览 + 12 指标 (risk_mart)
  GET  /api/v1/segments          受控分群风险 (risk_mart)
  GET  /api/v1/reconciliation    跨源对账明细与状态 (risk_mart)
  GET  /api/v1/runs              ETL 运行状态摘要 (fin_gov metadata)
  GET  /api/v1/governance/status 治理状态 + GOV-SEC-004 运行时闭合探针
  GET  /api/v1/governance/quality 质量明细 (fin_gov metadata)
  GET  /api/v1/lineage           sqlglot 表级 SQL 血缘
  GET  /api/v1/customers/{sk_id_curr}/profile HBase 客户画像点查 (旁路降级)
  POST /api/v1/text2sql          白名单 Text2SQL + RAG + AST + 熔断降级
"""
from __future__ import annotations

import logging
import re
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any, Optional

from fastapi import FastAPI, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from . import config, db as dbmod, hbase, lineage, queries, rag
from .text2sql import process_text2sql
from .whitelist import APP_VERSION, SERVICE_NAME, STAGE

logger = logging.getLogger("finrisk.api")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

_health_lock = threading.Lock()
_health_cache: dict[str, Any] = {"ts": 0.0, "data": None}
_health_ttl_seconds = 3.0
_startup_state: dict[str, Any] = {"rag": None, "lineage": None}
SK_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Idempotent limited-source RAG index build/load.
    try:
        idx = rag.ensure_index()
        _startup_state["rag"] = {"ready": True, "chunks": len(idx.get("chunks", []))}
    except Exception as exc:  # noqa: BLE001
        _startup_state["rag"] = {"ready": False, "error": type(exc).__name__}
        logger.warning("RAG index startup failed: %s", type(exc).__name__)
    # Parse and persist sqlglot table lineage (failure must not block API startup).
    try:
        _startup_state["lineage"] = lineage.ensure_lineage()
    except Exception as exc:  # noqa: BLE001
        _startup_state["lineage"] = {"persisted": False, "error": type(exc).__name__}
        logger.warning("lineage startup failed: %s", type(exc).__name__)
    yield
    dbmod.close_pools()


app = FastAPI(
    title="FinRisk-BigData-Platform API",
    version=APP_VERSION,
    description="Retail credit risk governance, whitelist Text2SQL & HBase profile point query (T6).",
    lifespan=lifespan,
)


class Text2SQLRequest(BaseModel):
    question: str = Field(..., description="Natural language question (<=500 chars)")
    execute: bool = Field(True, description="Execute generated SQL when true")
    stat_date: Optional[str] = Field(None, description="Optional YYYY-MM-DD partition")
    segment_type: Optional[str] = Field(None, description="Controlled segment_type filter")
    segment_value: Optional[str] = Field(None, description="Controlled segment_value filter")


def _labels() -> dict[str, str]:
    """Latest published mart partition label; env defaults are only a fallback when DB is empty/down."""
    try:
        rows = dbmod.mart_pool.query(
            "SELECT data_origin, evidence_label FROM risk_mart.ads_portfolio_risk_d "
            "ORDER BY stat_date DESC LIMIT 1"
        )
        if rows and rows[0].get("data_origin") and rows[0].get("evidence_label"):
            return {"data_origin": rows[0]["data_origin"],
                    "evidence_label": rows[0]["evidence_label"]}
    except Exception:  # noqa: BLE001 - health/fallback must never fail on label lookup
        pass
    return {"data_origin": config.AMBIENT_ORIGIN, "evidence_label": config.AMBIENT_LABEL}


def _degraded_response(status_code: int, *, guard_status: str, message: str,
                       extra: dict[str, Any] | None = None) -> JSONResponse:
    body: dict[str, Any] = {
        "status": "DEGRADED",
        "guard_status": guard_status,
        "message": message,
        "fallback_used": True,
        "fallback_reason": guard_status,
        "failed_rule_ids": [],
        **_labels(),
        "as_of_ts": None,
    }
    if extra:
        body.update(extra)
    return JSONResponse(status_code=status_code, content=body)


def _handle_query_error(exc: Exception) -> JSONResponse:
    if isinstance(exc, queries.QueryInputError):
        return _degraded_response(422, guard_status="INVALID_INPUT", message=str(exc))
    if isinstance(exc, queries.NotFound):
        return _degraded_response(404, guard_status="NOT_FOUND", message=str(exc))
    if isinstance(exc, dbmod.DatabaseTimeout):
        return _degraded_response(504, guard_status="DB_TIMEOUT", message="database statement timeout; not retried")
    if isinstance(exc, dbmod.DatabasePolicyError):
        return _degraded_response(403, guard_status="REJECTED_POLICY", message=str(exc))
    if isinstance(exc, dbmod.DatabaseUnavailable):
        return _degraded_response(503, guard_status="DB_UNAVAILABLE", message=str(exc))
    logger.exception("unexpected API error: %s", type(exc).__name__)
    return _degraded_response(503, guard_status="SERVICE_DEGRADED",
                              message=f"service temporarily degraded: {type(exc).__name__}")


def _probe_one(fn):
    box: dict[str, Any] = {}

    def run():
        try:
            box["value"] = fn()
        except Exception as exc:  # noqa: BLE001
            box["error"] = type(exc).__name__

    th = threading.Thread(target=run, daemon=True)
    th.start()
    return th, box


def _probe_dependencies(force: bool = False) -> dict[str, Any]:
    now = time.monotonic()
    with _health_lock:
        if not force and _health_cache["data"] is not None and (now - float(_health_cache["ts"])) < _health_ttl_seconds:
            return _health_cache["data"]
    probes = {
        "mart_db": lambda: dbmod.mart_pool.ping(),
        "gov_db": lambda: dbmod.gov_pool.ping(),
        "hbase": hbase.ping,
    }
    running = {name: _probe_one(fn) for name, fn in probes.items()}
    deadline = time.monotonic() + 2.5
    results: dict[str, Any] = {}
    for name, (th, box) in running.items():
        remaining = max(0.0, deadline - time.monotonic())
        th.join(remaining)
        if th.is_alive():
            results[name] = {"ok": False, "detail": "probe_timeout"}
        elif "error" in box:
            results[name] = {"ok": False, "detail": box["error"]}
        else:
            val = box.get("value")
            if isinstance(val, tuple) and len(val) == 2:
                results[name] = {"ok": bool(val[0]), "detail": str(val[1])}
            else:
                results[name] = {"ok": bool(val), "detail": "ok" if val else "failed"}
    try:
        rag_st = rag.index_status()
    except Exception as exc:  # noqa: BLE001
        rag_st = {"ready": False, "chunks": 0, "error": type(exc).__name__}
    results["rag"] = {
        "ok": bool(rag_st.get("ready")),
        "detail": f"chunks={rag_st.get('chunks', 0)}",
        "chunks": rag_st.get("chunks", 0),
        "source_paths": rag_st.get("source_paths", list(config.ALLOWED_DOCS)),
    }
    degraded_components = [name for name in ("mart_db", "gov_db", "hbase", "rag") if not results[name]["ok"]]
    llm_configured = bool(config.LLM_API_KEY)
    data = {
        "components": results,
        "degraded": bool(degraded_components),
        "degraded_components": degraded_components,
        "fallback_flags": {
            "hbase_bypass": not results["hbase"]["ok"],
            "text2sql_template_fallback": True if not llm_configured else False,
            "llm_mode": "llm_enabled" if llm_configured else "template_only_no_key",
            "rag_ready": bool(results["rag"]["ok"]),
        },
        "llm": {
            "configured": llm_configured,
            "timeout_seconds": config.LLM_TIMEOUT_SECONDS,
        },
        "probed_at": datetime.now(timezone.utc).isoformat(),
    }
    with _health_lock:
        _health_cache["ts"] = time.monotonic()
        _health_cache["data"] = data
    return data


@app.get("/health")
def health() -> dict[str, Any]:
    """Liveness probe used by Docker healthcheck / Nginx / acceptance scripts."""
    deps = _probe_dependencies(force=False)
    return {
        "status": "ok",
        "service": SERVICE_NAME,
        "version": APP_VERSION,
        "stage": STAGE,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "degraded": deps["degraded"],
        "degraded_components": deps["degraded_components"],
        "components": deps["components"],
        "fallback_flags": deps["fallback_flags"],
        "llm": deps["llm"],
        **_labels(),
    }


@app.get("/healthz")
def healthz() -> dict[str, Any]:
    """Detailed liveness + dependency/degradation status (always 200 when process alive)."""
    deps = _probe_dependencies(force=False)
    return {
        "status": "ok",
        "service": SERVICE_NAME,
        "version": APP_VERSION,
        "stage": STAGE,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "degraded": deps["degraded"],
        "degraded_components": deps["degraded_components"],
        "components": deps["components"],
        "fallback_flags": deps["fallback_flags"],
        "llm": deps["llm"],
        "probed_at": deps["probed_at"],
        **_labels(),
    }


@app.get("/ready")
def ready():
    deps = _probe_dependencies(force=True)
    ready_ok = bool(deps["components"]["mart_db"]["ok"] and deps["components"]["gov_db"]["ok"]
                    and deps["components"]["rag"]["ok"])
    payload = {
        "status": "ready" if ready_ok else "not_ready",
        "ready": ready_ok,
        "service": SERVICE_NAME,
        "version": APP_VERSION,
        "stage": STAGE,
        "components": deps["components"],
        "degraded": deps["degraded"],
        "degraded_components": deps["degraded_components"],
        "fallback_flags": deps["fallback_flags"],
        "llm": deps["llm"],
        "timestamp": datetime.now(timezone.utc).isoformat(),
        **_labels(),
    }
    return JSONResponse(status_code=200 if ready_ok else 503, content=payload)


@app.get("/")
def root() -> dict[str, Any]:
    return {
        "service": SERVICE_NAME,
        "status": "ok",
        "version": APP_VERSION,
        "stage": STAGE,
        "endpoints": [
            "/health", "/healthz", "/ready",
            "/api/v1/overview", "/api/v1/segments", "/api/v1/reconciliation",
            "/api/v1/runs", "/api/v1/governance/status", "/api/v1/governance/quality",
            "/api/v1/lineage", "/api/v1/customers/{sk_id_curr}/profile",
            "/api/v1/text2sql", "/docs",
        ],
        **_labels(),
    }


@app.get("/api/v1/overview")
def api_overview(stat_date: Optional[str] = Query(None)):
    try:
        return queries.get_overview(stat_date)
    except Exception as exc:  # noqa: BLE001
        return _handle_query_error(exc)


@app.get("/api/v1/segments")
def api_segments(
    stat_date: Optional[str] = Query(None),
    segment_type: Optional[str] = Query(None),
):
    try:
        return queries.get_segments(stat_date, segment_type)
    except Exception as exc:  # noqa: BLE001
        return _handle_query_error(exc)


@app.get("/api/v1/reconciliation")
def api_reconciliation(stat_date: Optional[str] = Query(None)):
    try:
        return queries.get_reconciliation(stat_date)
    except Exception as exc:  # noqa: BLE001
        return _handle_query_error(exc)


@app.get("/api/v1/runs")
def api_runs(
    limit: int = Query(20),
    include_drills: bool = Query(False),
):
    try:
        return queries.get_runs(limit=limit, include_drills=include_drills)
    except Exception as exc:  # noqa: BLE001
        return _handle_query_error(exc)


@app.get("/api/v1/governance/status")
def api_governance_status(stat_date: Optional[str] = Query(None)):
    try:
        return queries.get_governance_status(stat_date)
    except Exception as exc:  # noqa: BLE001
        return _handle_query_error(exc)


@app.get("/api/v1/governance/quality")
def api_governance_quality(
    stat_date: Optional[str] = Query(None),
    limit: int = Query(100),
    include_drills: bool = Query(False),
    batch_id: Optional[str] = Query(None),
):
    try:
        return queries.get_quality(stat_date=stat_date, limit=limit,
                                   include_drills=include_drills, batch_id=batch_id)
    except Exception as exc:  # noqa: BLE001
        return _handle_query_error(exc)


@app.get("/api/v1/governance/runs")
def api_governance_runs(
    limit: int = Query(20),
    include_drills: bool = Query(False),
):
    try:
        return queries.get_runs(limit=limit, include_drills=include_drills)
    except Exception as exc:  # noqa: BLE001
        return _handle_query_error(exc)


@app.get("/api/v1/lineage")
def api_lineage(
    name: Optional[str] = Query(None),
    table: Optional[str] = Query(None),
    limit: int = Query(200),
):
    try:
        return lineage.query_lineage(name=name, table=table, limit=limit)
    except Exception as exc:  # noqa: BLE001
        return _handle_query_error(exc)


@app.get("/api/v1/customers/{sk_id_curr}/profile")
def api_customer_profile(sk_id_curr: str):
    if not SK_ID_RE.fullmatch(sk_id_curr or ""):
        return JSONResponse(
            status_code=422,
            content={
                "status": "REJECTED_INPUT",
                "guard_status": "REJECTED_INPUT",
                "message": "sk_id_curr must match ^[A-Za-z0-9_-]{1,64}$",
                "degraded": False,
                "fallback_reason": None,
                "failed_rule_ids": [],
                **_labels(),
                "as_of_ts": None,
            },
        )
    try:
        return hbase.get_profile(sk_id_curr)
    except hbase.HBaseProfileNotFound:
        return JSONResponse(
            status_code=404,
            content={
                "status": "NOT_FOUND",
                "sk_id_curr": sk_id_curr,
                "salt_bucket": hbase.salt_bucket(sk_id_curr),
                "table": config.HBASE_TABLE,
                "degraded": False,
                "fallback_reason": "PROFILE_NOT_FOUND",
                "message": "客户画像不存在（HBase 点查未命中）",
                "failed_rule_ids": [],
                **_labels(),
                "as_of_ts": None,
            },
        )
    except hbase.HBaseUnavailable:
        # Controlled bypass degradation: 503 structured response, never 500,
        # and main PG endpoints remain available.
        return JSONResponse(
            status_code=503,
            content=hbase.degraded_payload(sk_id_curr, reason="HBASE_UNAVAILABLE"),
        )
    except Exception as exc:  # noqa: BLE001
        logger.exception("hbase profile unexpected error: %s", type(exc).__name__)
        return JSONResponse(status_code=503, content=hbase.degraded_payload(sk_id_curr, reason="HBASE_UNAVAILABLE"))


@app.get("/api/v1/hbase/customers/{sk_id_curr}")
def api_customer_profile_alias(sk_id_curr: str):
    return api_customer_profile(sk_id_curr)


@app.post("/api/v1/text2sql")
async def api_text2sql(payload: Text2SQLRequest):
    try:
        status_code, body = process_text2sql(
            payload.question,
            execute=payload.execute,
            stat_date=payload.stat_date,
            segment_type=payload.segment_type,
            segment_value=payload.segment_value,
        )
        return JSONResponse(status_code=status_code, content=body)
    except Exception as exc:  # noqa: BLE001 - Text2SQL must never 500
        logger.exception("text2sql endpoint unexpected error: %s", type(exc).__name__)
        return JSONResponse(
            status_code=503,
            content={
                "answer_summary": "Text2SQL 服务临时降级，请稍后重试；核心指标 REST 接口不受影响。",
                "sql": None, "rows": [], "columns": [], "metric_refs": [], "rag_sources": [],
                "guard_status": "SERVICE_DEGRADED",
                "fallback_used": True, "fallback_reason": "UNEXPECTED_DEGRADED",
                "candidate_metrics": [],
                "data_origin": config.AMBIENT_ORIGIN,
                "evidence_label": config.AMBIENT_LABEL,
                "as_of_ts": None,
                "failed_rule_ids": [],
            },
        )


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request: Request, exc: RequestValidationError):
    # Structured 422 for malformed body/params; Text2SQL contract fields kept top-level.
    errors = []
    for err in exc.errors():
        errors.append({"loc": list(err.get("loc", [])), "msg": err.get("msg", ""), "type": err.get("type", "")})
    return JSONResponse(
        status_code=422,
        content={
            "answer_summary": "请求参数校验失败（422）。",
            "guard_status": "REJECTED_INPUT",
            "fallback_used": True,
            "fallback_reason": "REQUEST_VALIDATION_ERROR",
            "message": "request validation failed",
            "errors": errors,
            "sql": None, "rows": [], "columns": [], "metrics": [], "metric_refs": [], "rag_sources": [],
            "candidate_metrics": [],
            "failed_rule_ids": [],
            **_labels(),
            "as_of_ts": None,
        },
    )