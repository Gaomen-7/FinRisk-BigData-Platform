"""Optional external LLM client with single-shot timeout/circuit breaker.

Hard rules:
  * No API key -> never opens a network connection (NO_API_KEY).
  * Timeout <= 8 seconds, single attempt, no retries.
  * Only RAG chunks passing the strict source allowlist are ever sent.
  * Failures always return a structured LLMResult; callers fall back to the
    deterministic template path and never raise HTTP 500.
"""
from __future__ import annotations

import json
import re
import socket
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any, Callable

from . import config, rag
from .whitelist import METRICS, WHITELIST_COLUMNS, WHITELIST_SCHEMA, WHITELIST_TABLES


@dataclass
class LLMResult:
    ok: bool
    sql: str | None = None
    reason: str = "OK"
    elapsed_ms: float = 0.0
    raw_preview: str = ""
    http_status: int | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "sql": self.sql,
            "reason": self.reason,
            "elapsed_ms": round(self.elapsed_ms, 2),
            "http_status": self.http_status,
        }


def _schema_prompt() -> str:
    lines = ["Allowed PostgreSQL schema (risk_mart only, 3 tables):"]
    for table in WHITELIST_TABLES:
        lines.append(f"  {WHITELIST_SCHEMA}.{table}({', '.join(WHITELIST_COLUMNS[table])})")
    lines.append("Metric dictionary (only these 12 IDs/codes are valid):")
    for m in METRICS:
        lines.append(f"  {m.metric_id} {m.code} {m.name} table={m.table} unit={m.unit}")
    return "\n".join(lines)


SYSTEM_PROMPT = """You are a constrained SQL generator for a bank risk data platform.
Generate ONLY one read-only PostgreSQL SELECT statement against risk_mart.
Hard rules: single SELECT statement; exactly one table from the whitelist; no CTE, no JOIN, no subquery, no UNION; no DML/DDL/GRANT/COPY/INTO; no SELECT * (COUNT(*) is allowed); no comments; LIMIT <= 500; use only whitelisted columns and standard aggregates.
If the question cannot be answered from the whitelist, return exactly: REFUSE
Do not invent metric IDs, tables or columns.

""" + _schema_prompt()


def build_llm_prompt(question: str, rag_sources: list[dict[str, Any]]) -> tuple[dict[str, str], list[dict[str, Any]]]:
    """Build the messages; hard-filter chunks by source_path/ref_id first."""
    safe_sources = rag.filter_allowed_chunks(rag_sources)
    context = rag.build_context(safe_sources, max_chars=config.RAG_MAX_CONTEXT_CHARS)
    user_prompt = (
        f"Question:\n{question.strip()}\n\n"
        f"Allowed documentation context (cite only if present):\n{context}\n\n"
        "Return one SQL statement only, or REFUSE."
    )
    return {"system": SYSTEM_PROMPT, "user": user_prompt}, safe_sources


def extract_sql_from_llm_text(text: str) -> str | None:
    if not isinstance(text, str):
        return None
    cleaned = text.strip()
    if not cleaned:
        return None
    if cleaned.upper().startswith("REFUSE"):
        return None
    fence = re.search(r"```(?:sql)?\s*(.*?)```", cleaned, flags=re.IGNORECASE | re.DOTALL)
    if fence:
        cleaned = fence.group(1).strip()
    # Otherwise take from the first SELECT keyword.
    m = re.search(r"\bSELECT\b", cleaned, flags=re.IGNORECASE)
    if not m:
        return None
    sql = cleaned[m.start():].strip()
    # If trailing prose after a semicolon exists, keep up to the first semicolon.
    if ";" in sql:
        first = sql.split(";", 1)[0].strip()
        if first:
            sql = first
    return sql or None


class LLMClient:
    def __init__(
        self,
        api_key: str | None = None,
        base_url: str | None = None,
        model: str | None = None,
        timeout: float | None = None,
        transport: Callable[[dict[str, Any], float], str] | None = None,
    ) -> None:
        self.api_key = (api_key if api_key is not None else config.LLM_API_KEY).strip()
        self.base_url = (base_url if base_url is not None else config.LLM_BASE_URL).strip()
        self.model = (model if model is not None else config.LLM_MODEL).strip() or "gpt-4o-mini"
        raw_timeout = config.LLM_TIMEOUT_SECONDS if timeout is None else timeout
        try:
            self.timeout = min(max(float(raw_timeout), 0.2), 8.0)
        except (TypeError, ValueError):
            self.timeout = 8.0
        self.transport = transport

    @property
    def configured(self) -> bool:
        return bool(self.api_key)

    def _endpoint(self) -> str:
        base = self.base_url or "https://api.openai.com/v1"
        base = base.rstrip("/")
        if base.endswith("/chat/completions"):
            return base
        return base + "/chat/completions"

    def _http_post(self, payload: dict[str, Any], timeout: float) -> str:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(
            self._endpoint(),
            data=body,
            method="POST",
            headers={
                "Authorization": f"Bearer {self.api_key}",
                "Content-Type": "application/json",
                "Accept": "application/json",
            },
        )
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read(512 * 1024).decode("utf-8", errors="replace")
            parsed = json.loads(raw)
        choices = parsed.get("choices") or []
        if not choices:
            raise ValueError("no choices")
        msg = choices[0].get("message") or {}
        content = msg.get("content")
        if not isinstance(content, str):
            raise ValueError("no content")
        return content

    def _call_with_deadline(self, payload: dict[str, Any]) -> tuple[str | None, str, float, str]:
        """Run one call with a hard wall-clock deadline via daemon thread."""
        box: dict[str, Any] = {}

        def runner() -> None:
            try:
                if self.transport is not None:
                    box["text"] = self.transport(payload, self.timeout)
                else:
                    box["text"] = self._http_post(payload, self.timeout)
            except BaseException as exc:  # noqa: BLE001
                box["error"] = exc

        start = time.monotonic()
        th = threading.Thread(target=runner, name="fin-llm-call", daemon=True)
        th.start()
        th.join(self.timeout + 0.05)
        elapsed = (time.monotonic() - start) * 1000.0
        if th.is_alive():
            return None, "LLM_TIMEOUT", elapsed, ""
        if "error" in box:
            exc = box["error"]
            if isinstance(exc, (TimeoutError, socket.timeout)):
                return None, "LLM_TIMEOUT", elapsed, ""
            if isinstance(exc, urllib.error.HTTPError):
                code = int(exc.code)
                if code == 429:
                    return None, "LLM_RATE_LIMITED", elapsed, ""
                if 500 <= code <= 599:
                    return None, "LLM_UPSTREAM_5XX", elapsed, ""
                return None, f"LLM_HTTP_{code}", elapsed, ""
            if isinstance(exc, (urllib.error.URLError, OSError)):
                reason = getattr(exc, "reason", exc)
                if isinstance(reason, (TimeoutError, socket.timeout)):
                    return None, "LLM_TIMEOUT", elapsed, ""
                return None, "LLM_NETWORK_ERROR", elapsed, ""
            return None, "LLM_CLIENT_ERROR", elapsed, ""
        text = box.get("text")
        if not isinstance(text, str):
            return None, "LLM_INVALID_RESPONSE", elapsed, ""
        return text, "OK", elapsed, text[:240]

    def generate_sql(self, question: str, rag_sources: list[dict[str, Any]]) -> LLMResult:
        messages, safe_sources = build_llm_prompt(question, rag_sources)
        # Defense in depth: context is built from safe_sources only.
        if any(s.get("source_path") not in config.ALLOWED_DOCS for s in safe_sources):
            return LLMResult(False, None, "RAG_SOURCE_FILTERED", 0.0)
        if not self.configured:
            return LLMResult(False, None, "NO_API_KEY", 0.0)
        payload = {
            "model": self.model,
            "temperature": 0,
            "max_tokens": config.LLM_MAX_TOKENS,
            "messages": [
                {"role": "system", "content": messages["system"]},
                {"role": "user", "content": messages["user"]},
            ],
        }
        text, reason, elapsed, preview = self._call_with_deadline(payload)
        if reason != "OK" or text is None:
            return LLMResult(False, None, reason, elapsed, preview)
        sql = extract_sql_from_llm_text(text)
        if not sql:
            return LLMResult(False, None, "LLM_INVALID_SQL", elapsed, preview)
        return LLMResult(True, sql, "OK", elapsed, preview)


default_llm_client = LLMClient()