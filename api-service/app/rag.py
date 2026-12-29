"""Limited-source offline RAG index (BM25, standard library only).

Only three project documents are indexed:
  docs/bank_risk_metrics.md
  docs/risk_anomaly_cases.md
  docs/data_governance_rules.md

Every chunk must carry a valid whitelist ``ref_id`` and an allowed
``source_path``.  The index is persisted to /app/chroma_db/rag_index.json
(idempotent rebuild on startup or doc-hash mismatch) and also kept in memory.
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import re
import threading
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from . import config
from .whitelist import CASE_IDS, GOV_RULE_IDS, METRIC_IDS

_CJK = r"\u4e00-\u9fff"
_TOKEN_RE = re.compile(rf"[A-Za-z0-9_]+|[{_CJK}]")
_REF_HEADING_RE = re.compile(r"^(#{1,4})\s+\[((?:METRIC|CASE)-\d{3}|GOV-[A-Z]{3}-\d{3})\]\s*(.*)$")
_ANY_HEADING_RE = re.compile(r"^(#{1,4})\s+(.*)$")
_ALLOWED_REFS = set(METRIC_IDS) | set(CASE_IDS) | set(GOV_RULE_IDS)

_lock = threading.Lock()
_memory_index: dict[str, Any] | None = None
_memory_signature: str | None = None


def tokenize(text: str) -> list[str]:
    base = [t.lower() for t in _TOKEN_RE.findall(text or "")]
    tokens: list[str] = list(base)
    # Chinese bigrams improve short Chinese query matching without a tokenizer.
    cjk_runs = re.findall(rf"[{_CJK}]+", text or "")
    for run in cjk_runs:
        if len(run) == 1:
            continue
        for i in range(len(run) - 1):
            tokens.append(run[i:i + 2])
    return tokens


def _source_hashes() -> dict[str, str]:
    hashes: dict[str, str] = {}
    for rel in config.ALLOWED_DOCS:
        p = config.doc_abs_path(rel)
        hashes[rel] = hashlib.sha256(p.read_bytes()).hexdigest() if p.is_file() else "MISSING"
    return hashes


def _parse_metadata(block: str, ref_id: str, doc_type: str) -> dict[str, Any]:
    def _grab(key: str) -> str:
        m = re.search(rf"{key}=([^|\n`]+)", block)
        return m.group(1).strip() if m else ""

    metric_scope_raw = _grab("metric_scope")
    related_rules_raw = _grab("related_rules")
    metric_scope = [x.strip() for x in metric_scope_raw.split(",") if x.strip() in METRIC_IDS]
    related_rules = [x.strip() for x in related_rules_raw.split(",") if x.strip() in GOV_RULE_IDS]
    if ref_id.startswith("METRIC-"):
        metric_scope = [ref_id]
        doc_type = "metric"
    return {
        "doc_type": doc_type,
        "severity": _grab("severity") or ("P1" if ref_id == "GOV-TIM-001" else "P0"),
        "metric_scope": metric_scope,
        "related_rules": related_rules,
    }


def _extract_chunks_from_doc(rel_path: str, raw: str) -> list[dict[str, Any]]:
    lines = raw.splitlines()
    chunks: list[dict[str, Any]] = []
    i = 0
    while i < len(lines):
        m = _REF_HEADING_RE.match(lines[i])
        if not m:
            i += 1
            continue
        level = len(m.group(1))
        ref_id = m.group(2)
        title = m.group(3).strip()
        if ref_id not in _ALLOWED_REFS:
            i += 1
            continue
        j = i + 1
        body: list[str] = [lines[i]]
        while j < len(lines):
            hm = _ANY_HEADING_RE.match(lines[j])
            if hm and len(hm.group(1)) <= level:
                break
            body.append(lines[j])
            j += 1
        content = "\n".join(body).strip()
        if rel_path == "docs/bank_risk_metrics.md":
            default_type = "metric"
        elif rel_path == "docs/risk_anomaly_cases.md":
            default_type = "risk_anomaly_case"
        else:
            default_type = "governance_rule"
        meta = _parse_metadata(content, ref_id, default_type)
        chunks.append({
            "chunk_id": hashlib.sha256(f"{rel_path}:{ref_id}".encode()).hexdigest()[:16],
            "ref_id": ref_id,
            "source_path": rel_path,
            "title": title or ref_id,
            "content": content,
            "content_sha256": hashlib.sha256(content.encode("utf-8")).hexdigest(),
            "token_count": len(tokenize(content)),
            **meta,
        })
        i = j
    return chunks


def build_chunks() -> list[dict[str, Any]]:
    chunks: list[dict[str, Any]] = []
    for rel in config.ALLOWED_DOCS:
        p = config.doc_abs_path(rel)
        if not p.is_file():
            continue
        text = p.read_text(encoding="utf-8", errors="replace")
        for ch in _extract_chunks_from_doc(rel, text):
            if ch["source_path"] not in config.ALLOWED_DOCS:
                continue
            if ch["ref_id"] not in _ALLOWED_REFS:
                continue
            chunks.append(ch)
    return chunks


def _build_stats(chunks: list[dict[str, Any]]) -> dict[str, Any]:
    docs_tokens = [tokenize(c["content"] + " " + c["title"]) for c in chunks]
    df: Counter[str] = Counter()
    total_len = 0
    for toks in docs_tokens:
        total_len += len(toks)
        for tok in set(toks):
            df[tok] += 1
    avgdl = (total_len / len(chunks)) if chunks else 1.0
    return {"df": dict(df), "avgdl": avgdl, "total_tokens": total_len}


def _persist_index(index: dict[str, Any]) -> bool:
    try:
        config.CHROMA_DIR.mkdir(parents=True, exist_ok=True)
        tmp = config.RAG_INDEX_PATH.with_name(
            f".rag_index.{os.getpid()}.{threading.get_ident()}.tmp"
        )
        tmp.write_text(json.dumps(index, ensure_ascii=False, indent=1), encoding="utf-8")
        os.replace(tmp, config.RAG_INDEX_PATH)
        return True
    except Exception:  # noqa: BLE001 - in-memory fallback is allowed
        return False


def ensure_index(force: bool = False) -> dict[str, Any]:
    """Idempotently load/build the limited-source index; safe per worker."""
    global _memory_index, _memory_signature
    source_hashes = _source_hashes()
    signature = hashlib.sha256(
        json.dumps(source_hashes, sort_keys=True).encode()
    ).hexdigest()
    with _lock:
        if not force and _memory_index is not None and _memory_signature == signature:
            return _memory_index
        persisted: dict[str, Any] | None = None
        if not force and config.RAG_INDEX_PATH.is_file():
            try:
                loaded = json.loads(config.RAG_INDEX_PATH.read_text(encoding="utf-8"))
                if loaded.get("signature") == signature and loaded.get("chunks"):
                    persisted = loaded
            except Exception:  # noqa: BLE001
                persisted = None
        if persisted is not None:
            idx = persisted
        else:
            chunks = build_chunks()
            idx = {
                "index_format": "finrisk-bm25-v1",
                "built_at": datetime.now(timezone.utc).isoformat(),
                "signature": signature,
                "source_hashes": source_hashes,
                "source_paths": list(config.ALLOWED_DOCS),
                "chunks": chunks,
                "stats": _build_stats(chunks),
                "persisted": False,
            }
            idx["persisted"] = _persist_index(idx)
        _memory_index = idx
        _memory_signature = signature
        return idx


def index_status() -> dict[str, Any]:
    try:
        idx = ensure_index()
    except Exception as exc:  # noqa: BLE001
        return {"ready": False, "chunks": 0, "error": type(exc).__name__,
                "index_path": str(config.RAG_INDEX_PATH)}
    refs = sorted({c["ref_id"] for c in idx["chunks"]})
    return {
        "ready": len(idx["chunks"]) > 0,
        "chunks": len(idx["chunks"]),
        "metric_chunks": len([r for r in refs if r.startswith("METRIC-")]),
        "case_chunks": len([r for r in refs if r.startswith("CASE-")]),
        "gov_chunks": len([r for r in refs if r.startswith("GOV-")]),
        "source_paths": list(idx.get("source_paths", config.ALLOWED_DOCS)),
        "source_hashes": idx.get("source_hashes", {}),
        "index_path": str(config.RAG_INDEX_PATH),
        "persisted": bool(idx.get("persisted")),
    }


def _validate_chunk(chunk: dict[str, Any]) -> bool:
    return (
        isinstance(chunk, dict)
        and chunk.get("source_path") in config.ALLOWED_DOCS
        and chunk.get("ref_id") in _ALLOWED_REFS
        and bool(chunk.get("ref_id"))
        and bool(chunk.get("source_path"))
    )


def filter_allowed_chunks(chunks: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [c for c in chunks if _validate_chunk(c)]


def search(question: str, k: int = 4, allowed_refs: set[str] | None = None) -> list[dict[str, Any]]:
    idx = ensure_index()
    chunks = [c for c in idx["chunks"] if _validate_chunk(c)]
    if allowed_refs is not None:
        chunks = [c for c in chunks if c["ref_id"] in allowed_refs]
    if not chunks:
        return []
    stats = idx["stats"]
    df = stats["df"]
    avgdl = float(stats["avgdl"] or 1.0)
    n_docs = len(chunks)
    q_tokens = tokenize(question)
    if not q_tokens:
        return []
    # Weight exact metric/case/gov IDs if present.
    q_lower = (question or "").lower()
    scored: list[tuple[float, dict[str, Any]]] = []
    for chunk in chunks:
        toks = tokenize(chunk["content"] + " " + chunk["title"])
        tf = Counter(toks)
        dl = max(1, len(toks))
        score = 0.0
        for term in q_tokens:
            freq = tf.get(term, 0)
            if not freq:
                continue
            idf = math.log(1.0 + (n_docs - df.get(term, 0) + 0.5) / (df.get(term, 0) + 0.5))
            score += idf * (freq * 2.5) / (freq + 1.5 * (1 - 0.75 + 0.75 * dl / avgdl))
        if chunk["ref_id"].lower() in q_lower:
            score += 12.0
        if chunk["title"].lower() in q_lower and len(chunk["title"]) >= 2:
            score += 4.0
        if score > 0:
            scored.append((score, chunk))
    scored.sort(key=lambda x: (-x[0], x[1]["ref_id"]))
    return [
        {
            "ref_id": c["ref_id"],
            "source_path": c["source_path"],
            "title": c["title"],
            "doc_type": c["doc_type"],
            "metric_scope": c.get("metric_scope", []),
            "related_rules": c.get("related_rules", []),
            "content_sha256": c["content_sha256"],
            "score": round(score, 6),
            "content": c["content"],
        }
        for score, c in scored[:k]
    ]


def get_chunk_by_ref(ref_id: str) -> dict[str, Any] | None:
    idx = ensure_index()
    for c in idx["chunks"]:
        if c["ref_id"] == ref_id and _validate_chunk(c):
            return dict(c)
    return None


def rag_sources_public(sources: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Strip heavy content before attaching to API response, keeping provenance."""
    out = []
    for s in filter_allowed_chunks(sources):
        out.append({
            "ref_id": s["ref_id"],
            "source_path": s["source_path"],
            "title": s.get("title", ""),
            "doc_type": s.get("doc_type", ""),
            "score": s.get("score", 0),
            "content_sha256": s.get("content_sha256", ""),
        })
    return out


def build_context(sources: list[dict[str, Any]], max_chars: int | None = None) -> str:
    """Render allowed chunks into the generator context, hard-filtered by source."""
    limit = max_chars or config.RAG_MAX_CONTEXT_CHARS
    parts: list[str] = []
    total = 0
    for s in filter_allowed_chunks(sources):
        block = f"[{s['ref_id']}] ({s['source_path']})\n{s.get('content', '')}\n"
        if total + len(block) > limit:
            block = block[: max(0, limit - total)]
        if block:
            parts.append(block)
            total += len(block)
        if total >= limit:
            break
    return "\n".join(parts)