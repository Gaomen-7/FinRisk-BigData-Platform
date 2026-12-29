"""Runtime configuration for fin-api (never logs secrets)."""
from __future__ import annotations

import os
from pathlib import Path

from .whitelist import DATA_ORIGIN, EVIDENCE_LABEL


def _env(name: str, default: str = "") -> str:
    return os.getenv(name, default).strip()


def _env_float(name: str, default: float) -> float:
    raw = _env(name)
    if not raw:
        return default
    try:
        value = float(raw)
    except ValueError:
        return default
    return value


# Data labels are truth constants for the synthetic T2 batch used by T5/T6.
AMBIENT_ORIGIN = _env("FIN_DATA_ORIGIN", DATA_ORIGIN)
AMBIENT_LABEL = _env("FIN_EVIDENCE_LABEL", EVIDENCE_LABEL)

# Postgres connection settings. Both pools connect to fin_gov but use
# physically separate credentials/connections: mart_pool => risk_ro (lowest
# privilege, read-only); gov_pool => admin metadata reader (separate pool).
DB_HOST = _env("FIN_DB_HOST", "fin-pg")
DB_PORT = int(_env("FIN_DB_PORT", "5432"))
DB_NAME = _env("FIN_DB_NAME", "fin_gov")
MART_USER = _env("FIN_RISK_RO_USER", "risk_ro")
MART_PASSWORD = os.getenv("FIN_RISK_RO_PASSWORD", "")
GOV_USER = os.getenv("POSTGRES_USER", "fin_admin")
GOV_PASSWORD = os.getenv("POSTGRES_PASSWORD", "")

DB_CONNECT_TIMEOUT_SECONDS = max(0.5, _env_float("FIN_DB_CONNECT_TIMEOUT_SECONDS", 2.0))
DB_STATEMENT_TIMEOUT_MS = int(min(max(_env_float("FIN_DB_STATEMENT_TIMEOUT_MS", 5000.0), 500.0), 5000.0))
DB_LOCK_TIMEOUT_MS = int(min(max(_env_float("FIN_DB_LOCK_TIMEOUT_MS", 2000.0), 200.0), 2000.0))
DB_IDLE_TX_TIMEOUT_MS = int(min(max(_env_float("FIN_DB_IDLE_TX_TIMEOUT_MS", 5000.0), 500.0), 5000.0))
DB_POOL_MAX_SIZE = int(min(max(_env_float("FIN_DB_POOL_MAX_SIZE", 4.0), 1.0), 8.0))

# HBase REST (standalone container exposes 8085 inside finrisk_net).
HBASE_REST_URL = _env("HBASE_REST_URL", "http://fin-hbase:8085").rstrip("/")
HBASE_REST_URL_DEFAULT = "http://fin-hbase:8085"
HBASE_TABLE = "risk:client_profile_snapshot"
HBASE_COLUMN_FAMILY = "cf"
HBASE_TIMEOUT_SECONDS = min(max(_env_float("HBASE_TIMEOUT_SECONDS", 2.0), 0.2), 5.0)
HBASE_PROFILE_CACHE_SIZE = 128

# LLM optional path. Hard cap timeout at 8 seconds per HLD.
LLM_API_KEY = _env("LLM_API_KEY")
LLM_BASE_URL = _env("LLM_BASE_URL")
LLM_MODEL = _env("LLM_MODEL", "gpt-4o-mini")
LLM_TIMEOUT_SECONDS = min(max(_env_float("LLM_TIMEOUT_SECONDS", 8.0), 0.2), 8.0)
LLM_MAX_TOKENS = int(min(max(_env_float("LLM_MAX_TOKENS", 512.0), 64.0), 1024.0))

# Docs and RAG index. Inside container /app/docs is mounted read-only and
# /app/chroma_db is a persistent host directory.
APP_DIR = Path(__file__).resolve().parent
SERVICE_ROOT = APP_DIR.parent
DOCS_DIR = Path(_env("FIN_DOCS_DIR", str(SERVICE_ROOT / "docs")))
CHROMA_DIR = Path(_env("FIN_CHROMA_DIR", str(SERVICE_ROOT / "chroma_db")))
RAG_INDEX_PATH = CHROMA_DIR / "rag_index.json"

ALLOWED_DOCS: tuple[str, ...] = (
    "docs/bank_risk_metrics.md",
    "docs/risk_anomaly_cases.md",
    "docs/data_governance_rules.md",
)
RAG_TOP_K = 4
RAG_MAX_CONTEXT_CHARS = 6000


def docs_available() -> bool:
    return all((DOCS_DIR / Path(rel).name).is_file() for rel in ALLOWED_DOCS)


def doc_abs_path(rel_path: str) -> Path:
    return DOCS_DIR / Path(rel_path).name