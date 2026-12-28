"""FinRisk FastAPI service (T1 minimal health placeholder).

T1 scope: expose lightweight liveness endpoints only. Business endpoints for
metrics / reconciliation / whitelist Text2SQL are delivered in T6.
"""
from __future__ import annotations

import os
from datetime import datetime, timezone

from fastapi import FastAPI

APP_VERSION = "0.1.0-t1"
SERVICE_NAME = "fin-api"

app = FastAPI(
    title="FinRisk-BigData-Platform API",
    version=APP_VERSION,
    description="Retail credit risk governance & whitelist Text2SQL API (T1 health placeholder).",
)


@app.get("/health")
def health() -> dict:
    """Liveness probe used by Docker healthcheck / Nginx / acceptance scripts."""
    return {
        "status": "ok",
        "service": SERVICE_NAME,
        "version": APP_VERSION,
        "stage": "T1",
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


@app.get("/healthz")
def healthz() -> dict:
    """Alias liveness probe (200 when the process can serve requests)."""
    return {"status": "ok", "service": SERVICE_NAME, "stage": "T1"}


@app.get("/")
def root() -> dict:
    return {
        "service": SERVICE_NAME,
        "status": "ok",
        "stage": "T1",
        "endpoints": ["/health", "/healthz", "/docs"],
        "data_mode": os.getenv("FIN_DATA_MODE", "UNKNOWN_UNTIL_T2"),
    }