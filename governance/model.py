"""Shared model, isolation guards and data-access context for T5 governance rules.

Top-level imports are stdlib only so host-side pytest can import this module
without pyarrow/psycopg installed. Heavy dependencies are imported lazily.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

ORIGIN = "SYNTHETIC_HOME_CREDIT_SEED42"
LABEL = "模拟"
KAGGLE_ORIGIN = "KAGGLE_HOME_CREDIT"
VALID_ORIGINS = (KAGGLE_ORIGIN, ORIGIN)
VALID_LABELS = ("实测", "模拟")
ORIGIN_LABEL_PAIRS = {(KAGGLE_ORIGIN, "实测"), (ORIGIN, "模拟")}

DIMENSIONS = (
    "COMPLETENESS",
    "UNIQUENESS",
    "CONSISTENCY",
    "ACCURACY",
    "TIMELINESS",
    "COMPLIANCE",
)

WHITELIST_TABLES = (
    "ads_portfolio_risk_d",
    "dws_risk_segment_d",
    "ads_recon_check_d",
)

STAGING_TABLES = {
    "ads_portfolio_risk_d": "ads_portfolio_risk_d_stg",
    "dws_risk_segment_d": "dws_risk_segment_d_stg",
    "ads_recon_check_d": "ads_recon_check_d_stg",
}

# Exact column contract from docs/bank_risk_metrics.md section 6 (and 02_risk_mart_ddl.sql).
WHITELIST_COLUMNS: dict[str, list[str]] = {
    "ads_portfolio_risk_d": [
        "stat_date", "data_origin", "evidence_label", "apply_cnt", "default_cnt", "default_rate",
        "avg_credit_amt", "cash_loan_rate", "annuity_income_ratio", "bureau_active_per_client",
        "bureau_overdue_client_rate", "instalment_dpd_pos_rate", "instalment_dpd30_rate",
        "prev_refuse_rate", "recon_diff_rate", "bureau_covered_cnt", "due_instalment_cnt",
        "prev_app_cnt", "as_of_ts",
    ],
    "dws_risk_segment_d": [
        "stat_date", "segment_type", "segment_value", "data_origin", "evidence_label", "apply_cnt",
        "default_cnt", "default_rate", "avg_credit_amt", "cash_loan_rate", "annuity_income_ratio",
        "bureau_active_per_client", "bureau_overdue_client_rate", "instalment_dpd_pos_rate",
        "instalment_dpd30_rate", "prev_refuse_rate", "bureau_covered_cnt", "due_instalment_cnt",
        "prev_app_cnt", "as_of_ts",
    ],
    "ads_recon_check_d": [
        "stat_date", "source_system", "recon_rule_code", "source_cnt", "target_cnt", "cnt_diff",
        "source_amt", "target_amt", "amt_diff", "recon_status", "data_origin", "evidence_label",
        "as_of_ts",
    ],
}

ALLOWED_SEGMENTS: dict[str, tuple[str, ...]] = {
    "AGE_BAND": ("<25", "25-34", "35-44", "45-54", "55+"),
    "INCOME_BAND": ("<100000", "100000-149999", "150000-199999", "200000-299999", ">=300000", "Unknown"),
    "EDUCATION": (
        "Academic degree", "Higher education", "Secondary / secondary special",
        "Incomplete higher", "Lower secondary", "Other",
    ),
    "REGION_RATING": ("1", "2", "3"),
}

PII_COLUMN_REGEX = re.compile(
    r"(?i)(sk_id_curr|sk_id_prev|sk_id_bureau|name_|phone|mobile|email|passport|id_card|"
    r"id_number|address|employer|ip_address|device_id|_id$)"
)
SENSITIVE_CONTENT_PATTERNS = (
    re.compile(r"1[3-9]\d{9}"),          # mainland mobile number pattern
    re.compile(r"[1-9]\d{16}[\dXx]"),    # 18-char id-card-like pattern
)

ALLOWED_SEGMENT_TYPES = tuple(ALLOWED_SEGMENTS.keys())
PROGRESSED_HTTP_ERRORS = ("OperationalError", "InterfaceError")

NORMAL_STAGING_SCHEMA = "risk_staging"
DRILL_STAGING_PREFIX = "risk_staging_drill_"
NORMAL_WAREHOUSE_ROOT = Path("/warehouse_hdfs")
DRILL_ROOT = Path("/warehouse_hdfs/drill_sandbox")
DRILL_BATCH_PREFIX = "DRILL-"
SCHEMA_RE = re.compile(r"^[a-z][a-z0-9_]{2,62}$")
BATCH_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{2,63}$")
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
DEFAULT_SLA_MINUTES = 45.0


@dataclass
class RuleResult:
    rule_id: str
    dimension: str
    severity: str
    passed: bool
    observed_value: Any
    threshold: str
    sample_evidence_hash: str = ""

    def to_dict(self) -> dict:
        return {
            "rule_id": self.rule_id,
            "dimension": self.dimension,
            "severity": self.severity,
            "passed": bool(self.passed),
            "observed_value": self.observed_value,
            "threshold": self.threshold,
            "sample_evidence_hash": self.sample_evidence_hash,
        }

    def to_db_params(self, run_id: str, batch_id: str, origin: str, label: str) -> tuple:
        return (
            run_id,
            batch_id,
            self.rule_id,
            self.dimension,
            self.severity,
            bool(self.passed),
            json.dumps(self.observed_value, ensure_ascii=False, default=str),
            self.threshold,
            self.sample_evidence_hash,
            origin,
            label,
        )


def canonical_hash(payload: Any) -> str:
    blob = json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str).encode("utf-8")
    return hashlib.sha256(blob).hexdigest()


def make_result(rule_id: str, dimension: str, severity: str, passed: bool, observed: Any,
                threshold: str) -> RuleResult:
    return RuleResult(
        rule_id=rule_id,
        dimension=dimension,
        severity=severity,
        passed=bool(passed),
        observed_value=observed,
        threshold=threshold,
        sample_evidence_hash=canonical_hash({"rule_id": rule_id, "observed": observed,
                                              "threshold": threshold, "passed": bool(passed)}),
    )


def decide_exit(p0_failed: list[str], p1_failed: list[str]) -> tuple[int, str, str]:
    """Return (exit_code, quality_status, ledger_status) per governance doc section 1.2."""
    if p0_failed:
        return 2, "BLOCKED", "QUALITY_BLOCKED"
    if p1_failed:
        return 0, "WARN", "DEGRADED"
    return 0, "PASS", "SUCCEEDED"


def freshness_metadata(as_of_ts: dt.datetime, now_ts: dt.datetime | None = None) -> dict:
    """Truthful freshness contract used by GOV-TIM-004 and later by the API."""
    if as_of_ts is None:
        return {"as_of_ts": None, "age_hours": None, "stale": True, "future_drift_minutes": None,
                "metadata_violations": 1}
    now_ts = now_ts or dt.datetime.now(dt.timezone.utc)
    if as_of_ts.tzinfo is None:
        as_of_ts = as_of_ts.replace(tzinfo=dt.timezone.utc)
    if now_ts.tzinfo is None:
        now_ts = now_ts.replace(tzinfo=dt.timezone.utc)
    age_hours = (now_ts - as_of_ts).total_seconds() / 3600.0
    future_minutes = max(0.0, (as_of_ts - now_ts).total_seconds() / 60.0)
    stale = age_hours > 24.0
    violations = 1 if future_minutes > 5.0 else 0
    return {
        "as_of_ts": as_of_ts.isoformat(),
        "age_hours": round(age_hours, 6),
        "stale": stale,
        "future_drift_minutes": round(future_minutes, 4),
        "metadata_violations": violations,
    }


def validate_isolation(*, drill: bool, staging_schema: str, warehouse_root: str,
                       ledger_batch_id: str) -> dict:
    """Reject any drill/normal path or schema mixing. Raises ValueError on violation."""
    if not SCHEMA_RE.fullmatch(staging_schema or ""):
        raise ValueError(f"invalid staging schema name: {staging_schema!r}")
    if not BATCH_RE.fullmatch(ledger_batch_id or ""):
        raise ValueError(f"invalid ledger batch id: {ledger_batch_id!r}")
    root = Path(warehouse_root).resolve()
    if drill:
        if not staging_schema.startswith(DRILL_STAGING_PREFIX):
            raise ValueError(f"drill requires staging schema starting with {DRILL_STAGING_PREFIX}")
        if not ledger_batch_id.startswith(DRILL_BATCH_PREFIX):
            raise ValueError(f"drill requires ledger batch id starting with {DRILL_BATCH_PREFIX}")
        drill_root = DRILL_ROOT.resolve()
        try:
            rel = root.relative_to(drill_root)
        except ValueError as exc:
            raise ValueError(f"drill warehouse root must stay under {drill_root}: {root}") from exc
        if str(rel) in ("", "."):
            raise ValueError(f"drill warehouse root must be a per-drill subdirectory of {drill_root}")
    else:
        if staging_schema != NORMAL_STAGING_SCHEMA:
            raise ValueError(f"normal mode requires staging schema {NORMAL_STAGING_SCHEMA}")
        if root != NORMAL_WAREHOUSE_ROOT.resolve():
            raise ValueError(f"normal mode requires warehouse root {NORMAL_WAREHOUSE_ROOT.resolve()}")
        if ledger_batch_id.startswith(DRILL_BATCH_PREFIX):
            raise ValueError("normal mode cannot use a DRILL- ledger batch id")
    return {"drill": bool(drill), "staging_schema": staging_schema,
            "warehouse_root": str(root), "ledger_batch_id": ledger_batch_id}


def guard_publish_allowed(*, drill: bool, staging_schema: str, target_schema: str = "risk_mart") -> None:
    if drill:
        raise ValueError("drill mode must never publish to production")
    if staging_schema != NORMAL_STAGING_SCHEMA:
        raise ValueError("only normal risk_staging schema can be published")
    if target_schema != "risk_mart":
        raise ValueError("publish target must be risk_mart")


def split_sql_statements(sql: str) -> list[str]:
    """Split a SQL script on top-level semicolons, respecting dollar-quotes, single quotes and comments."""
    stmts: list[str] = []
    buf: list[str] = []
    i, n = 0, len(sql)
    in_single = False
    dollar_tag: str | None = None
    while i < n:
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ""
        if dollar_tag is not None:
            if sql.startswith(dollar_tag, i):
                buf.append(dollar_tag)
                i += len(dollar_tag)
                dollar_tag = None
                continue
            buf.append(ch)
            i += 1
            continue
        if in_single:
            buf.append(ch)
            if ch == "'" and nxt == "'":
                buf.append(nxt)
                i += 2
                continue
            if ch == "'":
                in_single = False
            i += 1
            continue
        if ch == "-" and nxt == "-":
            j = sql.find("\n", i)
            if j == -1:
                break
            buf.append("\n")
            i = j + 1
            continue
        if ch == "'":
            in_single = True
            buf.append(ch)
            i += 1
            continue
        if ch == "$":
            m = re.match(r"\$[A-Za-z0-9_]*\$", sql[i:])
            if m:
                dollar_tag = m.group(0)
                buf.append(dollar_tag)
                i += len(dollar_tag)
                continue
        if ch == ";":
            stmt = "".join(buf).strip()
            if stmt:
                stmts.append(stmt)
            buf = []
            i += 1
            continue
        buf.append(ch)
        i += 1
    tail = "".join(buf).strip()
    if tail:
        stmts.append(tail)
    return stmts


class GateContext:
    """Data access + isolation context passed to every rule check."""

    def __init__(self, conn, *, batch_id: str, ledger_batch_id: str, stat_date: str,
                 run_id: str, staging_schema: str, warehouse_root: str, drill: bool,
                 sla_minutes: float = DEFAULT_SLA_MINUTES, tim_mode: str = "historical",
                 expected_cutoff_ts: str | None = None, orchestrator_run_id: str | None = None,
                 gap_started_at: dt.datetime | None = None,
                 data_origin: str = ORIGIN, evidence_label: str = LABEL, core_only: bool = False):
        self.conn = conn
        self.data_origin = data_origin
        self.evidence_label = evidence_label
        self.core_only = bool(core_only)
        self.batch_id = batch_id
        self.ledger_batch_id = ledger_batch_id
        self.stat_date = stat_date
        self.run_id = run_id
        self.staging_schema = staging_schema
        self.warehouse_root = Path(warehouse_root)
        self.drill = bool(drill)
        self.sla_minutes = float(sla_minutes)
        self.tim_mode = tim_mode
        self.expected_cutoff_ts = expected_cutoff_ts
        self.orchestrator_run_id = orchestrator_run_id
        self.gate_started_at = gap_started_at or dt.datetime.now(dt.timezone.utc)
        self._statement_timeout_ms = 30000

    # ---------- PG helpers ----------
    def pg_rows(self, sql: str, params: tuple | list = ()) -> list[dict]:
        with self.conn.cursor() as cur:
            cur.execute(sql, tuple(params))
            if cur.description is None:
                return []
            cols = [d.name for d in cur.description]
            return [dict(zip(cols, row)) for row in cur.fetchall()]

    def pg_one(self, sql: str, params: tuple | list = ()) -> dict:
        rows = self.pg_rows(sql, params)
        if not rows:
            raise RuntimeError(f"query returned no rows: {sql[:120]}")
        return rows[0]

    def pg_scalar(self, sql: str, params: tuple | list = ()) -> Any:
        with self.conn.cursor() as cur:
            cur.execute(sql, tuple(params))
            row = cur.fetchone()
            return row[0] if row else None

    def stg(self, logical_table: str) -> str:
        if logical_table not in STAGING_TABLES:
            raise ValueError(f"unknown staging table: {logical_table}")
        if not SCHEMA_RE.fullmatch(self.staging_schema):
            raise ValueError(f"invalid staging schema: {self.staging_schema}")
        return f"{self.staging_schema}.{STAGING_TABLES[logical_table]}"

    # ---------- Warehouse paths ----------
    def ods_dir(self, table: str) -> Path:
        return self.warehouse_root / "ods" / table / f"batch_id={self.batch_id}"

    def dwd_dir(self, table: str) -> Path:
        return self.warehouse_root / "dwd" / table / f"batch_id={self.batch_id}"

    def dws_dir(self) -> Path:
        return (self.warehouse_root / "dws" / "dws_risk_segment_d" /
                f"stat_date={self.stat_date}" / f"batch_id={self.batch_id}")

    def ads_dir(self, table: str) -> Path:
        return (self.warehouse_root / "ads" / table /
                f"stat_date={self.stat_date}" / f"batch_id={self.batch_id}")

    def audit_dir(self) -> Path:
        return (self.warehouse_root / "dws" / "_audit" / "dws_segment_suppression_audit" /
                f"stat_date={self.stat_date}" / f"batch_id={self.batch_id}")

    def landing_dir(self) -> Path:
        return self.warehouse_root / "landing" / "home_credit" / self.batch_id

    # ---------- File helpers ----------
    def read_manifest(self, directory: Path, required: bool = True) -> dict:
        p = Path(directory) / "manifest.json"
        if not p.is_file():
            if required:
                raise FileNotFoundError(f"manifest.json not found: {p}")
            return {}
        return json.loads(p.read_text(encoding="utf-8"))

    def has_success(self, directory: Path) -> bool:
        return (Path(directory) / "_SUCCESS").is_file()

    def read_parquet_dir(self, directory: Path, columns: list[str] | None = None):
        import pyarrow as pa
        import pyarrow.parquet as pq
        files = sorted(Path(directory).glob("*.parquet"))
        if not files:
            raise FileNotFoundError(f"no parquet files under {directory}")
        tables = [pq.ParquetFile(f).read(columns=columns) for f in files]
        if len(tables) == 1:
            return tables[0]
        return pa.concat_tables(tables, promote_options="none")

    def read_ods(self, table: str, columns: list[str] | None = None):
        return self.read_parquet_dir(self.ods_dir(table), columns=columns)

    def read_dwd(self, table: str, columns: list[str] | None = None):
        return self.read_parquet_dir(self.dwd_dir(table), columns=columns)

    def row_count_dir(self, directory: Path) -> int:
        import pyarrow.parquet as pq
        files = sorted(Path(directory).glob("*.parquet"))
        if not files:
            raise FileNotFoundError(f"no parquet files under {directory}")
        return sum(pq.ParquetFile(f).metadata.num_rows for f in files)

    def _layer_dir(self, layer: str, table: str) -> Path:
        if layer == "dwd":
            return self.dwd_dir(table)
        if layer == "ods":
            return self.ods_dir(table)
        raise ValueError(f"unsupported layer: {layer}")