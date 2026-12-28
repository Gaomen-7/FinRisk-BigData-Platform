"""Small helpers shared by governance check modules (lazy arrow/numpy imports)."""
from __future__ import annotations

import datetime as dt
from decimal import Decimal
from pathlib import Path

CORE_TABLES = ("application", "bureau", "previous_application", "installments_payments")


def decode_column(table, name: str):
    import pyarrow as pa
    col = table[name]
    if isinstance(col, pa.ChunkedArray):
        col = col.combine_chunks()
    if pa.types.is_dictionary(col.type):
        col = col.dictionary_decode()
    return col


def py_list(table, name: str) -> list:
    return decode_column(table, name).to_pylist()


def null_count(table, name: str) -> int:
    return int(table[name].null_count)


def float_numpy(table, name: str):
    """Return float64 numpy array with nulls as NaN."""
    import pyarrow as pa
    import pyarrow.compute as pc
    col = decode_column(table, name)
    if not pa.types.is_floating(col.type):
        col = pc.cast(col, pa.float64())
    return col.to_numpy(zero_copy_only=False)


def int_numpy(table, name: str):
    import pyarrow as pa
    import pyarrow.compute as pc
    col = decode_column(table, name)
    if not (pa.types.is_integer(col.type)):
        col = pc.cast(col, pa.int64())
    return col.to_numpy(zero_copy_only=False)


def decimal_sum(table, name: str) -> Decimal:
    vals = py_list(table, name)
    total = Decimal("0")
    for v in vals:
        if v is not None:
            total += v if isinstance(v, Decimal) else Decimal(str(v))
    return total


def parse_iso(ts: str | dt.datetime | None):
    if ts is None:
        return None
    if isinstance(ts, dt.datetime):
        return ts if ts.tzinfo else ts.replace(tzinfo=dt.timezone.utc)
    s = str(ts).strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    # Python 3.10 fromisoformat does not handle +00:00 with nanoseconds beyond 6 digits reliably; trim.
    if "." in s:
        head, _, tail = s.partition(".")
        frac = ""
        i = 0
        while i < len(tail) and tail[i].isdigit():
            frac += tail[i]
            i += 1
        s = f"{head}.{frac[:6]}{tail[i:]}"
    parsed = dt.datetime.fromisoformat(s)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.timezone.utc)
    return parsed


def schema_contract_columns() -> dict[str, list[str]]:
    import json
    path = Path(__file__).resolve().parents[1] / "schemas" / "home_credit_schema.json"
    doc = json.loads(path.read_text(encoding="utf-8"))
    return {t: [c["name"].lower() for c in meta["columns"]]
            for t, meta in doc["tables"].items() if isinstance(meta, dict) and "columns" in meta}