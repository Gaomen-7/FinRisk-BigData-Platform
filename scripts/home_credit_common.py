#!/usr/bin/env python3
"""FinRisk-BigData-Platform | T2 shared Home Credit schema / formatting helpers.

Pure standard library so the generator and detector can run on the host Python
(no third-party packages) and inside fin-etl alike.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any, Iterable

ROOT = Path(__file__).resolve().parents[1]
SCHEMA_PATH = ROOT / "governance" / "schemas" / "home_credit_schema.json"

TABLE_ORDER = ["application", "bureau", "previous_application", "installments_payments"]
MASK64 = (1 << 64) - 1


def load_schema(path: Path | str | None = None) -> dict[str, Any]:
    p = Path(path) if path else SCHEMA_PATH
    return json.loads(p.read_text(encoding="utf-8"))


def canonical_json(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def schema_hash(schema: dict[str, Any]) -> str:
    """Deterministic SHA-256 over the column contract of the four tables."""
    core = {
        name: [
            {k: c[k] for k in ("name", "kaggle_dtype", "sql_type", "nullable")}
            | ({"enum": c["enum"]} if "enum" in c else {})
            for c in schema["tables"][name]["columns"]
        ]
        for name in TABLE_ORDER
    }
    return hashlib.sha256(canonical_json(core).encode("utf-8")).hexdigest()


def table_columns(schema: dict[str, Any], table: str) -> list[dict[str, Any]]:
    return schema["tables"][table]["columns"]


def column_names(schema: dict[str, Any], table: str) -> list[str]:
    return [c["name"] for c in table_columns(schema, table)]


def sha256_file(path: Path | str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def sha256_lines(lines: Iterable[str]) -> str:
    """Order-independent row-level content hash (sorted canonical lines)."""
    ordered = sorted(lines)
    h = hashlib.sha256()
    for ln in ordered:
        h.update(ln.rstrip("\n").encode("utf-8"))
        h.update(b"\n")
    return h.hexdigest()


def cents_str(cents: int) -> str:
    sign = "-" if cents < 0 else ""
    cents = abs(cents)
    return f"{sign}{cents // 100}.{cents % 100:02d}"


class SplitMix64:
    """Tiny deterministic PRNG independent of Python's random module version."""

    __slots__ = ("state",)

    def __init__(self, seed: int):
        self.state = (seed + 0x9E3779B97F4A7C15) & MASK64
        self._next()  # warm-up

    def _next(self) -> int:
        self.state = (self.state + 0x9E3779B97F4A7C15) & MASK64
        z = self.state
        z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & MASK64
        z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & MASK64
        return z ^ (z >> 31)

    def random(self) -> float:
        return (self._next() >> 11) / float(1 << 53)

    def randint(self, a: int, b: int) -> int:
        if b < a:
            raise ValueError(f"randint: b < a ({b} < {a})")
        return a + self._next() % (b - a + 1)

    def choice(self, seq):
        return seq[self._next() % len(seq)]

    def weighted(self, items, weights):
        total = sum(weights)
        r = self._next() % total
        acc = 0
        for item, w in zip(items, weights):
            acc += w
            if r < acc:
                return item
        return items[-1]

    def chance(self, p: float) -> bool:
        return self.random() < p

    def derive(self, label: str, seed: int = 42) -> "SplitMix64":
        digest = hashlib.sha256(f"{seed}:{label}".encode("utf-8")).digest()
        return SplitMix64(int.from_bytes(digest[:8], "big"))