"""HBase REST client for the customer risk profile point-query endpoint.

RowKey = salt:int(sha256(sk_id_curr utf8).hexdigest()[:8],16)%16 + ":" + sk_id_curr
Table  = risk:client_profile_snapshot (100,000 rows, 16 salting buckets, CF=cf)

HBase is a bypass/side store: when unavailable the endpoint returns a
controlled 503 degraded response (or a cached snapshot clearly labelled with
its capture time) and never blocks or crashes the main PG-backed service.
"""
from __future__ import annotations

import base64
import copy
import hashlib
import json
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import OrderedDict
from typing import Any

from . import config

PROFILE_FIELDS: tuple[str, ...] = (
    "batch_id", "data_origin", "evidence_label", "stat_date", "target",
    "age_band", "income_band", "education_segment", "region_rating_segment",
    "amt_credit", "employment_sentinel_flag", "clean_days_employed",
    "active_account_cnt", "bureau_covered_flag", "bureau_has_overdue",
    "prev_app_cnt", "prev_refused_cnt", "due_instalment_cnt",
    "due_dpd_pos_cnt", "due_dpd30_cnt", "channel_event_cnt",
)

_cache_lock = threading.Lock()
_profile_cache: "OrderedDict[str, dict[str, Any]]" = OrderedDict()


class HBaseUnavailable(RuntimeError):
    """Connection refused / timeout / 5xx from HBase REST."""


class HBaseProfileNotFound(LookupError):
    """Valid customer key but no row in HBase."""


def salt_bucket(sk_id_curr: str) -> int:
    return int(hashlib.sha256(sk_id_curr.encode("utf-8")).hexdigest()[:8], 16) % 16


def build_rowkey(sk_id_curr: str) -> tuple[int, str]:
    salt = salt_bucket(sk_id_curr)
    return salt, f"{salt}:{sk_id_curr}"


def _cache_put(sk_id: str, payload: dict[str, Any]) -> None:
    with _cache_lock:
        _profile_cache[sk_id] = copy.deepcopy(payload)
        _profile_cache.move_to_end(sk_id)
        while len(_profile_cache) > config.HBASE_PROFILE_CACHE_SIZE:
            _profile_cache.popitem(last=False)


def _cache_get(sk_id: str) -> dict[str, Any] | None:
    with _cache_lock:
        if sk_id in _profile_cache:
            _profile_cache.move_to_end(sk_id)
            return copy.deepcopy(_profile_cache[sk_id])
    return None


def clear_cache() -> None:
    with _cache_lock:
        _profile_cache.clear()


def _fetch_row(rowkey: str) -> dict[str, Any]:
    url = f"{config.HBASE_REST_URL}/{config.HBASE_TABLE}/{urllib.parse.quote(rowkey, safe=':')}"
    req = urllib.request.Request(url, headers={"Accept": "application/json"}, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=config.HBASE_TIMEOUT_SECONDS) as resp:
            status = resp.status
            body = resp.read(1024 * 1024).decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            raise HBaseProfileNotFound(rowkey) from exc
        raise HBaseUnavailable(f"HBase HTTP {exc.code}") from exc
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        reason = getattr(exc, "reason", exc)
        raise HBaseUnavailable(f"HBase unavailable: {type(reason).__name__}") from exc
    if status != 200:
        if status == 404:
            raise HBaseProfileNotFound(rowkey)
        raise HBaseUnavailable(f"HBase HTTP {status}")
    try:
        payload = json.loads(body)
        cells = payload["Row"][0]["Cell"]
    except Exception as exc:  # noqa: BLE001
        raise HBaseUnavailable("HBase response parse error") from exc
    fields: dict[str, str] = {}
    for cell in cells:
        try:
            col = base64.b64decode(cell["column"]).decode("utf-8")
            val = base64.b64decode(cell["$"]).decode("utf-8")
        except Exception:  # noqa: BLE001
            continue
        if ":" not in col:
            continue
        fam, qual = col.split(":", 1)
        if fam == config.HBASE_COLUMN_FAMILY:
            fields[qual] = val
    return fields


def ping() -> tuple[bool, str]:
    for path in ("/version", f"/{config.HBASE_TABLE}/__probe_missing__"):
        url = config.HBASE_REST_URL + path
        req = urllib.request.Request(url, headers={"Accept": "application/json"}, method="GET")
        try:
            with urllib.request.urlopen(req, timeout=min(config.HBASE_TIMEOUT_SECONDS, 1.0)) as resp:
                if resp.status == 200:
                    return True, "ok"
        except urllib.error.HTTPError as exc:
            # A 404 on the table row probe still proves the REST server is up.
            if path != "/version" and exc.code == 404:
                return True, "ok"
            if path == "/version" and exc.code in (404, 405):
                continue
            return False, f"HTTP_{exc.code}"
        except Exception as exc:  # noqa: BLE001
            return False, type(getattr(exc, "reason", exc)).__name__
    return False, "probe_failed"


def get_profile(sk_id_curr: str, *, use_cache: bool = True) -> dict[str, Any]:
    """Point query one customer. Raises HBaseUnavailable / HBaseProfileNotFound."""
    start = time.perf_counter()
    salt, rowkey = build_rowkey(sk_id_curr)
    try:
        fields = _fetch_row(rowkey)
    except HBaseUnavailable as exc:
        if use_cache:
            cached = _cache_get(sk_id_curr)
            if cached is not None:
                cached["degraded"] = True
                cached["fallback_reason"] = "HBASE_UNAVAILABLE_CACHE"
                cached["source"] = "cache"
                cached["cached_at"] = cached.get("fetched_at")
                cached["served_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
                cached["latency_ms"] = round((time.perf_counter() - start) * 1000.0, 3)
                return cached
        raise exc
    latency_ms = round((time.perf_counter() - start) * 1000.0, 3)
    profile = {f: fields.get(f) for f in PROFILE_FIELDS}
    for k, v in fields.items():
        if k not in profile:
            profile[k] = v
    batch_id = profile.get("batch_id") or "T2-20261228-SEED42"
    origin = profile.get("data_origin") or config.AMBIENT_ORIGIN
    label = profile.get("evidence_label") or config.AMBIENT_LABEL
    stat_date = profile.get("stat_date")
    payload: dict[str, Any] = {
        "status": "ok",
        "service": "fin-api",
        "sk_id_curr": sk_id_curr,
        "salt_bucket": salt,
        "rowkey": rowkey,
        "table": config.HBASE_TABLE,
        "source": "hbase",
        "degraded": False,
        "fallback_reason": None,
        "cached_at": None,
        "fetched_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "latency_ms": latency_ms,
        "batch_id": batch_id,
        "data_origin": origin,
        "evidence_label": label,
        "stat_date": stat_date,
        "as_of_ts": stat_date,
        "fields_present": len([v for v in profile.values() if v is not None]),
        "fields_expected": len(PROFILE_FIELDS),
        "profile": profile,
    }
    _cache_put(sk_id_curr, payload)
    return payload


def degraded_payload(sk_id_curr: str, reason: str = "HBASE_UNAVAILABLE") -> dict[str, Any]:
    salt = salt_bucket(sk_id_curr) if isinstance(sk_id_curr, str) and sk_id_curr else None
    return {
        "status": "DEGRADED",
        "service": "fin-api",
        "sk_id_curr": sk_id_curr,
        "salt_bucket": salt,
        "table": config.HBASE_TABLE,
        "source": "hbase",
        "degraded": True,
        "fallback_reason": reason,
        "message": "HBase 客户画像旁路暂不可用；主指标查询与白名单 Text2SQL 不受影响，请稍后重试或查看指标 API。",
        "data_origin": config.AMBIENT_ORIGIN,
        "evidence_label": config.AMBIENT_LABEL,
        "as_of_ts": None,
        "profile": None,
    }