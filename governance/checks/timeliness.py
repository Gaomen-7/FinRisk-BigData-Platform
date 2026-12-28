"""Dimension 5: TIMELINESS (GOV-TIM-001..004; GOV-TIM-001 is the only P1 rule)."""
from __future__ import annotations

import datetime as dt

from governance.checks._util import parse_iso
from governance.model import RuleResult, freshness_metadata, make_result

DIM = "TIMELINESS"

_STAGE_JOBS = ("run_pipeline", "run_pipeline_drill", "quality_gate", "quality_gate_drill",
               "publish_pg", "seatunnel_ingest", "spark_dwd", "spark_ads", "spark_hbase_profile")


def check_tim_001(ctx) -> RuleResult:
    """GOV-TIM-001 (P1): end-to-end batch duration within BATCH_SLA_MINUTES."""
    now = dt.datetime.now(dt.timezone.utc)
    window_start = ctx.gate_started_at
    if ctx.orchestrator_run_id:
        started = ctx.pg_scalar("SELECT started_at FROM public.gov_etl_runs WHERE run_id=%s",
                                (ctx.orchestrator_run_id,))
        if started is not None:
            window_start = started if isinstance(started, dt.datetime) else parse_iso(started)
    if window_start.tzinfo is None:
        window_start = window_start.replace(tzinfo=dt.timezone.utc)
    duration_min = (now - window_start).total_seconds() / 60.0
    stage_cnt = int(ctx.pg_scalar(
        "SELECT count(*) FROM public.gov_etl_runs WHERE batch_id=%s AND started_at >= %s "
        "AND job_name = ANY(%s)", (ctx.ledger_batch_id, window_start, list(_STAGE_JOBS))) or 0)
    passed = duration_min <= ctx.sla_minutes
    observed = {"window_start": window_start.isoformat(), "checked_at": now.isoformat(),
                "duration_minutes": round(duration_min, 6), "sla_minutes": ctx.sla_minutes,
                "stage_ledger_rows_in_window": stage_cnt,
                "scope": "current orchestration run of this batch (orchestrator row when provided)"}
    return make_result("GOV-TIM-001", DIM, "P1", passed, observed,
                       f"duration_minutes<={ctx.sla_minutes}")


def check_tim_002(ctx) -> RuleResult:
    """GOV-TIM-002: source watermark boundary matches immutable manifest / declared window."""
    landing = ctx.read_manifest(ctx.landing_dir())
    manifest_hash = landing.get("input_manifest_hash", "")
    wm_rows = ctx.pg_rows(
        "SELECT source_watermark, finished_at FROM public.gov_etl_runs WHERE job_name='seatunnel_ingest' "
        "AND status='SUCCEEDED' AND batch_id=%s ORDER BY finished_at DESC NULLS LAST LIMIT 1", (ctx.batch_id,))
    source_watermark = wm_rows[0]["source_watermark"] if wm_rows else None
    expected_token = f"batch:{ctx.batch_id}:manifest:{manifest_hash[:16]}"
    token_match = bool(source_watermark and expected_token in str(source_watermark))

    manifests = [ctx.read_manifest(ctx.ods_dir(t)) for t in
                 ("application", "bureau", "previous_application", "installments_payments")]
    hash_chain_ok = all(m.get("input_manifest_hash") == manifest_hash for m in manifests)
    published = [parse_iso(m.get("published_at")) for m in manifests]
    snapshot_time = max(t for t in published if t is not None) if all(published) else None
    stat_date_obj = dt.date.fromisoformat(ctx.stat_date)
    now = dt.datetime.now(dt.timezone.utc)
    expected_cutoff = parse_iso(ctx.expected_cutoff_ts) if ctx.expected_cutoff_ts else None

    if snapshot_time is None:
        observed = {"error": "missing published_at in ODS manifests"}
        return make_result("GOV-TIM-002", DIM, "P0", False, observed,
                           "manifest snapshot boundary present and matched")
    if ctx.tim_mode == "daily":
        cutoff = expected_cutoff or now
        lag_hours = (cutoff - snapshot_time).total_seconds() / 3600.0
        passed = token_match and hash_chain_ok and (-5.0 / 60.0 <= lag_hours <= 24.0)
        observed = {"mode": "daily", "source_watermark": source_watermark,
                    "expected_token": expected_token, "token_match": token_match,
                    "hash_chain_ok": hash_chain_ok, "snapshot_published_at": snapshot_time.isoformat(),
                    "expected_cutoff_ts": cutoff.isoformat(), "lag_hours": round(lag_hours, 4),
                    "threshold": "lag_hours in [0-5min drift, 24]"}
    else:
        date_match = snapshot_time.date() == stat_date_obj
        if expected_cutoff is not None:
            window_error_min = abs((snapshot_time - expected_cutoff).total_seconds()) / 60.0
            passed = token_match and hash_chain_ok and window_error_min <= 5.0
            basis = "explicit_expected_cutoff_ts"
        else:
            # Historical snapshot mode: immutable manifest boundary defines the snapshot watermark;
            # the declared stat_date must match the manifest publication date window.
            window_error_min = 0.0 if date_match else abs(
                (snapshot_time - dt.datetime.combine(stat_date_obj, dt.time(0, 0), tzinfo=dt.timezone.utc)
                 ).total_seconds()) / 60.0
            passed = token_match and hash_chain_ok and date_match
            basis = "manifest_published_at_date_vs_stat_date"
        observed = {"mode": "historical", "source_watermark": source_watermark,
                    "expected_token": expected_token, "token_match": token_match,
                    "hash_chain_ok": hash_chain_ok, "snapshot_published_at": snapshot_time.isoformat(),
                    "expected_cutoff_ts": expected_cutoff.isoformat() if expected_cutoff else None,
                    "stat_date": ctx.stat_date, "date_match": date_match,
                    "window_error_minutes": round(window_error_min, 4), "basis": basis}
    return make_result("GOV-TIM-002", DIM, "P0", passed, observed,
                       "watermark token matched manifest boundary; window_error<=5min / daily lag<=24h")


def check_tim_003(ctx) -> RuleResult:
    """GOV-TIM-003: zombie RUNNING rows timed out; zero active concurrent writers."""
    marked = ctx.pg_rows(
        "UPDATE public.gov_etl_runs SET status='TIMEOUT', exit_code=1, finished_at=now(), "
        "error_summary = COALESCE(error_summary,'') || '[zombie heartbeat timeout >60m; marked TIMEOUT by GOV-TIM-003]' "
        "WHERE status='RUNNING' AND COALESCE(last_heartbeat_at, started_at) < now() - interval '60 minutes' "
        "AND run_id::text <> %s AND run_id::text <> COALESCE(%s,'') RETURNING run_id",
        (ctx.run_id, ctx.orchestrator_run_id))
    zombies_marked = len(marked)
    conflict_journal = int(ctx.pg_scalar(
        "SELECT count(*) FROM public.gov_publish_journal WHERE stat_date=%s AND status='RUNNING' "
        "AND run_id::text <> %s AND run_id::text <> COALESCE(%s,'')",
        (ctx.stat_date, ctx.run_id, ctx.orchestrator_run_id)))
    conflict_ledger = int(ctx.pg_scalar(
        "SELECT count(*) FROM public.gov_etl_runs WHERE job_name='publish_pg' AND status='RUNNING' "
        "AND batch_id=%s AND run_id::text <> %s AND run_id::text <> COALESCE(%s,'')",
        (ctx.ledger_batch_id, ctx.run_id, ctx.orchestrator_run_id)))
    conflict = conflict_journal + conflict_ledger
    remaining_zombies = int(ctx.pg_scalar(
        "SELECT count(*) FROM public.gov_etl_runs WHERE status='RUNNING' "
        "AND COALESCE(last_heartbeat_at, started_at) < now() - interval '60 minutes' "
        "AND run_id::text <> %s AND run_id::text <> COALESCE(%s,'')", (ctx.run_id, ctx.orchestrator_run_id)))
    violations = conflict + remaining_zombies
    observed = {"zombies_marked_timeout": zombies_marked, "remaining_zombies": remaining_zombies,
                "conflict_journal_writers": conflict_journal, "conflict_ledger_writers": conflict_ledger,
                "conflict_writers": conflict, "violations": violations}
    return make_result("GOV-TIM-003", DIM, "P0", violations == 0, observed,
                       "remaining_zombies=0; active_concurrent_writers=0")


def check_tim_004(ctx) -> RuleResult:
    """GOV-TIM-004: as_of_ts metadata is present, not future, and stale flag is truthful."""
    now = dt.datetime.now(dt.timezone.utc)
    p = ctx.stg("ads_portfolio_risk_d")
    stg_rows = ctx.pg_rows(f"SELECT stat_date, as_of_ts FROM {p} WHERE batch_id=%s AND stat_date=%s",
                           (ctx.batch_id, ctx.stat_date))
    mart_rows = ctx.pg_rows(
        "SELECT stat_date, as_of_ts FROM risk_mart.ads_portfolio_risk_d WHERE stat_date=%s",
        (ctx.stat_date,))
    violations = 0
    details = {}
    for name, rows in (("staging", stg_rows), ("risk_mart", mart_rows)):
        ages = []
        future_v = null_v = stale_truth_bad = 0
        for r in rows:
            meta = freshness_metadata(r["as_of_ts"], now)
            if r["as_of_ts"] is None:
                null_v += 1
            if meta["metadata_violations"]:
                future_v += meta["metadata_violations"]
            if meta["age_hours"] is not None:
                ages.append(meta["age_hours"])
            if meta["stale"] != ((meta["age_hours"] or 0) > 24.0):
                stale_truth_bad += 1
        violations += null_v + future_v + stale_truth_bad
        details[name] = {"rows": len(rows), "null_as_of_ts": null_v,
                         "future_drift_violations": future_v, "stale_truth_violations": stale_truth_bad,
                         "max_age_hours": round(max(ages), 4) if ages else None,
                         "min_age_hours": round(min(ages), 4) if ages else None}
    observed = {"checked_at": now.isoformat(), "details": details,
                "freshness_contract": "stale = age_hours > 24; future drift tolerance 5 minutes",
                "violations": violations}
    return make_result("GOV-TIM-004", DIM, "P0", violations == 0, observed,
                       "missing_or_future_as_of_ts=0; stale flag equals age_hours>24")


CHECKS = [check_tim_001, check_tim_002, check_tim_003, check_tim_004]