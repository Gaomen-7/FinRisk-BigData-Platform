-- FinRisk-BigData-Platform T5 governance DDL (idempotent; applied by run_pipeline.sh).
-- Adds publish journal, atomic staging->mart publish function and recon report function.
-- Does NOT grant anything new to risk_ro: whitelist stays 3 tables SELECT only.

CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE IF NOT EXISTS public.gov_publish_journal (
    publish_id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id               UUID NOT NULL,
    batch_id             VARCHAR(64) NOT NULL,
    stat_date            DATE NOT NULL,
    mode                 VARCHAR(16) NOT NULL DEFAULT 'PUBLISH' CHECK (mode IN ('PUBLISH', 'DRILL')),
    status               VARCHAR(24) NOT NULL
                         CHECK (status IN ('RUNNING', 'SUCCEEDED', 'SKIPPED_IDEMPOTENT', 'FAILED', 'BLOCKED')),
    rows_portfolio       BIGINT,
    rows_segment         BIGINT,
    rows_recon           BIGINT,
    content_sha256_before VARCHAR(64),
    content_sha256_after  VARCHAR(64),
    as_of_ts             TIMESTAMPTZ,
    data_origin          VARCHAR(64) CHECK (data_origin IS NULL OR data_origin IN ('KAGGLE_HOME_CREDIT', 'SYNTHETIC_HOME_CREDIT_SEED42')),
    evidence_label       VARCHAR(16) CHECK (evidence_label IS NULL OR evidence_label IN ('实测', '模拟')),
    started_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at          TIMESTAMPTZ,
    message              TEXT
);

CREATE INDEX IF NOT EXISTS idx_gov_publish_journal_target
    ON public.gov_publish_journal (stat_date, status, started_at DESC);
CREATE INDEX IF NOT EXISTS idx_gov_publish_journal_run
    ON public.gov_publish_journal (run_id);

REVOKE ALL ON TABLE public.gov_publish_journal FROM PUBLIC;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'risk_ro') THEN
        REVOKE ALL ON TABLE public.gov_publish_journal FROM risk_ro;
    END IF;
END $$;

-- Deterministic hash of all business columns (excludes run_id/batch_id/staged_at/as_of_ts)
CREATE OR REPLACE FUNCTION public.gov_staging_content_hash(p_batch_id text, p_stat_date date)
RETURNS text
LANGUAGE plpgsql STABLE AS $fn$
DECLARE
    h1 text;
    h2 text;
    h3 text;
BEGIN
    SELECT md5(COALESCE(string_agg(x, E'\n' ORDER BY x), '')) INTO h1 FROM (
        SELECT concat_ws('|', stat_date::text, data_origin, evidence_label,
            apply_cnt::text, default_cnt::text, default_rate::text, avg_credit_amt::text, cash_loan_rate::text,
            COALESCE(annuity_income_ratio::text, '~'), bureau_active_per_client::text,
            COALESCE(bureau_overdue_client_rate::text, '~'), instalment_dpd_pos_rate::text,
            instalment_dpd30_rate::text, prev_refuse_rate::text, recon_diff_rate::text,
            bureau_covered_cnt::text, due_instalment_cnt::text, prev_app_cnt::text) AS x
        FROM risk_staging.ads_portfolio_risk_d_stg
        WHERE batch_id = p_batch_id AND stat_date = p_stat_date
    ) s;
    SELECT md5(COALESCE(string_agg(x, E'\n' ORDER BY x), '')) INTO h2 FROM (
        SELECT concat_ws('|', stat_date::text, segment_type, segment_value, data_origin, evidence_label,
            apply_cnt::text, default_cnt::text, default_rate::text, avg_credit_amt::text, cash_loan_rate::text,
            COALESCE(annuity_income_ratio::text, '~'), bureau_active_per_client::text,
            COALESCE(bureau_overdue_client_rate::text, '~'), instalment_dpd_pos_rate::text,
            instalment_dpd30_rate::text, prev_refuse_rate::text, bureau_covered_cnt::text,
            due_instalment_cnt::text, prev_app_cnt::text) AS x
        FROM risk_staging.dws_risk_segment_d_stg
        WHERE batch_id = p_batch_id AND stat_date = p_stat_date
    ) s;
    SELECT md5(COALESCE(string_agg(x, E'\n' ORDER BY x), '')) INTO h3 FROM (
        SELECT concat_ws('|', stat_date::text, source_system, recon_rule_code,
            source_cnt::text, target_cnt::text, cnt_diff::text,
            source_amt::text, target_amt::text, amt_diff::text, recon_status::text,
            data_origin, evidence_label) AS x
        FROM risk_staging.ads_recon_check_d_stg
        WHERE batch_id = p_batch_id AND stat_date = p_stat_date
    ) s;
    RETURN md5(COALESCE(h1, '') || COALESCE(h2, '') || COALESCE(h3, ''));
END $fn$;

CREATE OR REPLACE FUNCTION public.gov_mart_content_hash(p_stat_date date)
RETURNS text
LANGUAGE plpgsql STABLE AS $fn$
DECLARE
    h1 text;
    h2 text;
    h3 text;
BEGIN
    SELECT md5(COALESCE(string_agg(x, E'\n' ORDER BY x), '')) INTO h1 FROM (
        SELECT concat_ws('|', stat_date::text, data_origin, evidence_label,
            apply_cnt::text, default_cnt::text, default_rate::text, avg_credit_amt::text, cash_loan_rate::text,
            COALESCE(annuity_income_ratio::text, '~'), bureau_active_per_client::text,
            COALESCE(bureau_overdue_client_rate::text, '~'), instalment_dpd_pos_rate::text,
            instalment_dpd30_rate::text, prev_refuse_rate::text, recon_diff_rate::text,
            bureau_covered_cnt::text, due_instalment_cnt::text, prev_app_cnt::text) AS x
        FROM risk_mart.ads_portfolio_risk_d WHERE stat_date = p_stat_date
    ) s;
    SELECT md5(COALESCE(string_agg(x, E'\n' ORDER BY x), '')) INTO h2 FROM (
        SELECT concat_ws('|', stat_date::text, segment_type, segment_value, data_origin, evidence_label,
            apply_cnt::text, default_cnt::text, default_rate::text, avg_credit_amt::text, cash_loan_rate::text,
            COALESCE(annuity_income_ratio::text, '~'), bureau_active_per_client::text,
            COALESCE(bureau_overdue_client_rate::text, '~'), instalment_dpd_pos_rate::text,
            instalment_dpd30_rate::text, prev_refuse_rate::text, bureau_covered_cnt::text,
            due_instalment_cnt::text, prev_app_cnt::text) AS x
        FROM risk_mart.dws_risk_segment_d WHERE stat_date = p_stat_date
    ) s;
    SELECT md5(COALESCE(string_agg(x, E'\n' ORDER BY x), '')) INTO h3 FROM (
        SELECT concat_ws('|', stat_date::text, source_system, recon_rule_code,
            source_cnt::text, target_cnt::text, cnt_diff::text,
            source_amt::text, target_amt::text, amt_diff::text, recon_status::text,
            data_origin, evidence_label) AS x
        FROM risk_mart.ads_recon_check_d WHERE stat_date = p_stat_date
    ) s;
    RETURN md5(COALESCE(h1, '') || COALESCE(h2, '') || COALESCE(h3, ''));
END $fn$;

-- Atomic staging -> production publish. Single transaction: advisory xact lock, idempotent skip,
-- delete+insert all three whitelist tables, hash verification (rollback on mismatch).
CREATE OR REPLACE FUNCTION public.gov_publish_risk_mart(
    p_batch_id text,
    p_stat_date date,
    p_publish_run_id uuid
)
RETURNS TABLE (
    publish_id uuid,
    publish_status text,
    rows_portfolio bigint,
    rows_segment bigint,
    rows_recon bigint,
    content_sha256 text,
    as_of_ts timestamptz
)
LANGUAGE plpgsql AS $fn$
#variable_conflict use_column
DECLARE
    v_rows_p bigint;
    v_rows_s bigint;
    v_rows_r bigint;
    v_stg_hash text;
    v_mart_hash text;
    v_pub_ts timestamptz;
    v_journal uuid := gen_random_uuid();
    v_conflict int;
    v_last_batch text;
    v_last_hash text;
    v_last_as_of timestamptz;
    v_origin text;
    v_label text;
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended('finrisk:publish:' || p_stat_date::text, 0));

    SELECT count(*) INTO v_conflict FROM public.gov_publish_journal
     WHERE stat_date = p_stat_date AND status = 'RUNNING' AND run_id <> p_publish_run_id;
    IF v_conflict > 0 THEN
        RAISE EXCEPTION 'CONCURRENT_PUBLISHER: another RUNNING publish exists for %', p_stat_date;
    END IF;

    SELECT count(*) INTO v_rows_p FROM risk_staging.ads_portfolio_risk_d_stg
     WHERE batch_id = p_batch_id AND stat_date = p_stat_date;
    SELECT count(*) INTO v_rows_s FROM risk_staging.dws_risk_segment_d_stg
     WHERE batch_id = p_batch_id AND stat_date = p_stat_date;
    SELECT count(*) INTO v_rows_r FROM risk_staging.ads_recon_check_d_stg
     WHERE batch_id = p_batch_id AND stat_date = p_stat_date;
    IF v_rows_p = 0 OR v_rows_s = 0 OR v_rows_r = 0 THEN
        RAISE EXCEPTION 'STAGING_EMPTY: batch=% stat_date=% rows=%(p)/%(s)/%(r)',
            p_batch_id, p_stat_date, v_rows_p, v_rows_s, v_rows_r;
    END IF;

    SELECT DISTINCT data_origin, evidence_label INTO v_origin, v_label
      FROM risk_staging.ads_portfolio_risk_d_stg
     WHERE batch_id = p_batch_id AND stat_date = p_stat_date;
    IF v_origin IS NULL OR v_label IS NULL THEN
        RAISE EXCEPTION 'STAGING_LABEL_MISSING';
    END IF;

    v_stg_hash := public.gov_staging_content_hash(p_batch_id, p_stat_date);
    v_mart_hash := public.gov_mart_content_hash(p_stat_date);

    SELECT batch_id, content_sha256_after, as_of_ts INTO v_last_batch, v_last_hash, v_last_as_of
      FROM public.gov_publish_journal
     WHERE stat_date = p_stat_date AND status IN ('SUCCEEDED', 'SKIPPED_IDEMPOTENT')
     ORDER BY finished_at DESC NULLS LAST, started_at DESC LIMIT 1;

    IF v_mart_hash = v_stg_hash AND v_last_batch = p_batch_id THEN
        INSERT INTO public.gov_publish_journal
            (publish_id, run_id, batch_id, stat_date, mode, status, rows_portfolio, rows_segment, rows_recon,
             content_sha256_before, content_sha256_after, as_of_ts, data_origin, evidence_label,
             started_at, finished_at, message)
        VALUES
            (v_journal, p_publish_run_id, p_batch_id, p_stat_date, 'PUBLISH', 'SKIPPED_IDEMPOTENT',
             v_rows_p, v_rows_s, v_rows_r, v_mart_hash, v_mart_hash, v_last_as_of, v_origin, v_label,
             now(), now(), 'same batch content already published; no-op keeps original as_of_ts');
        RETURN QUERY SELECT v_journal, 'SKIPPED_IDEMPOTENT'::text, v_rows_p, v_rows_s, v_rows_r,
                            v_mart_hash, v_last_as_of;
        RETURN;
    END IF;

    v_pub_ts := now();
    INSERT INTO public.gov_publish_journal
        (publish_id, run_id, batch_id, stat_date, mode, status, rows_portfolio, rows_segment, rows_recon,
         content_sha256_before, data_origin, evidence_label, started_at)
    VALUES
        (v_journal, p_publish_run_id, p_batch_id, p_stat_date, 'PUBLISH', 'RUNNING',
         v_rows_p, v_rows_s, v_rows_r, v_mart_hash, v_origin, v_label, v_pub_ts);

    DELETE FROM risk_mart.ads_portfolio_risk_d WHERE stat_date = p_stat_date;
    INSERT INTO risk_mart.ads_portfolio_risk_d (
        stat_date, data_origin, evidence_label, apply_cnt, default_cnt, default_rate, avg_credit_amt,
        cash_loan_rate, annuity_income_ratio, bureau_active_per_client, bureau_overdue_client_rate,
        instalment_dpd_pos_rate, instalment_dpd30_rate, prev_refuse_rate, recon_diff_rate,
        bureau_covered_cnt, due_instalment_cnt, prev_app_cnt, as_of_ts)
    SELECT stat_date, data_origin, evidence_label, apply_cnt, default_cnt, default_rate, avg_credit_amt,
        cash_loan_rate, annuity_income_ratio, bureau_active_per_client, bureau_overdue_client_rate,
        instalment_dpd_pos_rate, instalment_dpd30_rate, prev_refuse_rate, recon_diff_rate,
        bureau_covered_cnt, due_instalment_cnt, prev_app_cnt, v_pub_ts
      FROM risk_staging.ads_portfolio_risk_d_stg
     WHERE batch_id = p_batch_id AND stat_date = p_stat_date;

    DELETE FROM risk_mart.dws_risk_segment_d WHERE stat_date = p_stat_date;
    INSERT INTO risk_mart.dws_risk_segment_d (
        stat_date, segment_type, segment_value, data_origin, evidence_label, apply_cnt, default_cnt,
        default_rate, avg_credit_amt, cash_loan_rate, annuity_income_ratio, bureau_active_per_client,
        bureau_overdue_client_rate, instalment_dpd_pos_rate, instalment_dpd30_rate, prev_refuse_rate,
        bureau_covered_cnt, due_instalment_cnt, prev_app_cnt, as_of_ts)
    SELECT stat_date, segment_type, segment_value, data_origin, evidence_label, apply_cnt, default_cnt,
        default_rate, avg_credit_amt, cash_loan_rate, annuity_income_ratio, bureau_active_per_client,
        bureau_overdue_client_rate, instalment_dpd_pos_rate, instalment_dpd30_rate, prev_refuse_rate,
        bureau_covered_cnt, due_instalment_cnt, prev_app_cnt, v_pub_ts
      FROM risk_staging.dws_risk_segment_d_stg
     WHERE batch_id = p_batch_id AND stat_date = p_stat_date;

    DELETE FROM risk_mart.ads_recon_check_d WHERE stat_date = p_stat_date;
    INSERT INTO risk_mart.ads_recon_check_d (
        stat_date, source_system, recon_rule_code, source_cnt, target_cnt, cnt_diff,
        source_amt, target_amt, amt_diff, recon_status, data_origin, evidence_label, as_of_ts)
    SELECT stat_date, source_system, recon_rule_code, source_cnt, target_cnt, cnt_diff,
        source_amt, target_amt, amt_diff, recon_status, data_origin, evidence_label, v_pub_ts
      FROM risk_staging.ads_recon_check_d_stg
     WHERE batch_id = p_batch_id AND stat_date = p_stat_date;

    v_mart_hash := public.gov_mart_content_hash(p_stat_date);
    IF v_mart_hash <> v_stg_hash THEN
        RAISE EXCEPTION 'PUBLISH_HASH_MISMATCH: staging=% mart=%', v_stg_hash, v_mart_hash;
    END IF;

    UPDATE public.gov_publish_journal
       SET status = 'SUCCEEDED', content_sha256_after = v_mart_hash, as_of_ts = v_pub_ts,
           finished_at = now(), message = 'atomic publish committed'
     WHERE publish_id = v_journal;

    RETURN QUERY SELECT v_journal, 'SUCCEEDED'::text, v_rows_p, v_rows_s, v_rows_r, v_mart_hash, v_pub_ts;
END $fn$;

-- Regulatory reconciliation reporting helper (queryable by stat_date).
CREATE OR REPLACE FUNCTION public.gov_recon_report(p_stat_date date)
RETURNS TABLE (
    stat_date date,
    source_system varchar,
    recon_rule_code varchar,
    source_cnt bigint,
    target_cnt bigint,
    cnt_diff bigint,
    source_amt numeric,
    target_amt numeric,
    amt_diff numeric,
    recon_status varchar,
    data_origin varchar,
    evidence_label varchar,
    as_of_ts timestamptz
)
LANGUAGE sql STABLE AS $fn$
    SELECT r.stat_date, r.source_system, r.recon_rule_code, r.source_cnt, r.target_cnt, r.cnt_diff,
           r.source_amt, r.target_amt, r.amt_diff, r.recon_status, r.data_origin, r.evidence_label, r.as_of_ts
      FROM risk_mart.ads_recon_check_d r
     WHERE r.stat_date = p_stat_date
     ORDER BY r.source_system, r.recon_rule_code
$fn$;

REVOKE ALL ON FUNCTION public.gov_staging_content_hash(text, date) FROM PUBLIC;
REVOKE ALL ON FUNCTION public.gov_mart_content_hash(date) FROM PUBLIC;
REVOKE ALL ON FUNCTION public.gov_publish_risk_mart(text, date, uuid) FROM PUBLIC;
REVOKE ALL ON FUNCTION public.gov_recon_report(date) FROM PUBLIC;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'risk_ro') THEN
        REVOKE ALL ON FUNCTION public.gov_staging_content_hash(text, date) FROM risk_ro;
        REVOKE ALL ON FUNCTION public.gov_mart_content_hash(date) FROM risk_ro;
        REVOKE ALL ON FUNCTION public.gov_publish_risk_mart(text, date, uuid) FROM risk_ro;
        REVOKE ALL ON FUNCTION public.gov_recon_report(date) FROM risk_ro;
    END IF;
END $$;