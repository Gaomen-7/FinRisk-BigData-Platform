-- FinRisk-BigData-Platform T1 baseline
-- Governance ledger & quality evidence tables (aligned with docs/hld.md section 4.2).
-- These tables are owned by the ETL/orchestrator and are NOT part of the Text2SQL whitelist.

CREATE TABLE IF NOT EXISTS public.gov_etl_runs (
    run_id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    batch_id             VARCHAR(64) NOT NULL,
    job_name             VARCHAR(64) NOT NULL,
    data_origin          VARCHAR(64) NOT NULL
                         CHECK (data_origin IN ('KAGGLE_HOME_CREDIT', 'SYNTHETIC_HOME_CREDIT_SEED42')),
    evidence_label       VARCHAR(16) NOT NULL CHECK (evidence_label IN ('实测', '模拟')),
    status               VARCHAR(24) NOT NULL
                         CHECK (status IN ('PENDING', 'RUNNING', 'SUCCEEDED', 'FAILED', 'QUALITY_BLOCKED', 'DEGRADED', 'TIMEOUT')),
    exit_code            INTEGER,
    rows_read            BIGINT,
    rows_written         BIGINT,
    source_watermark     VARCHAR(64),
    target_watermark     TIMESTAMPTZ,
    quality_status       VARCHAR(16) CHECK (quality_status IN ('PASS', 'WARN', 'BLOCKED')),
    failed_rule_ids      JSONB NOT NULL DEFAULT '[]'::jsonb,
    image_digest         VARCHAR(128),
    config_hash          VARCHAR(128),
    started_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at          TIMESTAMPTZ,
    last_heartbeat_at    TIMESTAMPTZ,
    error_summary        TEXT,
    CONSTRAINT chk_gov_etl_runs_label_origin CHECK (
        (data_origin = 'KAGGLE_HOME_CREDIT' AND evidence_label = '实测')
        OR (data_origin = 'SYNTHETIC_HOME_CREDIT_SEED42' AND evidence_label = '模拟')
    )
);

CREATE INDEX IF NOT EXISTS idx_gov_etl_runs_batch_job
    ON public.gov_etl_runs (batch_id, job_name, started_at DESC);
CREATE INDEX IF NOT EXISTS idx_gov_etl_runs_status
    ON public.gov_etl_runs (status, started_at DESC);

COMMENT ON TABLE public.gov_etl_runs IS 'Idempotent ETL batch ledger (Shell orchestration state machine, not Text2SQL whitelist)';

CREATE TABLE IF NOT EXISTS public.gov_quality_results (
    result_id              BIGSERIAL PRIMARY KEY,
    run_id                 UUID REFERENCES public.gov_etl_runs(run_id) ON DELETE CASCADE,
    batch_id               VARCHAR(64) NOT NULL,
    rule_id                VARCHAR(32) NOT NULL,
    dimension              VARCHAR(32) NOT NULL
                           CHECK (dimension IN ('COMPLETENESS', 'UNIQUENESS', 'CONSISTENCY', 'ACCURACY', 'TIMELINESS', 'COMPLIANCE')),
    severity               VARCHAR(8) NOT NULL CHECK (severity IN ('P0', 'P1')),
    passed                 BOOLEAN NOT NULL,
    observed_value         TEXT,
    threshold              TEXT,
    sample_evidence_hash   VARCHAR(128),
    data_origin            VARCHAR(64)
                           CHECK (data_origin IS NULL OR data_origin IN ('KAGGLE_HOME_CREDIT', 'SYNTHETIC_HOME_CREDIT_SEED42')),
    evidence_label         VARCHAR(16) CHECK (evidence_label IS NULL OR evidence_label IN ('实测', '模拟')),
    checked_at             TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_gov_quality_batch
    ON public.gov_quality_results (batch_id, rule_id, checked_at DESC);