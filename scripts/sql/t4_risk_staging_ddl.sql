-- FinRisk-BigData-Platform T4 staging DDL (schema risk_staging)
-- Mirrors risk_mart DDL column-for-column (docs/bank_risk_metrics.md section 6) plus
-- run_id / batch_id for lineage. T4 writes ONLY these staging tables; production
-- risk_mart.* stays empty until the T5 quality gate atomically publishes it.

CREATE SCHEMA IF NOT EXISTS risk_staging;
COMMENT ON SCHEMA risk_staging IS 'T4/T5 landing zone for ADS/DWS snapshots (not exposed to Text2SQL, no risk_ro grant)';

CREATE TABLE IF NOT EXISTS risk_staging.ads_portfolio_risk_d_stg (
    run_id                       UUID NOT NULL,
    batch_id                     VARCHAR(64) NOT NULL,
    stat_date                    DATE NOT NULL,
    data_origin                  VARCHAR(64) NOT NULL CHECK (data_origin IN ('KAGGLE_HOME_CREDIT', 'SYNTHETIC_HOME_CREDIT_SEED42')),
    evidence_label               VARCHAR(8) NOT NULL CHECK (evidence_label IN ('实测', '模拟')),
    apply_cnt                    BIGINT NOT NULL CHECK (apply_cnt >= 0),
    default_cnt                  BIGINT NOT NULL CHECK (default_cnt >= 0 AND default_cnt <= apply_cnt),
    default_rate                 NUMERIC(12,8) NOT NULL CHECK (default_rate BETWEEN 0 AND 1),
    avg_credit_amt               NUMERIC(20,4) NOT NULL CHECK (avg_credit_amt >= 0),
    cash_loan_rate               NUMERIC(12,8) NOT NULL CHECK (cash_loan_rate BETWEEN 0 AND 1),
    annuity_income_ratio         NUMERIC(16,8) CHECK (annuity_income_ratio >= 0),
    bureau_active_per_client     NUMERIC(12,6) NOT NULL CHECK (bureau_active_per_client >= 0),
    bureau_overdue_client_rate   NUMERIC(12,8) CHECK (bureau_overdue_client_rate BETWEEN 0 AND 1),
    instalment_dpd_pos_rate      NUMERIC(12,8) NOT NULL CHECK (instalment_dpd_pos_rate BETWEEN 0 AND 1),
    instalment_dpd30_rate        NUMERIC(12,8) NOT NULL CHECK (instalment_dpd30_rate BETWEEN 0 AND 1),
    prev_refuse_rate             NUMERIC(12,8) NOT NULL CHECK (prev_refuse_rate BETWEEN 0 AND 1),
    recon_diff_rate              NUMERIC(12,8) NOT NULL CHECK (recon_diff_rate BETWEEN 0 AND 1),
    bureau_covered_cnt           BIGINT NOT NULL CHECK (bureau_covered_cnt >= 0 AND bureau_covered_cnt <= apply_cnt),
    due_instalment_cnt           BIGINT NOT NULL CHECK (due_instalment_cnt >= 0),
    prev_app_cnt                 BIGINT NOT NULL CHECK (prev_app_cnt >= 0),
    as_of_ts                     TIMESTAMPTZ NOT NULL,
    staged_at                    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, stat_date),
    CHECK ((data_origin = 'KAGGLE_HOME_CREDIT' AND evidence_label = '实测')
        OR (data_origin = 'SYNTHETIC_HOME_CREDIT_SEED42' AND evidence_label = '模拟'))
);

CREATE TABLE IF NOT EXISTS risk_staging.dws_risk_segment_d_stg (
    run_id                       UUID NOT NULL,
    batch_id                     VARCHAR(64) NOT NULL,
    stat_date                    DATE NOT NULL,
    segment_type                 VARCHAR(32) NOT NULL CHECK (segment_type IN ('AGE_BAND', 'INCOME_BAND', 'EDUCATION', 'REGION_RATING')),
    segment_value                VARCHAR(64) NOT NULL,
    data_origin                  VARCHAR(64) NOT NULL CHECK (data_origin IN ('KAGGLE_HOME_CREDIT', 'SYNTHETIC_HOME_CREDIT_SEED42')),
    evidence_label               VARCHAR(8) NOT NULL CHECK (evidence_label IN ('实测', '模拟')),
    apply_cnt                    BIGINT NOT NULL CHECK (apply_cnt >= 50),
    default_cnt                  BIGINT NOT NULL CHECK (default_cnt >= 0 AND default_cnt <= apply_cnt),
    default_rate                 NUMERIC(12,8) NOT NULL CHECK (default_rate BETWEEN 0 AND 1),
    avg_credit_amt               NUMERIC(20,4) NOT NULL CHECK (avg_credit_amt >= 0),
    cash_loan_rate               NUMERIC(12,8) NOT NULL CHECK (cash_loan_rate BETWEEN 0 AND 1),
    annuity_income_ratio         NUMERIC(16,8) CHECK (annuity_income_ratio >= 0),
    bureau_active_per_client     NUMERIC(12,6) NOT NULL CHECK (bureau_active_per_client >= 0),
    bureau_overdue_client_rate   NUMERIC(12,8) CHECK (bureau_overdue_client_rate BETWEEN 0 AND 1),
    instalment_dpd_pos_rate      NUMERIC(12,8) NOT NULL CHECK (instalment_dpd_pos_rate BETWEEN 0 AND 1),
    instalment_dpd30_rate        NUMERIC(12,8) NOT NULL CHECK (instalment_dpd30_rate BETWEEN 0 AND 1),
    prev_refuse_rate             NUMERIC(12,8) NOT NULL CHECK (prev_refuse_rate BETWEEN 0 AND 1),
    bureau_covered_cnt           BIGINT NOT NULL CHECK (bureau_covered_cnt >= 0 AND bureau_covered_cnt <= apply_cnt),
    due_instalment_cnt           BIGINT NOT NULL CHECK (due_instalment_cnt >= 0),
    prev_app_cnt                 BIGINT NOT NULL CHECK (prev_app_cnt >= 0),
    as_of_ts                     TIMESTAMPTZ NOT NULL,
    staged_at                    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, stat_date, segment_type, segment_value),
    CHECK ((data_origin = 'KAGGLE_HOME_CREDIT' AND evidence_label = '实测')
        OR (data_origin = 'SYNTHETIC_HOME_CREDIT_SEED42' AND evidence_label = '模拟'))
);

CREATE TABLE IF NOT EXISTS risk_staging.ads_recon_check_d_stg (
    run_id                       UUID NOT NULL,
    batch_id                     VARCHAR(64) NOT NULL,
    stat_date                    DATE NOT NULL,
    source_system                VARCHAR(32) NOT NULL CHECK (source_system IN ('MSSQL_TO_RAW', 'RAW_TO_DWD', 'DWD_TO_ADS')),
    recon_rule_code              VARCHAR(40) NOT NULL CHECK (recon_rule_code IN ('RECON-ROW-CNT', 'RECON-AMT-CREDIT')),
    source_cnt                   BIGINT NOT NULL CHECK (source_cnt >= 0),
    target_cnt                   BIGINT NOT NULL CHECK (target_cnt >= 0),
    cnt_diff                     BIGINT NOT NULL CHECK (cnt_diff = source_cnt - target_cnt),
    source_amt                   NUMERIC(38,2) NOT NULL CHECK (source_amt >= 0),
    target_amt                   NUMERIC(38,2) NOT NULL CHECK (target_amt >= 0),
    amt_diff                     NUMERIC(38,2) NOT NULL CHECK (amt_diff = source_amt - target_amt),
    recon_status                 VARCHAR(8) NOT NULL CHECK (recon_status IN ('PASS', 'WARN', 'FAIL')),
    data_origin                  VARCHAR(64) NOT NULL CHECK (data_origin IN ('KAGGLE_HOME_CREDIT', 'SYNTHETIC_HOME_CREDIT_SEED42')),
    evidence_label               VARCHAR(8) NOT NULL CHECK (evidence_label IN ('实测', '模拟')),
    as_of_ts                     TIMESTAMPTZ NOT NULL,
    staged_at                    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, stat_date, source_system, recon_rule_code),
    CHECK ((data_origin = 'KAGGLE_HOME_CREDIT' AND evidence_label = '实测')
        OR (data_origin = 'SYNTHETIC_HOME_CREDIT_SEED42' AND evidence_label = '模拟'))
);

CREATE INDEX IF NOT EXISTS idx_stg_portfolio_batch ON risk_staging.ads_portfolio_risk_d_stg (batch_id, stat_date);
CREATE INDEX IF NOT EXISTS idx_stg_segment_batch ON risk_staging.dws_risk_segment_d_stg (batch_id, stat_date);
CREATE INDEX IF NOT EXISTS idx_stg_recon_batch ON risk_staging.ads_recon_check_d_stg (batch_id, stat_date);