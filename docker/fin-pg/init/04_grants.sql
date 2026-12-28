-- Least-privilege grants for risk_ro (Text2SQL read-only executor).
-- risk_ro may only SELECT the 3 risk_mart whitelist tables.

REVOKE ALL ON SCHEMA public FROM PUBLIC;
REVOKE ALL ON ALL TABLES IN SCHEMA public FROM PUBLIC;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;

REVOKE ALL ON SCHEMA risk_mart FROM PUBLIC;
REVOKE ALL ON SCHEMA risk_mart FROM risk_ro;
REVOKE ALL ON ALL TABLES IN SCHEMA risk_mart FROM PUBLIC;
REVOKE ALL ON ALL TABLES IN SCHEMA risk_mart FROM risk_ro;
GRANT USAGE ON SCHEMA risk_mart TO risk_ro;
GRANT SELECT ON TABLE
    risk_mart.ads_portfolio_risk_d,
    risk_mart.dws_risk_segment_d,
    risk_mart.ads_recon_check_d
TO risk_ro;

GRANT CONNECT ON DATABASE fin_gov TO risk_ro;
REVOKE CREATE ON DATABASE fin_gov FROM risk_ro;
REVOKE TEMP ON DATABASE fin_gov FROM risk_ro;
REVOKE ALL ON ALL TABLES IN SCHEMA public FROM risk_ro;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM risk_ro;
REVOKE USAGE ON SCHEMA public FROM risk_ro;