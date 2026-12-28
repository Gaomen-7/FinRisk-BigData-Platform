#!/bin/bash
# FinRisk T1 - runs inside the official postgres entrypoint on first init (empty volume).
# Creates the least-privilege read-only role used by FastAPI / Text2SQL.
if [ -z "${FIN_RISK_RO_PASSWORD:-}" ]; then
  echo "ERROR: FIN_RISK_RO_PASSWORD is empty; refusing to create risk_ro without a password" >&2
  exit 1
fi

psql -v ON_ERROR_STOP=1 \
     --username "$POSTGRES_USER" \
     --dbname "$POSTGRES_DB" \
     -v risk_ro_password="$FIN_RISK_RO_PASSWORD" <<'SQL'
SELECT 'CREATE ROLE risk_ro LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT'
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'risk_ro')\gexec
ALTER ROLE risk_ro WITH LOGIN PASSWORD :'risk_ro_password' NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
ALTER ROLE risk_ro SET default_transaction_read_only = on;
ALTER ROLE risk_ro SET statement_timeout = '5s';
ALTER ROLE risk_ro SET lock_timeout = '2s';
ALTER ROLE risk_ro SET idle_in_transaction_session_timeout = '5s';
ALTER ROLE risk_ro SET search_path = risk_mart, pg_catalog;
SQL