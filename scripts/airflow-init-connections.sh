#!/usr/bin/env bash
# Add Snowflake connection from env (SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, etc.).
# Idempotent: deletes existing connection then adds (so re-run is safe).

set -e

if [[ -z "${SNOWFLAKE_ACCOUNT}" || -z "${SNOWFLAKE_USER}" || -z "${SNOWFLAKE_PASSWORD}" ]]; then
  echo "Warning: SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD must be set. Skipping Snowflake connection."
  exit 0
fi

# Snowflake connector requires "account" in extra (host is not used for account).
CONN_EXTRA="{\"account\": \"${SNOWFLAKE_ACCOUNT}\", \"database\": \"${SNOWFLAKE_DATABASE:-}\", \"warehouse\": \"${SNOWFLAKE_WAREHOUSE:-}\"}"

airflow connections delete snowflake_default 2>/dev/null || true
airflow connections add snowflake_default \
  --conn-type snowflake \
  --conn-login "${SNOWFLAKE_USER}" \
  --conn-password "${SNOWFLAKE_PASSWORD}" \
  --conn-extra "${CONN_EXTRA}"

echo "Snowflake connection 'snowflake_default' added."
