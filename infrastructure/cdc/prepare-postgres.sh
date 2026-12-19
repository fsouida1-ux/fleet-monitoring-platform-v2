#!/bin/sh
# Explicit, opt-in and idempotent provisioning for an already initialized V2 DB.
set -eu
: "${CDC_POSTGRES_PASSWORD:?Set CDC_POSTGRES_PASSWORD in the private .env before CDC}"
export PGPASSWORD="$POSTGRES_PASSWORD"
psql -X -q -h postgres -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
    -v ON_ERROR_STOP=1 -f /opt/fleet-cdc/020_prepare_cdc.sql
echo "[OK] CDC role and publication ready; no persistent slot created."
