#!/bin/sh
# Qualification only: read-only SQL checks and a temporary logical slot.
# The slot is automatically removed when the psql session ends.
set -eu
export PGPASSWORD="${CDC_POSTGRES_PASSWORD:?missing CDC password}"
psql -X -h postgres -U fleet_cdc -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 <<'SQL'
SELECT current_user, current_setting('wal_level');
SELECT count(*) AS outbox_readable FROM public.outbox_events;
DO $$
BEGIN
    IF current_user <> 'fleet_cdc' OR NOT has_table_privilege(current_user,'public.outbox_events','SELECT')
       OR has_table_privilege(current_user,'public.orders','SELECT')
       OR has_table_privilege(current_user,'public.outbox_events','UPDATE')
       OR NOT has_table_privilege(current_user,'technical.cdc_heartbeat','INSERT')
       OR NOT has_table_privilege(current_user,'technical.cdc_heartbeat','DELETE')
       OR NOT has_table_privilege(current_user,'technical.cdc_heartbeat','SELECT')
       OR has_table_privilege(current_user,'technical.cdc_heartbeat','UPDATE,TRUNCATE')
       OR has_table_privilege(current_user,'technical.pipeline_metrics','SELECT,INSERT,UPDATE,DELETE') THEN
        RAISE EXCEPTION 'CDC permissions check failed';
    END IF;
END $$;
SELECT * FROM pg_create_logical_replication_slot('fleet_s501_probe','pgoutput',true);
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name='fleet_s501_probe'
                   AND plugin='pgoutput' AND temporary AND active) THEN
        RAISE EXCEPTION 'Temporary logical slot not active';
    END IF;
END $$;
SQL
# Negative test using the actual CDC login.
if psql -X -h postgres -U fleet_cdc -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 \
    -c 'SELECT count(*) FROM public.orders' > /tmp/fleet-cdc-denial.log 2>&1; then
    echo "[FAIL] CDC account can read orders" >&2
    exit 1
fi
grep -q 'permission denied' /tmp/fleet-cdc-denial.log
echo "[PASS] Outbox SELECT, denied orders SELECT, temporary pgoutput slot."
