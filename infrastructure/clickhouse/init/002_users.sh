#!/bin/bash
(
set -euo pipefail
# Pass hashes, not plaintext passwords, to the SQL interpreter.
hash_password() { printf '%s' "$1" | sha256sum | cut -d ' ' -f1; }
analytics_hash=$(hash_password "$CLICKHOUSE_ANALYTICS_PASSWORD")
sync_hash=$(hash_password "$CLICKHOUSE_SYNC_PASSWORD")
bi_hash=$(hash_password "$CLICKHOUSE_BI_PASSWORD")
clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery <<SQL
CREATE USER IF NOT EXISTS fleet_analytics IDENTIFIED WITH sha256_hash BY '$analytics_hash';
CREATE USER IF NOT EXISTS fleet_sync IDENTIFIED WITH sha256_hash BY '$sync_hash';
CREATE USER IF NOT EXISTS fleet_bi IDENTIFIED WITH sha256_hash BY '$bi_hash';
GRANT SELECT, INSERT ON raw.gps_events TO fleet_analytics;
GRANT SELECT, INSERT ON raw.order_events TO fleet_analytics;
GRANT SELECT ON raw.* TO fleet_sync;
GRANT INSERT ON raw.alert_events TO fleet_sync;
GRANT INSERT ON raw.pipeline_metrics TO fleet_sync;
GRANT SELECT ON marts.* TO fleet_bi;
SQL
)
