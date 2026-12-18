-- S4.03: stable fact grains; staging isolated from the BI role.
CREATE DATABASE IF NOT EXISTS marts_staging ENGINE = Atomic;

CREATE TABLE IF NOT EXISTS marts.fact_deliveries (
    order_id UInt32,
    event_id String,
    event_seq Nullable(UInt32),
    schema_version UInt16,
    legacy_order Bool,
    selection_basis LowCardinality(String),
    status Nullable(String),
    customer_id Nullable(UInt32),
    merchant_id Nullable(UInt32),
    zone_id Nullable(UInt32),
    driver_id Nullable(UInt32),
    amount Nullable(Decimal(12,2)),
    currency Nullable(String),
    created_at Nullable(DateTime64(3,'UTC')),
    promised_at Nullable(DateTime64(3,'UTC')),
    assigned_at Nullable(DateTime64(3,'UTC')),
    delivered_at Nullable(DateTime64(3,'UTC')),
    cancellation_reason Nullable(String),
    event_time DateTime64(3,'UTC'),
    received_at DateTime64(3,'UTC')
) ENGINE = MergeTree ORDER BY order_id;

CREATE TABLE IF NOT EXISTS marts.fact_alerts (
    alert_id UUID,
    alert_type LowCardinality(String),
    driver_id Nullable(UInt32),
    order_id Nullable(UInt32),
    started_at Nullable(DateTime64(3,'UTC')),
    resolved_at Nullable(DateTime64(3,'UTC')),
    duration_seconds Nullable(Float64),
    status LowCardinality(String),
    last_change_id UInt64,
    reason String
) ENGINE = MergeTree ORDER BY alert_id;

-- Structure only; dq_flag and rolling/late-event computation belong to S6a.
CREATE TABLE IF NOT EXISTS marts.fact_gps (
    event_id String,
    driver_id UInt32,
    event_time DateTime64(3,'UTC'),
    latitude Float64,
    longitude Float64,
    speed_kmh Float64,
    gps_accuracy_m Nullable(Float64),
    dq_flag Array(String),
    ingest_version UInt64
) ENGINE = ReplacingMergeTree(ingest_version)
PARTITION BY toYYYYMM(event_time)
ORDER BY (driver_id,event_time,event_id)
TTL toDateTime(event_time) + INTERVAL 90 DAY DELETE;

CREATE TABLE IF NOT EXISTS marts_staging.fact_deliveries AS marts.fact_deliveries;
CREATE TABLE IF NOT EXISTS marts_staging.fact_alerts AS marts.fact_alerts;

-- EXCHANGE needs rename-equivalent rights on both named tables.
-- Scope privileges to these exact tables; no access to admin or other marts.
GRANT SELECT, INSERT, CREATE TABLE, DROP TABLE ON marts.fact_deliveries TO fleet_sync;
GRANT SELECT, INSERT, CREATE TABLE, DROP TABLE ON marts.fact_alerts TO fleet_sync;
GRANT SELECT, INSERT, CREATE TABLE, DROP TABLE, TRUNCATE ON marts_staging.fact_deliveries TO fleet_sync;
GRANT SELECT, INSERT, CREATE TABLE, DROP TABLE, TRUNCATE ON marts_staging.fact_alerts TO fleet_sync;
