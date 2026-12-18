CREATE DATABASE IF NOT EXISTS raw ENGINE = Atomic;
CREATE DATABASE IF NOT EXISTS marts ENGINE = Atomic;

CREATE TABLE IF NOT EXISTS raw.gps_events (
    event_id String,
    schema_version UInt16,
    driver_id UInt32,
    event_time DateTime64(3, 'UTC'),
    produced_at Nullable(DateTime64(3, 'UTC')),
    received_at DateTime64(3, 'UTC'),
    latitude Float64,
    longitude Float64,
    speed_kmh Float64,
    gps_accuracy_m Nullable(Float64),
    source_topic LowCardinality(String),
    source_partition UInt32,
    source_offset UInt64,
    raw_payload String,
    ingest_version UInt64
) ENGINE = ReplacingMergeTree(ingest_version)
PARTITION BY toYYYYMM(event_time)
ORDER BY (driver_id, event_time, event_id)
TTL toDateTime(event_time) + INTERVAL 90 DAY DELETE;

CREATE TABLE IF NOT EXISTS raw.order_events (
    event_id String,
    schema_version UInt16,
    legacy_order Bool,
    order_id UInt32,
    event_seq Nullable(UInt32),
    event_type Nullable(String),
    status Nullable(String),
    customer_id Nullable(UInt32),
    merchant_id Nullable(UInt32),
    zone_id Nullable(UInt32),
    driver_id Nullable(UInt32),
    amount Nullable(Decimal(12, 2)),
    currency Nullable(String),
    created_at Nullable(DateTime64(3, 'UTC')),
    promised_at Nullable(DateTime64(3, 'UTC')),
    assigned_at Nullable(DateTime64(3, 'UTC')),
    delivered_at Nullable(DateTime64(3, 'UTC')),
    cancellation_reason Nullable(String),
    event_time DateTime64(3, 'UTC'),
    produced_at Nullable(DateTime64(3, 'UTC')),
    received_at DateTime64(3, 'UTC'),
    source_topic LowCardinality(String),
    source_partition UInt32,
    source_offset UInt64,
    raw_payload String,
    ingest_version UInt64
) ENGINE = ReplacingMergeTree(ingest_version)
PARTITION BY toYYYYMM(event_time)
ORDER BY (order_id, event_seq, event_id)
SETTINGS allow_nullable_key = 1;

CREATE TABLE IF NOT EXISTS raw.alert_events (
    alert_id UUID,
    change_id UInt64,
    alert_type LowCardinality(String),
    driver_id Nullable(UInt32),
    order_id Nullable(UInt32),
    status LowCardinality(String),
    changed_at DateTime64(3, 'UTC'),
    reason String,
    ingest_version UInt64
) ENGINE = ReplacingMergeTree(ingest_version)
ORDER BY (alert_id, change_id);

CREATE TABLE IF NOT EXISTS raw.pipeline_metrics (
    metric_id UInt64,
    metric_name LowCardinality(String),
    measured_at DateTime64(3, 'UTC'),
    value Nullable(Float64),
    tags String,
    severity LowCardinality(String),
    ingest_version UInt64
) ENGINE = ReplacingMergeTree(ingest_version)
ORDER BY (metric_name, measured_at, metric_id);
