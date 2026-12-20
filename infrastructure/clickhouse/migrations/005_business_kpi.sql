-- S6a.01: read-only BI projection. Preserve physical facts and their atomic EXCHANGE.
-- Current dimensions are FINAL/tombstone-filtered by the S4.03 views.
-- A missing reference resolves to dimension key 0, never overwrites the source ID.
CREATE VIEW IF NOT EXISTS marts.v_delivery_analytics AS
SELECT
    f.order_id AS order_id,
    f.event_id AS event_id,
    f.event_seq AS event_seq,
    f.schema_version AS schema_version,
    f.legacy_order AS legacy_order,
    f.selection_basis AS selection_basis,
    f.status AS status,
    f.customer_id AS customer_id,
    f.driver_id AS driver_id,
    f.merchant_id AS merchant_id,
    f.zone_id AS zone_id,
    ifNull(d.driver_id, toUInt32(0)) AS driver_dim_id,
    ifNull(m.merchant_id, toUInt32(0)) AS merchant_dim_id,
    ifNull(z.zone_id, toUInt32(0)) AS zone_dim_id,
    if(ifNull(d.driver_id, 0) = 0, 'UNKNOWN_DRIVER', ifNull(d.name, 'UNKNOWN_DRIVER')) AS driver_name,
    if(ifNull(m.merchant_id, 0) = 0, 'UNKNOWN_MERCHANT', ifNull(m.name, 'UNKNOWN_MERCHANT')) AS merchant_name,
    if(ifNull(z.zone_id, 0) = 0, 'UNKNOWN_ZONE', ifNull(z.name, 'UNKNOWN_ZONE')) AS zone_name,
    f.amount AS amount,
    f.currency AS currency,
    f.created_at AS created_at,
    toDate32(f.created_at) AS created_date,
    f.promised_at AS promised_at,
    f.assigned_at AS assigned_at,
    f.delivered_at AS delivered_at,
    toDate32(f.delivered_at) AS delivered_date,
    f.cancellation_reason AS cancellation_reason,
    f.event_time AS event_time,
    f.received_at AS received_at,
    toUInt8(ifNull(f.status = 'DELIVERED', 0)) AS is_delivered,
    toUInt8(ifNull(f.status = 'CANCELLED', 0)) AS is_cancelled,
    toUInt8(ifNull(f.status = 'DELIVERED'
        AND isNotNull(f.promised_at) AND isNotNull(f.delivered_at), 0)) AS is_eligible,
    toUInt8(ifNull(f.status = 'DELIVERED'
        AND f.delivered_at <= f.promised_at, 0)) AS is_on_time,
    toUInt8(ifNull(f.status = 'DELIVERED'
        AND f.delivered_at > f.promised_at, 0)) AS is_late,
    if(ifNull(f.status = 'DELIVERED' AND f.delivered_at >= f.created_at, 0),
        dateDiff('millisecond', f.created_at, f.delivered_at) / 60000.0,
        CAST(NULL, 'Nullable(Float64)')) AS delivery_minutes,
    if(ifNull(f.currency = 'MAD', 0), f.amount,
        CAST(NULL, 'Nullable(Decimal(12,2))')) AS gross_amount_mad,
    if(ifNull(f.currency = 'MAD' AND f.status != 'CANCELLED', 0), f.amount,
        CAST(NULL, 'Nullable(Decimal(12,2))')) AS net_amount_mad
FROM marts.fact_deliveries AS f
LEFT JOIN marts.v_dim_driver AS d ON f.driver_id = d.driver_id
LEFT JOIN marts.v_dim_merchant AS m ON f.merchant_id = m.merchant_id
LEFT JOIN marts.v_dim_zone AS z ON f.zone_id = z.zone_id
SETTINGS join_use_nulls = 1;

-- One row per alert episode; current-state dimension lookup, not historical SCD2.
CREATE VIEW IF NOT EXISTS marts.v_alert_analytics AS
SELECT
    f.alert_id AS alert_id,
    f.alert_type AS alert_type,
    f.driver_id AS driver_id,
    f.order_id AS order_id,
    ifNull(d.driver_id, toUInt32(0)) AS driver_dim_id,
    if(ifNull(d.driver_id, 0) = 0, 'UNKNOWN_DRIVER', ifNull(d.name, 'UNKNOWN_DRIVER')) AS driver_name,
    f.started_at AS started_at,
    toDate32(f.started_at) AS started_date,
    f.resolved_at AS resolved_at,
    f.duration_seconds AS duration_seconds,
    f.status AS status,
    f.last_change_id AS last_change_id,
    f.reason AS reason
FROM marts.fact_alerts AS f
LEFT JOIN marts.v_dim_driver AS d ON f.driver_id = d.driver_id
SETTINGS join_use_nulls = 1;

-- Global KPI; ratios are fractions (0..1), not percentages.
-- NULL indicates no eligible population or no known value, never an invented 0.
CREATE VIEW IF NOT EXISTS marts.v_delivery_kpi AS
SELECT
    count() AS orders,
    sum(is_delivered) AS delivered,
    sum(is_eligible) AS eligible_deliveries,
    sum(is_on_time) AS on_time_deliveries,
    sum(is_late) AS late_deliveries,
    toFloat64(sum(is_on_time)) / nullIf(sum(is_eligible), 0) AS on_time_rate,
    avgOrNull(delivery_minutes) AS avg_delivery_minutes,
    sum(is_cancelled) AS cancelled,
    toFloat64(sum(is_cancelled)) / nullIf(count(), 0) AS cancellation_rate,
    sumOrNull(a.gross_amount_mad) AS gross_amount_mad,
    sumOrNull(a.net_amount_mad) AS net_amount_mad,
    count(a.gross_amount_mad) AS known_gross_amount_orders,
    count(a.net_amount_mad) AS known_net_amount_orders,
    count(delivery_minutes) AS known_delivery_duration_orders,
    countIf(isNull(status)) AS unknown_status_orders
FROM marts.v_delivery_analytics AS a;

CREATE VIEW IF NOT EXISTS marts.v_alert_kpi AS
SELECT alert_type, status, count() AS alert_episodes
FROM marts.v_alert_analytics
GROUP BY alert_type, status;
