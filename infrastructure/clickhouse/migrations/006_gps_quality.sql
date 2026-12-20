-- S6a.02: source version identifies raw revisions; ingest_version on the fact is
-- now a monotonic publication revision, so changed neighbour flags can replace
-- the old value even when the source event itself has not changed.
ALTER TABLE marts.fact_gps ADD COLUMN IF NOT EXISTS source_ingest_version UInt64 DEFAULT 0;

-- Private candidate snapshot; never exposed to BI.
CREATE TABLE IF NOT EXISTS marts_staging.fact_gps AS marts.fact_gps;
GRANT SELECT, INSERT ON marts.fact_gps TO fleet_sync;
GRANT SELECT, INSERT, TRUNCATE ON marts_staging.fact_gps TO fleet_sync;

CREATE VIEW IF NOT EXISTS marts.v_gps_analytics AS
SELECT
    f.event_id AS event_id,
    f.driver_id AS driver_id,
    ifNull(d.driver_id, toUInt32(0)) AS driver_dim_id,
    if(ifNull(d.driver_id, 0) = 0, 'UNKNOWN_DRIVER', ifNull(d.name, 'UNKNOWN_DRIVER')) AS driver_name,
    f.event_time AS event_time,
    toDate32(f.event_time) AS event_date,
    f.latitude AS latitude,
    f.longitude AS longitude,
    f.speed_kmh AS speed_kmh,
    f.gps_accuracy_m AS gps_accuracy_m,
    f.dq_flag AS dq_flag,
    f.source_ingest_version AS source_ingest_version
FROM (SELECT * FROM marts.fact_gps FINAL) AS f
LEFT JOIN marts.v_dim_driver AS d ON f.driver_id = d.driver_id
SETTINGS join_use_nulls = 1;

-- A high but plausible speed is valid for this KPI. Unknown drivers and
-- plausible late points are not excluded by the cahier.
CREATE VIEW IF NOT EXISTS marts.v_gps_kpi AS
SELECT uniqExactIf(driver_id, event_time >= now64(3, 'UTC') - INTERVAL 5 MINUTE
    AND event_time <= now64(3, 'UTC') AND NOT has(dq_flag, 'GPS_JUMP')) AS recent_emitting_drivers
FROM marts.v_gps_analytics;

-- Each flag is counted independently; the total may exceed unique events.
CREATE VIEW IF NOT EXISTS marts.v_gps_quality_kpi AS
SELECT dq_flag_value, count() AS flagged_events
FROM marts.v_gps_analytics ARRAY JOIN dq_flag AS dq_flag_value
GROUP BY dq_flag_value;
