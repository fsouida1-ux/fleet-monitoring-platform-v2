-- S2.03: run once after 014, with writers stopped and a backup.
BEGIN;
SET LOCAL TIME ZONE 'UTC';
LOCK TABLE driver_positions, alerts, driver_metrics IN ACCESS EXCLUSIVE MODE;
-- Unknown drivers are valid GPS observations, not reference-table failures.
ALTER TABLE driver_positions DROP CONSTRAINT driver_positions_driver_id_fkey;
ALTER TABLE alerts DROP CONSTRAINT alerts_driver_id_fkey;
ALTER TABLE driver_metrics DROP CONSTRAINT driver_metrics_driver_id_fkey;
ALTER TABLE driver_positions
    ADD COLUMN event_id varchar(50) UNIQUE,
    ADD COLUMN schema_version integer NOT NULL DEFAULT 1 CHECK (schema_version IN (1,2)),
    ADD COLUMN gps_accuracy_m double precision CHECK (gps_accuracy_m >= 0 AND gps_accuracy_m < 'Infinity'::float8),
    ADD COLUMN produced_at timestamptz,
    ADD COLUMN received_at timestamptz,
    ADD COLUMN unknown_driver boolean,
    ADD CONSTRAINT gps_v2_metadata CHECK (schema_version = 1 OR (
        event_id IS NOT NULL AND gps_accuracy_m IS NOT NULL AND
        produced_at IS NOT NULL AND received_at IS NOT NULL AND unknown_driver IS NOT NULL));

CREATE TABLE driver_positions_current (
    driver_id integer PRIMARY KEY CHECK (driver_id > 0),
    event_id varchar(50),
    latitude numeric(9,6) NOT NULL,
    longitude numeric(9,6) NOT NULL,
    speed numeric(5,2) NOT NULL,
    event_time timestamptz NOT NULL,
    gps_accuracy_m double precision,
    produced_at timestamptz,
    received_at timestamptz,
    schema_version integer NOT NULL CHECK (schema_version IN (1,2)),
    unknown_driver boolean
);
-- V1 positions have already been accepted by the old consumer. Do not invent
-- IDs, accuracy or receipt times; do not retroactively reclassify them.
INSERT INTO driver_positions_current(driver_id,latitude,longitude,speed,event_time,schema_version)
SELECT DISTINCT ON (driver_id) driver_id,latitude,longitude,speed,recorded_at,1
FROM driver_positions
WHERE latitude BETWEEN -90 AND 90 AND longitude BETWEEN -180 AND 180
    AND speed BETWEEN 0 AND 250
ORDER BY driver_id,recorded_at DESC,id DESC;
COMMIT;
