-- S4.03: additive/idempotent migration, including previously initialized volumes.
CREATE TABLE IF NOT EXISTS marts.dim_driver (
    driver_id UInt32,
    name String,
    status Nullable(String),
    vehicle_type Nullable(String),
    is_deleted UInt8,
    version UInt64
) ENGINE = ReplacingMergeTree(version)
ORDER BY driver_id;

CREATE TABLE IF NOT EXISTS marts.dim_merchant (
    merchant_id UInt32,
    name String,
    is_deleted UInt8,
    version UInt64
) ENGINE = ReplacingMergeTree(version)
ORDER BY merchant_id;

CREATE TABLE IF NOT EXISTS marts.dim_zone (
    zone_id UInt32,
    name String,
    is_deleted UInt8,
    version UInt64
) ENGINE = ReplacingMergeTree(version)
ORDER BY zone_id;

CREATE TABLE IF NOT EXISTS marts.dim_date (
    date Date32,
    year UInt16,
    month UInt8,
    day UInt8,
    weekday UInt8
) ENGINE = MergeTree
ORDER BY date;

-- Filter after deduplication: a tombstone must hide an older live version.
CREATE VIEW IF NOT EXISTS marts.v_dim_driver AS
SELECT driver_id,name,status,vehicle_type FROM marts.dim_driver FINAL WHERE is_deleted=0;
CREATE VIEW IF NOT EXISTS marts.v_dim_merchant AS
SELECT merchant_id,name FROM marts.dim_merchant FINAL WHERE is_deleted=0;
CREATE VIEW IF NOT EXISTS marts.v_dim_zone AS
SELECT zone_id,name FROM marts.dim_zone FINAL WHERE is_deleted=0;

GRANT SELECT, INSERT ON marts.dim_driver TO fleet_sync;
GRANT SELECT, INSERT ON marts.dim_merchant TO fleet_sync;
GRANT SELECT, INSERT ON marts.dim_zone TO fleet_sync;
GRANT SELECT, INSERT ON marts.dim_date TO fleet_sync;
GRANT SELECT ON marts.v_dim_driver TO fleet_sync;
GRANT SELECT ON marts.v_dim_merchant TO fleet_sync;
GRANT SELECT ON marts.v_dim_zone TO fleet_sync;
