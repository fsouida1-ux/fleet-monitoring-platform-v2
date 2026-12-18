"""Exercise the actual S4.01 schema in a disposable Compose project."""
import argparse
from contextlib import ExitStack
from datetime import datetime, timezone
import os
from uuid import UUID

from qualification import connect, expect_denied, one, require, verify_versions

TABLES = {
    "gps_events": ("driver_id, event_time, event_id", "toYYYYMM(event_time)"),
    "order_events": ("order_id, event_seq, event_id", "toYYYYMM(event_time)"),
    "alert_events": ("alert_id, change_id", ""),
    "pipeline_metrics": ("metric_name, measured_at, metric_id", ""),
}


def schema(admin):
    rows = admin.query(
        "SELECT name, engine, sorting_key, partition_key, create_table_query "
        "FROM system.tables WHERE database = 'raw'"
    ).result_rows
    require({r[0] for r in rows} == TABLES.keys(), "Unexpected raw tables")
    for name, engine, sorting, partition, ddl in rows:
        require(engine == "ReplacingMergeTree", f"{name}: wrong engine")
        require(sorting.replace(" ", "") == TABLES[name][0].replace(" ", ""),
                f"{name}: wrong sorting key {sorting}")
        require(partition == TABLES[name][1], f"{name}: wrong partition key")
        require("ReplacingMergeTree(ingest_version)" in ddl, f"{name}: missing version")
        if name == "gps_events":
            require("TTL" in ddl and "90" in ddl, "GPS retention missing")
        elif name in ("order_events", "alert_events"):
            require("TTL" not in ddl, f"{name}: unexpected purge")
    require(one(admin, "SELECT count() FROM system.databases WHERE name='marts'") == 1,
            "Missing marts")
    print("RAW_SCHEMA=PASS; RETENTION=PASS", flush=True)


def seed(admin, analytics, sync):
    now = datetime.now(timezone.utc).replace(microsecond=123000)
    admin.command("SYSTEM STOP MERGES raw.gps_events")
    try:
        columns = ["event_id", "schema_version", "driver_id", "event_time", "received_at",
                   "latitude", "longitude", "speed_kmh", "source_topic", "source_partition",
                   "source_offset", "raw_payload", "ingest_version"]
        for v in (1, 2):
            analytics.insert("raw.gps_events",
                             [["probe-gps", 2, 1, now, now, 33.5, -7.6, 10.0,
                               "gps-events", 0, 0, "{}", v]],
                             column_names=columns, settings={"async_insert": 0})
        require(one(admin, "SELECT count() FROM raw.gps_events SETTINGS final=0") == 2,
                "Expected two physical records")
        logical = one(admin, "SELECT count() FROM raw.gps_events FINAL")
        require(logical == 1, "Replay changed logical count")
        require(one(admin, "SELECT argMax(ingest_version, ingest_version) FROM raw.gps_events") == 2,
                "Replay version missing")
    finally:
        admin.command("SYSTEM START MERGES raw.gps_events")
    analytics.insert("raw.order_events",
                     [["legacy-order", 1, True, 1, None, now, now, "orders-events", 0, 1, "{}", 1]],
                     column_names=["event_id", "schema_version", "legacy_order", "order_id",
                                   "event_seq", "event_time", "received_at", "source_topic",
                                   "source_partition", "source_offset", "raw_payload", "ingest_version"],
                     settings={"async_insert": 0})
    sync.insert("raw.alert_events", [[UUID("00000401-0000-4000-8000-000000000002"),
                                     1, "DRIVER_INACTIVE", 1, None, "ACTIVE", now, "probe", 1]],
                column_names=["alert_id", "change_id", "alert_type", "driver_id", "order_id",
                              "status", "changed_at", "reason", "ingest_version"])
    sync.insert("raw.pipeline_metrics", [[1, "probe", now, None, "{}", "INFO", 1]],
                column_names=["metric_id", "metric_name", "measured_at", "value", "tags",
                              "severity", "ingest_version"])
    admin.command("CREATE TABLE marts.storage_probe (id UInt32) ENGINE=MergeTree ORDER BY id")
    admin.command("INSERT INTO marts.storage_probe VALUES (1)")


def verify_data(admin, sync):
    require(one(admin, "SELECT count() FROM raw.gps_events FINAL") == 1, "GPS logical count")
    require(one(admin, "SELECT ingest_version FROM raw.gps_events FINAL") == 2, "Latest GPS")
    require(one(admin, "SELECT toUnixTimestamp64Milli(event_time) % 1000 FROM raw.gps_events FINAL") == 123,
            "UTC millisecond precision lost")
    require(one(sync, "SELECT count() FROM raw.order_events FINAL WHERE event_seq IS NULL "
                     "AND amount IS NULL AND merchant_id IS NULL AND promised_at IS NULL") == 1,
            "Legacy NULLs not preserved")
    require(one(admin, "SELECT count() FROM raw.alert_events FINAL") == 1, "Missing alert")
    require(one(admin, "SELECT count() FROM raw.pipeline_metrics FINAL WHERE value IS NULL") == 1,
            "Missing metric")
    print("LOGICAL_REPLAY=PASS; UTC_MS=PASS; LEGACY_NULL=PASS; SYNC_TABLES=PASS", flush=True)


def access(analytics, sync, bi):
    require(one(bi, "SELECT count() FROM marts.storage_probe") == 1, "BI read failed")
    expect_denied(bi, "SELECT count() FROM raw.gps_events")
    expect_denied(bi, "INSERT INTO marts.storage_probe VALUES (2)")
    expect_denied(analytics, "SELECT count() FROM raw.pipeline_metrics")
    expect_denied(analytics, "INSERT INTO raw.pipeline_metrics (metric_id) VALUES (9)")
    expect_denied(sync, "INSERT INTO raw.gps_events (event_id) VALUES ('forbidden')")
    print("ROLE_ISOLATION=PASS", flush=True)


def main():
    args = argparse.ArgumentParser()
    args.add_argument("phase", choices=("seed", "verify-restart"))
    phase = args.parse_args().phase
    require(os.environ.get("S401_STORAGE_ISOLATED") == "1", "Disposable project only")
    require(os.environ.get("CH_HOST") == "clickhouse", "Unexpected host")
    with ExitStack() as stack:
        def client(user, env):
            c = connect(user, os.environ[env])
            stack.callback(c.close)
            return c
        admin = client("fleet_ch_admin", "CH_ADMIN_PASSWORD")
        analytics = client("fleet_analytics", "CH_ANALYTICS_PASSWORD")
        sync = client("fleet_sync", "CH_SYNC_PASSWORD")
        bi = client("fleet_bi", "CH_BI_PASSWORD")
        verify_versions(admin)
        schema(admin)
        if phase == "seed":
            seed(admin, analytics, sync)
        verify_data(admin, sync)
        access(analytics, sync, bi)
        if phase == "verify-restart":
            print("PERSISTENCE=PASS", flush=True)


if __name__ == "__main__":
    main()
