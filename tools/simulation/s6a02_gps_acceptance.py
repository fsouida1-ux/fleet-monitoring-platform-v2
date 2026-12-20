"""Essential real ClickHouse GPS tests on a disposable stack."""
from datetime import datetime, timedelta, timezone
import os

import clickhouse_connect

from delivery_shared.gps_marts import rebuild_all, rebuild_late_days, rebuild_recent


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def ch(role):
    return clickhouse_connect.get_client(
        host="clickhouse", username=f"fleet_{role}",
        password=os.environ[f"CLICKHOUSE_{role.upper()}_PASSWORD"],
        connect_timeout=5, send_receive_timeout=30, query_retries=0,
    )


def pos(event_id, driver, at, version, *, lon=0.0, lat=0.0, speed=30.0, accuracy=5.0):
    return (event_id, 2, driver, at, at, lat, lon, speed, accuracy, version)


def insert(client, rows):
    client.insert("raw.gps_events", rows, column_names=[
        "event_id", "schema_version", "driver_id", "event_time", "received_at",
        "latitude", "longitude", "speed_kmh", "gps_accuracy_m", "ingest_version",
    ], settings={"async_insert": 0})


def flags(bi, event_id):
    rows = bi.query("SELECT dq_flag FROM marts.v_gps_analytics WHERE event_id={id:String}",
                    parameters={"id": event_id}).result_rows
    check(len(rows) == 1, f"Expected one stable identity {event_id}: {rows}")
    return set(rows[0][0])


def expect(bi, event_id, expected):
    actual = flags(bi, event_id)
    check(actual == set(expected), f"{event_id}: expected {expected}, got {actual}")


def grain(bi, expected):
    rows = bi.query("SELECT count(),uniqExact(event_id) FROM marts.v_gps_analytics").result_rows
    check(rows == [(expected, expected)], f"Wrong GPS grain: {rows}")


def permission(bi):
    for table in ("raw.gps_events", "marts_staging.fact_gps"):
        try:
            bi.query(f"SELECT count() FROM {table}")
        except Exception as exc:
            check("497" in str(exc) or "ACCESS_DENIED" in str(exc)
                  or "Not enough privileges" in str(exc), f"Unexpected denial: {exc}")
        else:
            raise RuntimeError(f"BI could read {table}")


def main():
    check(os.environ.get("S6A02_ISOLATED") == "1"
          and os.environ.get("POSTGRES_DB") == "fleet_s6a02_gps"
          and os.environ.get("CLICKHOUSE_HOST") == "clickhouse", "Disposable stack required")
    analytics, sync, bi = ch("analytics"), ch("sync"), ch("bi")
    now = datetime.now(timezone.utc).replace(microsecond=0)
    old_day = (now - timedelta(days=3)).replace(hour=23, minute=58, second=0)
    old_next = old_day + timedelta(minutes=3)
    pre = now - timedelta(hours=24, minutes=1)
    boundary = now - timedelta(hours=23, minutes=59)
    try:
        grain(bi, 0)
        permission(bi)
        sync.insert("marts.dim_driver", [(i, f"Driver {i}", None, None, 0, 1) for i in (1, 2, 4)],
                    column_names=["driver_id", "name", "status", "vehicle_type", "is_deleted", "version"])
        insert(analytics, [
            pos("pre", 1, pre, 1),
            pos("boundary", 1, boundary, 2, lon=1.0, speed=130.0),
            pos("recent", 1, now - timedelta(minutes=2), 3, lon=1.0, speed=150.0),
            pos("unknown-new", 999, now - timedelta(minutes=3), 4, lat=1.0, speed=150.0),
            pos("unknown-late", 999, now - timedelta(minutes=4), 5, lat=1.0, speed=140.0),
            pos("jump-base", 4, now - timedelta(minutes=10), 6),
            pos("jump-recent", 4, now - timedelta(minutes=1), 7, lon=5.0),
            pos("old-base", 2, old_day, 8),
            pos("old-next", 2, old_next, 9),
        ])
        check(rebuild_recent(sync, now).rows_written == 6, "24h window wrong")
        grain(bi, 6)
        expect(bi, "boundary", {"GPS_JUMP"})
        expect(bi, "recent", {"ANOMALOUS_SPEED"})
        expect(bi, "unknown-new", {"UNKNOWN_DRIVER", "ANOMALOUS_SPEED"})
        expect(bi, "unknown-late", {"UNKNOWN_DRIVER", "ANOMALOUS_SPEED", "LATE_EVENT"})
        expect(bi, "jump-recent", {"GPS_JUMP"})
        check(bi.query("SELECT recent_emitting_drivers FROM marts.v_gps_kpi").result_rows == [(2,)],
              "Recent emitting driver KPI wrong (jump excluded, eligible unknown/overspeed included)")
        print("[PASS] Rolling 24h, boundary predecessor, four flags, multi-flags, KPI=2.", flush=True)
        rebuild_late_days(sync, now)
        grain(bi, 9)
        expect(bi, "old-next", set())
        check(rebuild_late_days(sync, now).rows_written == 0, "Unchanged days should be a no-op")
        print("[PASS] Initial historical catch-up; repeat daily job is a no-op.", flush=True)

        # Insert one old GPS event between previous and successor on different UTC days.
        insert(analytics, [pos("old-late", 2, old_day + timedelta(minutes=1), 10, lon=1.0)])
        rebuild_recent(sync, now)
        grain(bi, 9)
        days = rebuild_late_days(sync, now).days
        check(set(days) == {old_day.date(), old_next.date()}, f"Wrong dirty days: {days}")
        grain(bi, 10)
        expect(bi, "old-late", {"LATE_EVENT", "GPS_JUMP"})
        expect(bi, "old-next", {"GPS_JUMP"})
        check(rebuild_late_days(sync, now).rows_written == 0, "Dirty days not cleared")
        print("[PASS] GPS >24h late corrected; successor on another UTC day reclassified.", flush=True)

        # Replay same immutable point with a later canonical version.
        insert(analytics, [pos("boundary", 1, boundary, 11, lon=1.0, speed=130.0)])
        rebuild_recent(sync, now)
        grain(bi, 10)
        expect(bi, "boundary", {"GPS_JUMP", "LATE_EVENT"})
        check(bi.query("SELECT source_ingest_version FROM marts.v_gps_analytics WHERE event_id='boundary'").result_rows
              == [(11,)], "Canonical raw replay version not retained")
        # Equal timestamps: circles of accuracy overlap, no false jump.
        insert(analytics, [pos("recent-2", 1, now - timedelta(minutes=2), 12, lon=1.00005)])
        rebuild_recent(sync, now)
        grain(bi, 11)
        expect(bi, "recent-2", set())
        check(rebuild_all(sync, now).rows_written == 11, "Full retained rebuild wrong")
        grain(bi, 11)
        expect(bi, "old-next", {"GPS_JUMP"})
        check(bi.query("SELECT recent_emitting_drivers FROM marts.v_gps_kpi").result_rows == [(2,)],
              "Replay/full rebuild changed distinct driver KPI")
        print("[PASS] Canonical replay keeps one identity; accuracy/equal timestamps; full rebuild.", flush=True)
        sync.insert("marts.dim_driver", [(999, "Arrived driver", None, None, 0, 2)],
                    column_names=["driver_id", "name", "status", "vehicle_type", "is_deleted", "version"])
        rebuild_recent(sync, now)
        expect(bi, "unknown-late", {"ANOMALOUS_SPEED", "LATE_EVENT"})
        check(bi.query("SELECT driver_dim_id FROM marts.v_gps_analytics WHERE event_id='unknown-late'").result_rows
              == [(999,)], "Dimension did not attach")
        grain(bi, 11)
        permission(bi)
        print("[PASS] Late dimension resolved; BI permissions preserved.", flush=True)
        print("S6a.02 GPS DATA QUALITY & LATE EVENTS ACCEPTANCE PASSED", flush=True)
    finally:
        for client in (analytics, sync, bi):
            client.close()


if __name__ == "__main__":
    main()
