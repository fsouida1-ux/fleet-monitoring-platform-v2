"""Real dimension reload, tombstone, calendar and schema upgrade acceptance."""
import argparse
from datetime import date, datetime, timezone
import os

import clickhouse_connect
import psycopg2

from delivery_shared.config import get_postgres_dsn
from delivery_shared.sync_dimensions import DIMENSIONS, reload_dimension, reload_dates

DRIVER_ID, MERCHANT_ID, ZONE_ID = 2403011, 2403012, 2403013
EVENT_ID = "s403-dimension-fixture"
AT = datetime(2024, 2, 29, 10, 0, tzinfo=timezone.utc)


def check(condition, reason):
    if not condition:
        raise RuntimeError(reason)


def ch(role):
    return clickhouse_connect.get_client(
        host="clickhouse", username=f"fleet_{role}",
        password=os.environ[f"CLICKHOUSE_{role.upper()}_PASSWORD"],
        connect_timeout=5, send_receive_timeout=15, query_retries=0)


def original(client):
    return client.query("""SELECT event_id,driver_id,merchant_id,zone_id
        FROM raw.order_events FINAL WHERE event_id='s403-dimension-fixture'""").result_rows


def seed():
    client = ch("analytics")
    try:
        check(not original(client), "Test fixture already exists")
        client.insert("raw.order_events",
                      [(EVENT_ID, 2, False, 2403010, 1, "ORDER_CREATED", "CREATED",
                        DRIVER_ID, MERCHANT_ID, ZONE_ID, AT, AT, AT, 123)],
                      column_names=["event_id", "schema_version", "legacy_order", "order_id",
                                    "event_seq", "event_type", "status", "driver_id",
                                    "merchant_id", "zone_id", "event_time", "created_at",
                                    "received_at", "ingest_version"],
                      settings={"async_insert": 0})
        print("PASS: existing raw row created before additive schema migration", flush=True)
    finally:
        client.close()


def reload_all(conn, client):
    with conn.cursor() as cur:
        for spec in DIMENSIONS:
            reload_dimension(cur, client, spec)
    conn.commit()


def resolved(client):
    # Preserve business IDs; labels resolve from the active dimension or UNKNOWN.
    return client.query("""SELECT r.driver_id,r.merchant_id,r.zone_id,
        coalesce(d.name,'UNKNOWN_DRIVER'),coalesce(m.name,'UNKNOWN_MERCHANT'),
        coalesce(z.name,'UNKNOWN_ZONE')
        FROM raw.order_events r FINAL
        LEFT JOIN marts.v_dim_driver d ON r.driver_id=d.driver_id
        LEFT JOIN marts.v_dim_merchant m ON r.merchant_id=m.merchant_id
        LEFT JOIN marts.v_dim_zone z ON r.zone_id=z.zone_id
        WHERE r.event_id='s403-dimension-fixture' SETTINGS join_use_nulls=1""").result_rows


def verify():
    conn = psycopg2.connect(get_postgres_dsn(), connect_timeout=5)
    client, bi = None, None
    try:
        client, bi = ch("sync"), ch("bi")
        ids = (DRIVER_ID, MERCHANT_ID, ZONE_ID)
        unknown = [(*ids, "UNKNOWN_DRIVER", "UNKNOWN_MERCHANT", "UNKNOWN_ZONE")]
        check(original(client) == [(EVENT_ID, *ids)], "Migration lost existing raw data")
        reload_all(conn, client)
        check(resolved(client) == unknown, "Unknown reference dropped or modified")
        for spec in DIMENSIONS:
            key = spec.columns[0]
            rows = bi.query(f"SELECT name FROM {spec.table} FINAL WHERE {key}=0 AND is_deleted=0").result_rows
            check(rows == [(spec.unknown[1],)], "Reserved unknown row missing")
        print("PASS: BI readable UNKNOWN entries; raw business IDs preserved", flush=True)

        def insert_refs(suffix):
            with conn.cursor() as cur:
                cur.execute("INSERT INTO drivers(driver_id,name,vehicle_type) VALUES (%s,%s,'BIKE')",
                            (DRIVER_ID, "Driver " + suffix))
                cur.execute("INSERT INTO merchants(merchant_id,name) VALUES (%s,%s)",
                            (MERCHANT_ID, "Merchant " + suffix))
                cur.execute("INSERT INTO zones(zone_id,name) VALUES (%s,%s)",
                            (ZONE_ID, "Zone " + suffix))
            conn.commit()

        insert_refs("A")
        reload_all(conn, client)
        check(resolved(client) == [(*ids, "Driver A", "Merchant A", "Zone A")],
              "New dimension did not resolve existing fact")
        with conn.cursor() as cur:
            cur.execute("UPDATE drivers SET name='Driver B' WHERE driver_id=%s", (DRIVER_ID,))
            cur.execute("UPDATE merchants SET name='Merchant B' WHERE merchant_id=%s", (MERCHANT_ID,))
            cur.execute("UPDATE zones SET name='Zone B' WHERE zone_id=%s", (ZONE_ID,))
        conn.commit()
        for _ in range(2):
            reload_all(conn, client)
            check(resolved(client) == [(*ids, "Driver B", "Merchant B", "Zone B")],
                  "Full reload update/replay failed")
        check(bi.query(f"SELECT vehicle_type FROM marts.v_dim_driver WHERE driver_id={DRIVER_ID}").result_rows ==
              [("BIKE",)], "Driver vehicle attribute missing")
        with conn.cursor() as cur:
            cur.execute("DELETE FROM drivers WHERE driver_id=%s", (DRIVER_ID,))
            cur.execute("DELETE FROM merchants WHERE merchant_id=%s", (MERCHANT_ID,))
            cur.execute("DELETE FROM zones WHERE zone_id=%s", (ZONE_ID,))
        conn.commit()
        for _ in range(2):
            reload_all(conn, client)
            check(resolved(client) == unknown, "Deleted dimension still attached or source IDs lost")
            for spec, identity in zip(DIMENSIONS, ids):
                key = spec.columns[0]
                check(client.query(f"SELECT is_deleted FROM {spec.table} FINAL WHERE {key}={identity}").result_rows
                      == [(1,)], "Missing tombstone")
        insert_refs("C")
        reload_all(conn, client)
        check(resolved(client) == [(*ids, "Driver C", "Merchant C", "Zone C")],
              "Reappearing reference failed to reactivate")
        print("PASS: unknown -> attached -> updated -> tombstone -> reactivated, no logical duplicates", flush=True)

        count = reload_dates(client, date(2026, 12, 18))
        check(count > 0 and reload_dates(client, date(2026, 12, 18)) == 0,
              "Date reload is not idempotent")
        check(bi.query("SELECT year,month,day,weekday FROM marts.dim_date WHERE date='2024-02-29'").result_rows
              == [(2024, 2, 29, 4)], "Calendar failed to include old leap day")
        check(client.query("SELECT count(),uniqExact(date) FROM marts.dim_date").result_rows
              == [(count, count)], "Duplicate calendar dates")
        check(original(client) == [(EVENT_ID, *ids)], "Reference reload modified raw facts")
        print("PASS: generated UTC calendar covers old facts; leap day; repeat is a no-op", flush=True)
        print("S4.03 DIMENSIONS ACCEPTANCE PASSED", flush=True)
    finally:
        conn.close()
        for instance in (client, bi):
            if instance is not None:
                instance.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("phase", choices=("seed", "verify"))
    args = parser.parse_args()
    check(os.environ.get("S403_ISOLATED") == "1"
          and os.environ.get("POSTGRES_DB") == "fleet_s403_dims"
          and os.environ.get("POSTGRES_HOST") == "postgres"
          and os.environ.get("CLICKHOUSE_HOST") == "clickhouse", "Disposable stack required")
    (seed if args.phase == "seed" else verify)()
