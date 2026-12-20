"""Execute the actual KPI views as the read-only BI user in a disposable stack."""
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from math import isclose
import os
from uuid import UUID

import clickhouse_connect

from delivery_shared.publish_marts import ALERTS, DELIVERIES, rebuild_mart
from delivery_shared.sync_dimensions import reload_dates

AT = datetime(2026, 12, 20, 23, 30, tzinfo=timezone.utc)
A = UUID("60000000-0000-4000-8000-000000000001")
B = UUID("60000000-0000-4000-8000-000000000002")
C = UUID("60000000-0000-4000-8000-000000000003")
COLUMNS = (
    "order_id", "event_id", "event_seq", "schema_version", "legacy_order", "status",
    "driver_id", "merchant_id", "zone_id", "amount", "currency", "created_at",
    "promised_at", "delivered_at", "event_time", "received_at", "ingest_version",
)


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def client(role):
    return clickhouse_connect.get_client(
        host="clickhouse", username=f"fleet_{role}",
        password=os.environ[f"CLICKHOUSE_{role.upper()}_PASSWORD"],
        connect_timeout=5, send_receive_timeout=30, query_retries=0,
    )


def order(oid, seq, status, amount=None, *, delivered=None, promised=30, version=1,
          legacy=False, refs=(1, 2, 3)):
    event_time = AT + timedelta(minutes=delivered if delivered is not None else (seq or 0))
    return (
        oid, f"s6a01-{oid}-{seq}", seq, 1 if legacy else 2, legacy, status, *refs,
        Decimal(amount) if amount is not None else None,
        None if legacy else "MAD", None if legacy else AT,
        None if legacy else AT + timedelta(minutes=promised),
        None if delivered is None else event_time, event_time, event_time, version,
    )


def alert(aid, change_id, kind, status, minute, version=1):
    return (aid, change_id, kind, 1, None, status, AT + timedelta(minutes=minute),
            status, version)


def seed(analytics, sync):
    rows = [
        order(101, 6, "DELIVERED", "120.00", delivered=30),
        order(101, 6, "DELIVERED", "120.00", delivered=30, version=2),
        order(101, 1, "CREATED", "120.00"),  # older transition inserted after final
        order(102, 6, "DELIVERED", "80.00", delivered=90, refs=(999, 999, 999)),
        order(103, 2, "CANCELLED", "50.00", refs=(None, 2, 3)),
        order(104, 4, "IN_TRANSIT", "30.00"),
        order(105, None, "DELIVERED", legacy=True, refs=(None, None, None)),
        order(106, None, None, legacy=True, refs=(None, None, None)),
    ]
    analytics.insert("raw.order_events", rows, column_names=list(COLUMNS),
                     settings={"async_insert": 0})
    sync.insert("raw.alert_events", [
        alert(A, 1, "DRIVER_INACTIVE", "ACTIVE", 0),
        alert(A, 2, "DRIVER_INACTIVE", "RESOLVED", 2),
        alert(A, 2, "DRIVER_INACTIVE", "RESOLVED", 2, version=2),
        alert(B, 3, "DRIVER_INACTIVE", "ACTIVE", 5),
        alert(C, 4, "ANOMALOUS_SPEED", "ACTIVE", 6),
    ], column_names=["alert_id", "change_id", "alert_type", "driver_id", "order_id",
                     "status", "changed_at", "reason", "ingest_version"],
        settings={"async_insert": 0})
    sync.insert("marts.dim_driver", [(1, "Driver old", None, None, 0, 1),
                                     (1, "Driver current", None, None, 0, 2)],
                column_names=["driver_id", "name", "status", "vehicle_type", "is_deleted", "version"])
    sync.insert("marts.dim_merchant", [(2, "Merchant", 0, 1)],
                column_names=["merchant_id", "name", "is_deleted", "version"])
    sync.insert("marts.dim_zone", [(3, "Zone", 0, 1)],
                column_names=["zone_id", "name", "is_deleted", "version"])


def scalar(bi, query):
    return bi.query(query).result_rows[0]


def verify_kpis(bi):
    row = scalar(bi, """SELECT orders, delivered, eligible_deliveries, on_time_deliveries,
        late_deliveries, on_time_rate, avg_delivery_minutes, cancelled, cancellation_rate,
        gross_amount_mad, net_amount_mad, known_gross_amount_orders, known_net_amount_orders,
        known_delivery_duration_orders, unknown_status_orders
        FROM marts.v_delivery_kpi""")
    check(row[:7] == (6, 3, 2, 1, 1, 0.5, 60.0), f"Delivery KPI mismatch: {row}")
    check(row[7] == 1 and isclose(row[8], 1 / 6), f"Cancellation mismatch: {row}")
    check(row[9:] == (Decimal("280"), Decimal("230"), 4, 3, 2, 1),
          f"Amount or coverage mismatch: {row}")
    check(scalar(bi, "SELECT count(), uniqExact(order_id) FROM marts.v_delivery_analytics")
          == (6, 6), "Delivery grain violated")
    check(scalar(bi, """SELECT is_on_time,is_late,created_date,delivered_date,driver_name
          FROM marts.v_delivery_analytics WHERE order_id=101""")
          == (1, 0, date(2026, 12, 20), date(2026, 12, 21), "Driver current"),
          "Exact promised time, UTC dates or current dimension wrong")
    check(scalar(bi, """SELECT driver_id,merchant_id,zone_id,driver_dim_id,merchant_dim_id,
          zone_dim_id,driver_name,merchant_name,zone_name
          FROM marts.v_delivery_analytics WHERE order_id=102""")
          == (999, 999, 999, 0, 0, 0, "UNKNOWN_DRIVER", "UNKNOWN_MERCHANT", "UNKNOWN_ZONE"),
          "Unknown references not resolved or original IDs lost")
    check(scalar(bi, """SELECT amount,delivery_minutes,is_eligible FROM marts.v_delivery_analytics
          WHERE order_id=105""") == (None, None, 0), "Legacy unknowns were imputed")
    check(bi.query("""SELECT zone_dim_id,count(),sum(is_late)
          FROM marts.v_delivery_analytics GROUP BY zone_dim_id ORDER BY zone_dim_id""").result_rows
          == [(0, 3, 1), (3, 3, 0)], "Geographic grouping lost/duplicated facts")
    check(scalar(bi, "SELECT count(),uniqExact(alert_id) FROM marts.v_alert_analytics")
          == (3, 3), "Alert episode grain violated")
    check(bi.query("SELECT alert_type,status,alert_episodes FROM marts.v_alert_kpi ORDER BY 1,2").result_rows
          == [("ANOMALOUS_SPEED", "ACTIVE", 1), ("DRIVER_INACTIVE", "ACTIVE", 1),
              ("DRIVER_INACTIVE", "RESOLVED", 1)], "Wrong alert episodes by type/status")
    check(scalar(bi, f"SELECT duration_seconds FROM marts.v_alert_analytics WHERE alert_id='{A}'")
          == (120.0,), "Wrong resolved episode duration")
    print(f"[PASS] KPI: {row}; 6 unique orders, 3 distinct alert episodes.", flush=True)


def verify_permissions(bi):
    for table in ("raw.order_events", "marts_staging.fact_deliveries"):
        try:
            bi.query(f"SELECT count() FROM {table}")
        except Exception as exc:
            check("497" in str(exc) or "ACCESS_DENIED" in str(exc)
                  or "Not enough privileges" in str(exc), f"Unexpected denial: {exc}")
        else:
            raise RuntimeError(f"BI could read {table}")


def main():
    check(os.environ.get("S6A01_ISOLATED") == "1"
          and os.environ.get("POSTGRES_DB") == "fleet_s6a01_kpi"
          and os.environ.get("CLICKHOUSE_HOST") == "clickhouse", "Disposable stack required")
    analytics, sync, bi = client("analytics"), client("sync"), client("bi")
    try:
        empty = scalar(bi, """SELECT orders,on_time_rate,cancellation_rate,avg_delivery_minutes,
                            gross_amount_mad,net_amount_mad FROM marts.v_delivery_kpi""")
        check(empty == (0, None, None, None, None, None), f"Empty KPI: {empty}")
        verify_permissions(bi)
        print("[PASS] Empty KPI returns NULL rates, durations, amounts; BI cannot read raw/staging.", flush=True)
        seed(analytics, sync)
        check(reload_dates(sync, AT.date()) > 0 and reload_dates(sync, AT.date()) == 0,
              "UTC calendar reload is not idempotent")
        check(bi.query("SELECT date FROM marts.dim_date WHERE date IN ('2026-12-20','2026-12-21') ORDER BY date").result_rows
              == [(date(2026, 12, 20),), (date(2026, 12, 21),)], "Calendar dates missing")
        for _ in range(2):
            check(rebuild_mart(sync, DELIVERIES) == 6, "Delivery rebuild count")
            check(rebuild_mart(sync, ALERTS) == 3, "Alert rebuild count")
            verify_kpis(bi)
        # Resolving a formerly unknown dimension never requires rewriting facts.
        sync.insert("marts.dim_driver", [(999, "New driver", None, None, 0, 3)],
                    column_names=["driver_id", "name", "status", "vehicle_type", "is_deleted", "version"])
        check(scalar(bi, """SELECT driver_id,driver_dim_id,driver_name
                            FROM marts.v_delivery_analytics WHERE order_id=102""")
              == (999, 999, "New driver"), "Late dimension not resolved")
        sync.insert("marts.dim_driver", [(999, "New driver", None, None, 1, 4)],
                    column_names=["driver_id", "name", "status", "vehicle_type", "is_deleted", "version"])
        check(scalar(bi, """SELECT driver_id,driver_dim_id,driver_name
                            FROM marts.v_delivery_analytics WHERE order_id=102""")
              == (999, 0, "UNKNOWN_DRIVER"), "Tombstone not respected")
        verify_kpis(bi)
        print("[PASS] Late dimension attached then tombstoned; facts and KPI unchanged.", flush=True)
        print("S6a.01 STAR SCHEMA & BUSINESS KPI ACCEPTANCE PASSED", flush=True)
    finally:
        for item in (analytics, sync, bi):
            item.close()


if __name__ == "__main__":
    main()
