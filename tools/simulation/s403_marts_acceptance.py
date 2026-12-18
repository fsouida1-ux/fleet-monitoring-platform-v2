"""Real ClickHouse test: stable grains, permissions and atomic staging."""
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import os
from uuid import UUID

import clickhouse_connect

from delivery_shared.publish_marts import ALERTS, DELIVERIES, MartValidationError, rebuild_mart

AT = datetime(2026, 12, 18, 10, tzinfo=timezone.utc)
A = UUID("00000403-0000-4000-8000-000000000001")
B = UUID("00000403-0000-4000-8000-000000000002")
C = UUID("00000403-0000-4000-8000-000000000003")


def check(condition, reason):
    if not condition:
        raise RuntimeError(reason)


def ch(role):
    return clickhouse_connect.get_client(
        host="clickhouse", username=f"fleet_{role}",
        password=os.environ[f"CLICKHOUSE_{role.upper()}_PASSWORD"],
        connect_timeout=5, send_receive_timeout=15, query_retries=0)


def order(order_id, event_id, seq, seconds, status, *, legacy=False, version=1):
    at = AT + timedelta(seconds=seconds)
    return (order_id, event_id, seq, 1 if legacy else 2, legacy, status,
            None if legacy else Decimal("100.00"), None if legacy else "MAD",
            None if legacy else AT, at, at, version)


def orders(client, rows):
    client.insert("raw.order_events", rows,
                  column_names=["order_id", "event_id", "event_seq", "schema_version",
                                "legacy_order", "status", "amount", "currency", "created_at",
                                "event_time", "received_at", "ingest_version"],
                  settings={"async_insert": 0})


def alert(aid, cid, status, seconds, version=1):
    return (aid, cid, "ANOMALOUS_SPEED", 1, None, status,
            AT + timedelta(seconds=seconds), status, version)


def alerts(client, rows):
    client.insert("raw.alert_events", rows,
                  column_names=["alert_id", "change_id", "alert_type", "driver_id",
                                "order_id", "status", "changed_at", "reason", "ingest_version"],
                  settings={"async_insert": 0})


def denial(client, query):
    try:
        client.query(query)
    except Exception as exc:
        check("497" in str(exc) or "ACCESS_DENIED" in str(exc)
              or "Not enough privileges" in str(exc), "Unexpected denial reason")
        return
    raise RuntimeError("BI could read a private staging table")


def delivery_snapshot(reader):
    return reader.query("""SELECT order_id,event_id,event_seq,selection_basis,status,amount,currency
        FROM marts.fact_deliveries ORDER BY order_id""").result_rows


def alert_snapshot(reader):
    return reader.query("""SELECT alert_id,status,duration_seconds,last_change_id
        FROM marts.fact_alerts ORDER BY alert_id""").result_rows


def rejected(client, spec):
    try:
        rebuild_mart(client, spec)
    except MartValidationError:
        return
    raise RuntimeError("Invalid staging was published")


def main():
    check(os.environ.get("S403_ISOLATED") == "1"
          and os.environ.get("CLICKHOUSE_HOST") == "clickhouse"
          and os.environ.get("POSTGRES_DB") == "fleet_s403_marts", "Disposable stack required")
    analytics, sync, bi = ch("analytics"), ch("sync"), ch("bi")
    try:
        for name in ("fact_deliveries", "fact_alerts", "fact_gps"):
            check(bi.query(f"SELECT count() FROM marts.{name}").result_rows == [(0,)], "Marts must start empty")
        denial(bi, "SELECT count() FROM marts_staging.fact_deliveries")
        denial(bi, "SELECT count() FROM marts_staging.fact_alerts")
        orders(analytics, [
            order(101, "s403-101-1", 1, 0, "CREATED"),
            order(101, "s403-101-2", 2, 2, "ASSIGNED"),
            order(101, "s403-101-2", 2, 2, "ASSIGNED", version=2),
            order(102, "s403-102-a", None, 1, "CREATED", legacy=True),
            order(102, "s403-102-b", None, 3, "ASSIGNED", legacy=True),
            order(103, "s403-103-seq", 1, 4, "CREATED", legacy=True),
            order(103, "s403-103-legacy", None, 5, "ASSIGNED", legacy=True),
        ])
        alerts(sync, [alert(A, 1, "ACTIVE", 0), alert(A, 2, "RESOLVED", 30),
                      alert(A, 2, "RESOLVED", 30, version=2), alert(B, 3, "ACTIVE", 10)])
        expected_deliveries = [
            (101, "s403-101-2", 2, "SEQUENCE", "ASSIGNED", Decimal("100"), "MAD"),
            (102, "s403-102-b", None, "EVENT_TIME_FALLBACK", "ASSIGNED", None, None),
            (103, "s403-103-seq", 1, "SEQUENCE", "CREATED", None, None),
        ]
        expected_alerts = [(A, "RESOLVED", 30.0, 2), (B, "ACTIVE", None, 3)]
        # Two cycles prove old generations can be replaced without accumulation.
        for _ in range(2):
            check(rebuild_mart(sync, DELIVERIES) == 3 and rebuild_mart(sync, ALERTS) == 2,
                  "Wrong staged row counts")
            check(delivery_snapshot(bi) == expected_deliveries, "Wrong latest order selection")
            check(alert_snapshot(bi) == expected_alerts, "Wrong alert episode reconstruction")
        print("PASS: 3 deliveries, 2 alert episodes; duplicate replay, V1 fallback, sequence precedence", flush=True)

        # Published generation must be unchanged until a successful new exchange.
        orders(analytics, [order(101, "s403-101-3", 3, 8, "DELIVERED")])
        check(delivery_snapshot(bi) == expected_deliveries, "Raw write changed published generation")
        check(rebuild_mart(sync, DELIVERIES) == 3, "Expected full rebuild")
        expected_deliveries[0] = (101, "s403-101-3", 3, "SEQUENCE", "DELIVERED", Decimal("100"), "MAD")
        check(delivery_snapshot(bi) == expected_deliveries, "Exchange did not publish new generation")
        print("PASS: new raw data only visible in published mart after successful exchange", flush=True)

        # Synthetic invalid rows bypass producer validation intentionally in the test only.
        # Same latest sequence with two distinct IDs must fail rather than choose arbitrarily.
        orders(analytics, [order(101, "s403-101-conflict", 3, 9, "CANCELLED")])
        alerts(sync, [alert(C, 4, "RESOLVED", 40)])
        rejected(sync, DELIVERIES)
        rejected(sync, ALERTS)
        check(delivery_snapshot(bi) == expected_deliveries, "Failed delivery stage changed published rows")
        check(alert_snapshot(bi) == expected_alerts, "Failed alert stage changed published rows")
        check(bi.query("SELECT count() FROM marts.fact_gps").result_rows == [(0,)],
              "GPS computation must remain deferred to S6a")
        denial(bi, "SELECT count() FROM marts_staging.fact_deliveries")
        denial(bi, "SELECT count() FROM marts_staging.fact_alerts")
        print("PASS: invalid staging rejected; previous published tables preserved; BI cannot read staging", flush=True)
        print("S4.03 MARTS ACCEPTANCE PASSED", flush=True)
    finally:
        for client in (analytics, sync, bi):
            client.close()


if __name__ == "__main__":
    main()
