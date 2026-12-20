"""Generate and reconcile a persistent, isolated seven-day demo via real pipelines."""
from contextlib import closing
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
import os
from pathlib import Path
import subprocess
import sys
import traceback

from kafka import KafkaAdminClient
from s502_cdc_acceptance import PROD, query, source, wait_for, snapshot
from s502_contract import require
from s504_cutover_acceptance import DLQS, ch_rows, watermark, connector_running
from s701_performance import setup, connect, observed, caught_up
from s702_demo_plan import historical_positions, recent_positions, daily_order_counts

ROOT = Path(__file__).resolve().parents[2]
DB = "fleet_demo_s702"
PROJECT = "fleet-s702-demo"
LABEL = "S702"
GPS = "gps-events"
for service in ("order-simulator", "gps-simulator"):
    sys.path.insert(0, str(ROOT / "services" / service / "src"))
from historical import create_references, plan_orders, write_order
from generator import GPSGenerator
from publisher import build_kafka_producer, publish_event


def guard():
    require(os.environ.get("POSTGRES_DB") == DB
            and os.environ.get("POSTGRES_HOST") == "127.0.0.1"
            and os.environ.get("FLEET_S702_PROJECT") == PROJECT
            and os.environ.get("KAFKA_BOOTSTRAP_SERVERS") == "127.0.0.1:29072"
            and os.environ.get("POSTGRES_PORT") == "25472"
            and os.environ.get("S502_CONNECT_URL") == "http://127.0.0.1:28072",
            "Only the dedicated loopback demo stack is allowed")


def runner(*args, capture=False, active=False):
    guard()
    cmd = ["docker", "compose", "-p", PROJECT, "-f", "docker-compose.yml"]
    if active:
        cmd += ["-f", "docker-compose.cdc-active.yml"]
    cmd += ["--env-file", ".env.example", "--env-file", ".fleet-demo/.env",
            "--profile", "core", "--profile", "cdc", "--profile", "analytics", "--profile", "bi", *args]
    result = subprocess.run(cmd, cwd=ROOT, check=True, capture_output=capture,
                            text=True, encoding="utf-8", errors="replace", timeout=600)
    return result.stdout.strip() if capture else None


def ch(sql):
    if "marts." in sql:
        raw = runner("exec", "-T", "clickhouse", "sh", "-c",
                     'exec clickhouse-client --user fleet_bi --password "$CLICKHOUSE_BI_PASSWORD" --query "$1"',
                     "sh", sql + " FORMAT JSONEachRow", capture=True)
        return [json.loads(line) for line in raw.splitlines() if line]
    return ch_rows(sql, compose_runner=runner)


def ids(rows):
    return {str(r[0]) for r in rows}


def ch_ids(table):
    return {r["event_id"] for r in ch(f"SELECT event_id FROM {table} FINAL")}


def generate(conn, count):
    # Seven complete UTC days; no future delivery transitions.
    end = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    start = end - timedelta(days=7)
    with conn.cursor() as cur:
        conn.autocommit = False
        try:
            merchants, zones, drivers = create_references(cur, LABEL, 12, start)
            conn.commit()
            order_ids = []
            for day, daily_count in enumerate(daily_order_counts(count, start)):
                day_start = start + timedelta(days=day)
                for plan in plan_orders(f"702:{day}", day_start, day_start+timedelta(days=1),
                                        daily_count, merchants, zones, drivers):
                    order_ids.append(write_order(cur, plan))
                    conn.commit()
                    if len(order_ids) % 250 == 0:
                        print(f"[SOURCE] {len(order_ids)}/{count} orders written", flush=True)
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.autocommit = True
    expected = source(conn, tuple(order_ids), cdc=True)
    gps = publish(historical_positions(GPSGenerator, "702", start, drivers))
    print(f"[PASS] {count} historical orders, {len(expected)} Outbox events, {len(gps)} GPS ACKs", flush=True)
    return start, end, order_ids, expected, gps


def publish(events):
    result = set()
    producer = build_kafka_producer()
    try:
        for event in events:
            publish_event(producer, event)
            require(event["event_id"] not in result, "Repeated source identity")
            result.add(event["event_id"])
    finally:
        producer.close(timeout=10)
    return result


def current_positions(conn):
    rows = query(conn, """SELECT p.driver_id,p.latitude,p.longitude
        FROM driver_positions_current p JOIN drivers d USING(driver_id)
        WHERE d.name LIKE %s ORDER BY p.driver_id""", ("SIM-S702-%",))
    require(len(rows) == 12, "Missing accepted driver positions")
    return rows


def refresh(conn):
    return publish(recent_positions(datetime.now(timezone.utc), current_positions(conn)))


def synthetic_source(conn, count):
    """Recover the complete historical plan without issuing new order writes."""
    rows = query(conn, "SELECT driver_id,created_at FROM drivers WHERE name LIKE %s ORDER BY driver_id",
                 ("SIM-S702-%",))
    require(len(rows) == 12, "Expected 12 demo drivers")
    start = rows[0][1].astimezone(timezone.utc)
    require(all(at == start for _, at in rows), "Demo driver creation dates differ")
    end = start + timedelta(days=7)
    order_ids = [r[0] for r in query(conn, """SELECT order_id FROM orders WHERE NOT legacy_order
        AND created_at >= %s AND created_at < %s ORDER BY order_id""", (start, end))]
    require(len(order_ids) == count, "Historical order count differs; refusing to reseed")
    orders = source(conn, tuple(order_ids), cdc=True)
    all_orders = source(conn, cdc=False)
    require(set(orders) <= set(all_orders) and len(all_orders) == len(orders)+13,
            "Unexpected additional Outbox identities")
    gps = {e["event_id"] for e in historical_positions(GPSGenerator, "702", start,
                                                       [r[0] for r in rows])}
    require(len(gps) == 2016, "Historical GPS plan incomplete")
    print(f"[PASS] recovered {count} orders, {len(orders)} Outbox events, {len(gps)} planned GPS identities",
          flush=True)
    return start, end, order_ids, set(all_orders), gps


def complete_faults(conn, admin, order_records, historical_gps):
    # Persist planned payloads prior to any ACK so a further resume preserves IDs.
    path = ROOT / ".fleet-demo" / "fault-plan.json"
    wait_for("historical consumers drain", lambda: caught_up(
        observed(admin), order_records, len(historical_gps)), timeout=1800)
    seen = ch_ids("raw.gps_events")
    require(historical_gps <= seen, "Historical GPS identity missing")
    if path.exists():
        plan = json.loads(path.read_text(encoding="utf-8"))
    else:
        require(seen == historical_gps, "Unexpected GPS events before first controlled burst")
        now = datetime.now(timezone.utc)
        plan = [dict(e, produced_at=now.isoformat())
                for e in recent_positions(now, current_positions(conn), faults=True)]
        require(len(plan) == 60, "Unexpected fault plan length")
        temp = path.with_suffix(".tmp")
        temp.write_text(json.dumps(plan, indent=2), encoding="utf-8")
        temp.replace(path)
    expected = historical_gps | {e["event_id"] for e in plan}
    require(len(expected) == len(historical_gps)+60 and seen <= expected,
            "GPS plan mismatch; refusing unexpected publication")
    missing = [event for event in plan if event["event_id"] not in seen]
    if missing:
        publish(missing)
    wait_for("recent GPS drain", lambda: caught_up(
        observed(admin), order_records, len(expected)), timeout=300)
    return expected


def verify_gps(expected):
    require(ch_ids("raw.gps_events") == expected, "GPS raw identities differ")


def reconcile(conn, orders, gps):
    require(ids(query(conn, "SELECT event_id FROM order_status_history")) == orders,
            "PostgreSQL order identities differ")
    accepted = ids(query(conn, "SELECT event_id FROM driver_positions WHERE schema_version=2"))
    quarantine = ids(query(conn, "SELECT event_id FROM invalid_events WHERE topic='gps-events' AND reason='GPS_JUMP'"))
    require(accepted.isdisjoint(quarantine) and accepted | quarantine == gps, "GPS PostgreSQL identities differ")
    require(query(conn, "SELECT count(*) FROM invalid_events WHERE reason <> 'GPS_JUMP'") == [(0,)],
            "Unexpected quarantine")
    require(ch_ids("raw.order_events") == orders, "Order raw identities differ")
    verify_gps(gps)
    require(not any(snapshot(topic) for topic in DLQS), "Unexpected DLQ")
    print(f"[PASS] PostgreSQL/ClickHouse identities match; {len(accepted)} GPS accepted, {len(quarantine)} GPS_JUMP", flush=True)
    return len(accepted), len(quarantine)


def delivery_fact_check(conn, selected):
    src = {str(i): (status, amount) for i, status, amount in
           query(conn, "SELECT order_id,status,amount FROM orders WHERE order_id=ANY(%s)", (selected,))}
    fact_rows = ch("SELECT order_id,status,amount FROM marts.v_delivery_analytics")
    actual = {str(r["order_id"]): (r["status"], Decimal(str(r["amount"])))
              for r in fact_rows if str(r["order_id"]) in src and r["amount"] is not None}
    return len(fact_rows) == query(conn, "SELECT count(*) FROM orders")[0][0] and actual == src


def full_gps():
    # Avoid racing a scheduled GPS job while executing the explicit full rebuild.
    runner("stop", "scheduled-jobs-analytics", active=True)
    try:
        runner("run", "--rm", "--no-deps", "-T", "scheduled-jobs-analytics",
               "python", "main.py", "--rebuild-gps-all", active=True)
    finally:
        runner("up", "-d", "--no-deps", "scheduled-jobs-analytics", active=True)


def main():
    guard()
    mode = sys.argv[1]
    require(mode in ("new", "resume", "refresh"), "Unknown demo action")
    with closing(connect()) as conn, closing(KafkaAdminClient(
            bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"], request_timeout_ms=10000)) as admin:
        require(query(conn, "SELECT current_database()") == [(DB,)], "Wrong database")
        if mode == "refresh":
            wait_for("CDC connector running", connector_running, timeout=120)
            before = len(ch_ids("raw.gps_events"))
            expected = refresh(conn)
            wait_for("recent GPS raw", lambda: expected <= ch_ids("raw.gps_events"), timeout=180)
            wait_for("recent GPS facts", lambda: expected <= {r["event_id"] for r in ch(
                "SELECT event_id FROM marts.v_gps_analytics")}, timeout=180)
            print(f"[PASS] {len(expected)} new GPS updates (previous raw={before})")
            return
        count = int(sys.argv[2])
        require(500 <= count <= 3000, "Use 500-3000 demo orders")
        if mode == "new":
            warm, warm_records = setup(conn, admin, expected_db=DB, runner=runner)
            start, end, order_ids, orders, gps = generate(conn, count)
            expected_orders = set(warm) | set(orders)
            order_records = warm_records + len(orders)
        else:
            wait_for("CDC connector running", connector_running, timeout=120)
            require("db-producer" not in runner("ps", "--status", "running", "--services",
                                                active=True, capture=True).splitlines(),
                    "Legacy publisher running; cannot resume")
            start, end, order_ids, expected_orders, gps = synthetic_source(conn, count)
            # The qualified warm-up has precisely one physical overlap record.
            order_records = len(expected_orders) + 1
        watermark(conn)
        gps = complete_faults(conn, admin, order_records, gps)
        accepted, quarantine = reconcile(conn, expected_orders, gps)
        require(quarantine > 0, "Expected demo GPS jump quarantine")
        wait_for("delivery mart exact synthetic status and amount", lambda: delivery_fact_check(conn, order_ids), timeout=300)
        full_gps()
        require({r["event_id"] for r in ch("SELECT event_id FROM marts.v_gps_analytics")} == gps,
                "Full GPS mart identity mismatch")
        flags = {r["dq_flag_value"]: r["flagged_events"] for r in ch(
            "SELECT dq_flag_value, flagged_events FROM marts.v_gps_quality_kpi")}
        require({"ANOMALOUS_SPEED", "LATE_EVENT", "GPS_JUMP"} <= set(flags), "Expected GPS flags missing")
        kpi = ch("SELECT * FROM marts.v_delivery_kpi")[0]
        require(int(kpi["orders"]) >= count and int(kpi["delivered"]) > 0 and int(kpi["late_deliveries"]) > 0,
                "Delivery KPIs missing")
        report = {"start_utc": start.isoformat(), "end_utc": end.isoformat(),
                  "synthetic_orders": count, "synthetic_drivers": 12,
                  "daily_planned_orders": daily_order_counts(count, start),
                  "source_order_event_ids": len(expected_orders), "source_gps_ids": len(gps),
                  "gps_accepted": accepted, "gps_jump_quarantined": quarantine,
                  "gps_flags": flags, "delivery_kpi": kpi,
                  "final_lag": observed(admin)}
        destination = ROOT / ".fleet-demo" / "report.json"
        destination.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8", newline="\n")
        print(json.dumps(report, indent=2), flush=True)
        print("S7.02 DEMO PIPELINE PASSED", flush=True)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        # Do not print connection strings or credentials.
        print(f"Demo failed: {type(exc).__name__}: {str(exc) if isinstance(exc, (AssertionError, RuntimeError)) else 'inspect local service state'}",
              file=sys.stderr)
        for frame in traceback.extract_tb(exc.__traceback__):
            print(f"  {Path(frame.filename).name}:{frame.lineno} ({frame.name})", file=sys.stderr)
        raise SystemExit(1)
