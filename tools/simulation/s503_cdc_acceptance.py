"""S5.03: real scheduler metrics and heartbeat on isolated PostgreSQL/Kafka."""
from contextlib import closing
from pathlib import Path
import json
import os
import re
import subprocess
import time

import psycopg2

from s502_cdc_acceptance import (NAME, SLOT, TEST, PROD, query, rest, wait_for,
                                 connector_running, slot_active, create_order,
                                 wait_published, wait_count, snapshot, source)
from s502_contract import check_records, require

HEARTBEAT = "__debezium-heartbeat." + NAME
HEARTBEAT_TABLE_TOPIC = NAME + ".technical.cdc_heartbeat"
METRICS = ("cdc_connector_running", "cdc_slot_active", "cdc_lag_bytes", "cdc_wal_retained_bytes")
ROOT = Path(__file__).resolve().parents[2]


def compose(*args, enabled=None):
    project = os.environ["FLEET_S503_PROJECT"]
    require(re.fullmatch(r"fleet-s503-[0-9a-f]{12}", project), "Unsafe Docker project")
    env = os.environ.copy()
    if enabled is not None:
        env["CDC_MONITORING_ENABLED"] = enabled
    subprocess.run(["docker", "compose", "-p", project, "-f", "docker-compose.yml",
                    "--env-file", ".env.example", "--profile", "core", "--profile", "cdc",
                    *args], cwd=ROOT, env=env, check=True)


def latest(conn, name):
    rows = query(conn, """SELECT value, tags FROM technical.pipeline_metrics
        WHERE metric_name=%s ORDER BY measured_at DESC, metric_id DESC LIMIT 1""", (name,))
    return rows[0] if rows else (None, {})


def lsn(conn):
    rows = query(conn, """SELECT confirmed_flush_lsn::text FROM pg_replication_slots
        WHERE slot_name=%s AND database=current_database()""", (SLOT,))
    return rows[0][0] if rows else None


def advanced(conn, baseline):
    return query(conn, """SELECT confirmed_flush_lsn > %s::pg_lsn
        FROM pg_replication_slots WHERE slot_name=%s AND database=current_database()""",
                 (baseline, SLOT)) == [(True,)]


def workload(conn, rows):
    # Ordinary logged writes in the *same* database, not in Outbox/publication.
    query(conn, """INSERT INTO public.s503_wal_probe(payload)
        SELECT repeat(md5(random()::text), 8) FROM generate_series(1,%s)""", (rows,))


def alerted(conn, code, after):
    return bool(query(conn, """SELECT 1 FROM technical.pipeline_metrics
        WHERE metric_name='technical_alert' AND severity='ALERT'
          AND tags->>'code'=%s AND measured_at >= %s LIMIT 1""", (code, after)))


def metric_ok(conn):
    values = {name: latest(conn, name) for name in METRICS}
    if values["cdc_connector_running"][0] != 1 or values["cdc_slot_active"][0] != 1:
        return False
    for name in METRICS:
        value, tags = values[name]
        if value is None or tags.get("status") != "OK" or tags.get("slot") != SLOT:
            return False
    return all(values["cdc_lag_bytes"][1].get(k)
               for k in ("confirmed_flush_lsn", "restart_lsn", "current_wal_lsn"))


def run(conn):
    require(query(conn, "SELECT current_database()") == [("fleet_s503",)], "Wrong DB")
    print("=== 2. CDC DISABLED ===", flush=True)
    wait_for("disabled metrics", lambda: all(
        latest(conn, name)[0] is None and latest(conn, name)[1].get("status") == "UNAVAILABLE"
        for name in METRICS))
    require(not alerted(conn, "CDC_NOT_RUNNING", "2000-01-01"), "False outage when disabled")
    print("[PASS] Four unavailable metrics, no false outage.", flush=True)

    print("=== 3. CONNECTOR AND SCHEDULER ===", flush=True)
    historical = source(conn, cdc=False)
    wait_published(conn)
    check_records(wait_count(PROD, len(historical)), historical, cdc=False)
    require(not snapshot(TEST) and rest("/connectors") == [], "Unexpected pre-existing CDC")
    # Exercise idempotent provisioning before registering a connector or slot.
    compose("run", "--rm", "--no-deps", "-T", "cdc-init")
    require(query(conn, """SELECT schemaname, tablename FROM pg_publication_tables
        WHERE pubname='fleet_outbox_pub' ORDER BY schemaname, tablename""") ==
        [("public", "outbox_events"), ("technical", "cdc_heartbeat")], "Unexpected publication tables")
    require(query(conn, """SELECT pubinsert AND NOT pubupdate AND NOT pubdelete
        AND NOT pubtruncate AND NOT puballtables FROM pg_publication
        WHERE pubname='fleet_outbox_pub'""") == [(True,)], "Publication no longer INSERT-only")
    require(query(conn, """SELECT
        has_table_privilege('fleet_cdc','technical.cdc_heartbeat','SELECT')
        AND has_table_privilege('fleet_cdc','technical.cdc_heartbeat','INSERT')
        AND has_table_privilege('fleet_cdc','technical.cdc_heartbeat','DELETE')
        AND NOT has_table_privilege('fleet_cdc','technical.cdc_heartbeat','UPDATE,TRUNCATE')
        AND NOT has_table_privilege('fleet_cdc','technical.pipeline_metrics','SELECT,INSERT,UPDATE,DELETE')
        AND NOT has_table_privilege('fleet_cdc','public.outbox_events','INSERT,UPDATE,DELETE')
        AND NOT has_table_privilege('fleet_cdc','public.orders','SELECT')""") == [(True,)],
        "Unexpected CDC permissions")
    require(query(conn, "SELECT count(*) FROM pg_replication_slots") == [(0,)], "Unexpected slot")
    print("[PASS] Repeated provisioning; exactly Outbox + technical heartbeat, least privilege.", flush=True)
    cfg = json.loads((ROOT / "infrastructure/cdc/orders-test-connector.json").read_text())
    require(cfg["slot.name"] == SLOT and cfg["transforms.outbox.route.topic.replacement"] == TEST
            and cfg["table.include.list"] == "public.outbox_events,technical.cdc_heartbeat"
            and cfg["heartbeat.action.query"].startswith("WITH cleared AS (DELETE FROM technical.cdc_heartbeat)")
            and int(cfg["heartbeat.interval.ms"]) > 0, "Unexpected connector scope")
    rest(f"/connectors/{NAME}/config", "PUT", cfg)
    wait_for("connector RUNNING", connector_running)
    wait_for("slot active", lambda: slot_active(conn))
    compose("up", "-d", "--no-deps", "--force-recreate", "scheduled-jobs-core", enabled="true")
    wait_for("real scheduler metrics", lambda: metric_ok(conn))
    order = create_order(conn, 950301, "23.45")
    expected = source(conn, (order,), cdc=True)
    check_records(wait_count(TEST, 1), expected, cdc=True)
    wait_published(conn)
    check_records(wait_count(PROD, len(historical)+1), {**historical, **expected}, cdc=False)
    print("[PASS] Connector, task and slot measured; LSNs and WAL metrics recorded.", flush=True)

    print("=== 4. HEARTBEAT WITH IDLE OUTBOX ===", flush=True)
    query(conn, "CREATE TABLE public.s503_wal_probe (payload text NOT NULL)")
    # Settle the initial business offset before recording a new baseline.
    workload(conn, 1000)
    wait_for("first heartbeat", lambda: bool(snapshot(HEARTBEAT, 1)))
    wait_for("first technical table heartbeat", lambda: bool(snapshot(HEARTBEAT_TABLE_TOPIC, 1)))
    time.sleep(15)
    before = lsn(conn)
    require(before is not None, "Missing confirmed_flush_lsn")
    workload(conn, 1000)
    target = query(conn, "SELECT pg_current_wal_lsn()::text")[0][0]
    hb_before = max(r.offset for r in snapshot(HEARTBEAT, 1))
    table_before = max(r.offset for r in snapshot(HEARTBEAT_TABLE_TOPIC, 1))
    outbox_before = query(conn, "SELECT count(*) FROM outbox_events")
    # Generate multiple commits, then check advancement and new heartbeat records.
    deadline = time.monotonic()+120
    while time.monotonic() < deadline:
        workload(conn, 1000)
        time.sleep(3)
        if (advanced(conn, before) and advanced(conn, target)
                and any(r.offset > hb_before for r in snapshot(HEARTBEAT, 1))
                and any(r.offset > table_before for r in snapshot(HEARTBEAT_TABLE_TOPIC, 1))):
            break
    else:
        raise RuntimeError(f"Heartbeat condition failed: before={before}, target={target}, actual={lsn(conn)}, "
                           f"heartbeat_offset_before={hb_before}, table_offset_before={table_before}")
    require(query(conn, "SELECT count(*) FROM outbox_events") == outbox_before, "Outbox changed")
    check_records(snapshot(TEST), expected, cdc=True)
    require(query(conn, "SELECT count(*) FROM technical.cdc_heartbeat") == [(1,)],
            "Technical heartbeat table is not bounded to one row")
    raw = snapshot(HEARTBEAT_TABLE_TOPIC, 1)
    require(len(raw) >= 2, "Expected multiple technical inserts")
    for record in raw:
        require(record.value is not None, "Unexpected technical tombstone")
        body = json.loads(record.value)
        require(body.get("op") == "c" and body.get("after", {}).get("beat_at") is not None,
                "Non-INSERT or incorrectly routed heartbeat record")
    print(f"[PASS] confirmed_flush_lsn {before} -> {lsn(conn)} (target {target}); "
          "technical inserts only, bounded heartbeat row, business topic unchanged.", flush=True)

    print("=== 5. CONNECT OUTAGE AND WAL RETENTION ===", flush=True)
    fault_at = query(conn, "SELECT clock_timestamp()")[0][0]
    compose("stop", "kafka-connect")
    wait_for("slot inactive", lambda: query(conn, "SELECT active FROM pg_replication_slots WHERE slot_name=%s",
                                          (SLOT,)) == [(False,)])
    workload(conn, 40000)
    wait_for("connector metric down", lambda: latest(conn, "cdc_connector_running")[0] == 0)
    wait_for("slot inactive metric", lambda: latest(conn, "cdc_slot_active")[0] == 0)
    wait_for("WAL retention above test threshold",
             lambda: (latest(conn, "cdc_wal_retained_bytes")[0] or 0) > 1048576)
    wait_for("CDC_NOT_RUNNING alert", lambda: alerted(conn, "CDC_NOT_RUNNING", fault_at))
    wait_for("CDC_WAL_HIGH alert", lambda: alerted(conn, "CDC_WAL_HIGH", fault_at))
    print("[PASS] Actual Connect outage, inactive slot, retained WAL and both ALERTs.", flush=True)

    print("=== 6. RECOVERY ===", flush=True)
    stopped_at = lsn(conn)
    require(stopped_at is not None, "Slot missing during outage")
    recovery_target = query(conn, "SELECT pg_current_wal_lsn()::text")[0][0]
    compose("up", "-d", "--no-deps", "--wait", "--wait-timeout", "240", "kafka-connect")
    wait_for("Connect RUNNING again", connector_running, 180)
    wait_for("slot active again", lambda: slot_active(conn))
    wait_for("healthy scheduler metrics", lambda: metric_ok(conn))
    deadline = time.monotonic()+120
    while time.monotonic() < deadline:
        workload(conn, 1000)
        time.sleep(3)
        if advanced(conn, stopped_at) and advanced(conn, recovery_target):
            break
    else:
        raise RuntimeError("Slot did not advance after Connect recovery")
    require(query(conn, "SELECT count(*) FROM outbox_events") == outbox_before, "Outbox changed")
    check_records(snapshot(TEST), expected, cdc=True)
    check_records(snapshot(PROD), {**historical, **expected}, cdc=False)
    print("[PASS] Same slot resumed, LSN advanced and no extra business records.", flush=True)
    print("S5.03 CDC MONITORING & HEARTBEAT ACCEPTANCE PASSED", flush=True)


def main():
    require(os.environ.get("POSTGRES_DB") == "fleet_s503" and
            os.environ.get("POSTGRES_HOST") == "127.0.0.1" and
            os.environ["KAFKA_BOOTSTRAP_SERVERS"].startswith("127.0.0.1:") and
            os.environ["S502_CONNECT_URL"].startswith("http://127.0.0.1:") and
            re.fullmatch(r"fleet-s503-[0-9a-f]{12}", os.environ.get("FLEET_S503_PROJECT", "")),
            "Refusing non-isolated qualification")
    with closing(psycopg2.connect(host=os.environ["POSTGRES_HOST"], port=os.environ["POSTGRES_PORT"],
                                 dbname=os.environ["POSTGRES_DB"], user=os.environ["POSTGRES_USER"],
                                 password=os.environ["POSTGRES_PASSWORD"], connect_timeout=10,
                                 options="-c statement_timeout=15000")) as conn:
        conn.autocommit = True
        run(conn)


if __name__ == "__main__":
    main()
