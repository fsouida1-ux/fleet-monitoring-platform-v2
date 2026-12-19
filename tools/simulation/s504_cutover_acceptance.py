"""S5.04: overlapping real publishers, both real consumer groups, rollback/re-cutover."""
from contextlib import closing
from pathlib import Path
import json
import os
import re
import subprocess
import time

import psycopg2
from kafka import KafkaConsumer, TopicPartition

from s502_cdc_acceptance import (PROD, query, rest, wait_for, create_order,
                                 wait_published, snapshot, source)
from s502_contract import require, same_json, parse_payload
from s504_contract import classify_records, require_publishers, copies

ROOT = Path(__file__).resolve().parents[2]
NAME = "fleet-orders-cdc-prod"
SLOT = "fleet_outbox"
HB_TOPIC = "__debezium-heartbeat." + NAME
TABLE_TOPIC = NAME + ".technical.cdc_heartbeat"
GROUPS = ("delivery-processing-group", "delivery-analytics-group")
DLQS = ("orders-events-dlq-ops", "orders-events-dlq-analytics",
        "gps-events-dlq-ops", "gps-events-dlq-analytics")


def guard():
    require(os.environ.get("POSTGRES_DB") == "fleet_s504"
            and os.environ.get("POSTGRES_HOST") == "127.0.0.1"
            and os.environ["KAFKA_BOOTSTRAP_SERVERS"].startswith("127.0.0.1:")
            and os.environ["S502_CONNECT_URL"].startswith("http://127.0.0.1:")
            and re.fullmatch(r"fleet-s504-[0-9a-f]{12}", os.environ.get("FLEET_S504_PROJECT", "")),
            "Disposable S5.04 project required")


def compose(*args, active=False, capture=False):
    guard()
    cmd = ["docker", "compose", "-p", os.environ["FLEET_S504_PROJECT"], "-f", "docker-compose.yml"]
    if active:
        cmd += ["-f", "docker-compose.cdc-active.yml"]
    cmd += ["--env-file", ".env.example", "--profile", "core", "--profile", "cdc",
            "--profile", "analytics", *args]
    result = subprocess.run(cmd, cwd=ROOT, check=True, capture_output=capture,
                            text=True, encoding="utf-8", errors="replace")
    return result.stdout if capture else None


def service_running(name):
    return name in compose("ps", "--status", "running", "--services", capture=True).splitlines()


def connector_running():
    status = rest(f"/connectors/{NAME}/status")
    tasks = status.get("tasks", [])
    require(all(part.get("state") != "FAILED" for part in [status.get("connector", {}), *tasks]),
            "Production candidate connector or task FAILED")
    return status.get("connector", {}).get("state") == "RUNNING" and         len(tasks) == 1 and tasks[0].get("state") == "RUNNING"


def slot(conn):
    rows = query(conn, """SELECT active, confirmed_flush_lsn::text, restart_lsn::text,
        pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint
        FROM pg_replication_slots WHERE slot_name=%s AND database=current_database()
          AND plugin='pgoutput'""", (SLOT,))
    require(len(rows) == 1, "Production candidate slot missing")
    return rows[0]


def watermark(conn):
    target = query(conn, "SELECT pg_current_wal_lsn()::text")[0][0]
    wait_for("confirmed_flush_lsn covers committed cutover watermark", lambda:
             query(conn, """SELECT active AND confirmed_flush_lsn >= %s::pg_lsn
                 FROM pg_replication_slots WHERE slot_name=%s""", (target, SLOT)) == [(True,)],
             timeout=120)
    require(connector_running(), "Connector not healthy at watermark")
    active, confirmed, restart, lag = slot(conn)
    require(active and confirmed and restart and lag is not None and lag >= 0, "Unknown slot state")
    print(f"[PASS] WAL confirmed={confirmed}, target={target}, restart={restart}, lag_bytes={lag}",
          flush=True)


def batch(conn, base):
    """Two new orders, seven events, actual business triggers (five + two)."""
    driver = query(conn, "SELECT min(driver_id) FROM drivers")[0][0]
    delivery = create_order(conn, base, "150.25")
    query(conn, "UPDATE orders SET status='ASSIGNED',driver_id=%s WHERE order_id=%s", (driver, delivery))
    for state in ("PICKED_UP", "IN_TRANSIT", "DELIVERED"):
        query(conn, "UPDATE orders SET status=%s WHERE order_id=%s", (state, delivery))
    cancelled = create_order(conn, base+1, "20.10")
    query(conn, """UPDATE orders SET status='CANCELLED',cancellation_reason='CUSTOMER_REQUEST'
        WHERE order_id=%s""", (cancelled,))
    expected = source(conn, (delivery, cancelled), cdc=True)
    require(len(expected) == 7, "Unexpected fixture size")
    return expected


def observe(conn, identities, *, legacy=None, cdc=None):
    """Wait for required copies, fail immediately for forbidden copies or corruption."""
    expected = source(conn, cdc=False)

    def ready():
        records = snapshot(PROD)
        counts = classify_records(records, expected, complete=False)
        for name, wanted in (("legacy", legacy), ("cdc", cdc)):
            if wanted is False:
                require(all(not counts.get(eid, {}).get(name) for eid in identities),
                        f"Unexpected {name} copy")
            if wanted is True and not all(counts.get(eid, {}).get(name) for eid in identities):
                return False
        return records, counts

    return wait_for("publisher copies", ready, timeout=180)


def drain_consumers():
    tps = [TopicPartition(PROD, n) for n in range(3)]
    settings = {"bootstrap_servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
                "enable_auto_commit": False, "request_timeout_ms": 20000}
    with closing(KafkaConsumer(group_id=None, **settings)) as scan:
        end = scan.end_offsets(tps)
    for group in GROUPS:
        with closing(KafkaConsumer(group_id=group, **settings)) as scan:
            def drained():
                actual = {tp: scan.committed(tp, timeout_ms=5000) or 0 for tp in tps}
                require(all(actual[tp] <= end[tp] for tp in tps), "Offset beyond end")
                return actual == end
            wait_for(f"{group} committed through {end}", drained, timeout=180)
    print(f"[PASS] Both consumer groups committed to {end}", flush=True)


def ch_rows(sql, compose_runner=compose):
    # SQL is a static test query. Password expansion happens inside the container.
    raw = compose_runner("exec", "-T", "clickhouse", "sh", "-c",
                  'exec clickhouse-client --user fleet_analytics --password "$CLICKHOUSE_ANALYTICS_PASSWORD" --query "$1"',
                  "sh", sql + " FORMAT JSONEachRow", capture=True)
    return [json.loads(line) for line in raw.splitlines() if line.strip()]


def reconcile(conn, compose_runner=compose):
    drain_consumers()
    expected = source(conn, cdc=False)
    records = snapshot(PROD)
    counts = classify_records(records, expected)
    require(not any(snapshot(t) for t in DLQS), "Unexpected DLQ record")
    require(query(conn, "SELECT count(*) FROM invalid_events") == [(0,)], "Unexpected quarantine")
    history = query(conn, "SELECT event_id,order_id,event_seq,status FROM order_status_history")
    processed = query(conn, "SELECT event_id FROM processed_events WHERE consumer_group=%s", (GROUPS[0],))
    require(len(history) == len(expected) and {r[0] for r in history} == set(expected),
            "PostgreSQL history identities not exactly once")
    require(len(processed) == len(expected) and {r[0] for r in processed} == set(expected),
            "Operational dedup identities not exactly once")
    for eid, oid, seq, status in history:
        body = expected[eid][2]
        if "schema_version" in body:
            require((oid, seq, status) == (body["order_id"], body["event_seq"], body["status"]),
                    "Operational history content mismatch")
    require(query(conn, """SELECT count(*) FROM (SELECT order_id FROM order_status_history
        GROUP BY order_id HAVING min(event_seq)<>1 OR max(event_seq)<>count(*)) g""") == [(0,)],
        "Gap in order history")
    require(query(conn, """SELECT count(*) FROM orders o WHERE o.event_seq IS DISTINCT FROM
        (SELECT max(h.event_seq) FROM order_status_history h WHERE h.order_id=o.order_id)""") == [(0,)],
        "History not caught up to source")
    logical = ch_rows("SELECT event_id,source_topic,source_partition,source_offset,raw_payload FROM raw.order_events FINAL", compose_runner)
    require(len(logical) == len(expected) and {r["event_id"] for r in logical} == set(expected),
            "ClickHouse logical identities mismatch")
    by_offset = {(r.partition, r.offset): r for r in records}
    for row in logical:
        rec = by_offset.get((int(row["source_partition"]), int(row["source_offset"])))
        require(rec is not None and row["source_topic"] == PROD
                and parse_payload(rec.value)["event_id"] == row["event_id"]
                and same_json(parse_payload(row["raw_payload"]), expected[row["event_id"]][2]),
                "ClickHouse raw provenance/payload mismatch")
    physical = int(ch_rows("SELECT count() AS n FROM raw.order_events", compose_runner)[0]["n"])
    require(physical >= len(logical), "ClickHouse physical count below logical count")
    print(f"[PASS] source={len(expected)} Kafka={len(records)} PG={len(history)} "
          f"CH_logical={len(logical)} CH_physical={physical} "
          f"transport_duplicates={len(records)-len(expected)} missing=0 DLQ=0", flush=True)
    return counts


def start_cdc_only():
    # No writer is started by this transition. The override removes the legacy
    # replica and persists the desired scale for subsequent CDC-mode Compose up.
    compose("stop", "db-producer")
    compose("up", "-d", "--no-deps", "db-producer", active=True)
    require(not service_running("db-producer"), "Legacy publisher still running")
    compose("up", "-d", "--build", "--no-deps", "scheduled-jobs-core", active=True)


def wait_monitor(conn):
    def observed():
        rows = query(conn, """SELECT value,tags FROM technical.pipeline_metrics
          WHERE metric_name='cdc_connector_running' ORDER BY measured_at DESC,metric_id DESC LIMIT 1""")
        return rows and rows[0][0] == 1 and rows[0][1].get("connector") == NAME and rows[0][1].get("slot") == SLOT
    wait_for("production-target scheduler metrics", observed, timeout=120)


def run(conn):
    require(query(conn, "SELECT current_database()") == [("fleet_s504",)], "Wrong database")
    print("=== 2. BASELINE LEGACY PUBLISHER ===", flush=True)
    historical = source(conn, cdc=False)
    require(len(historical) == 12, "Unexpected V1 fixture")
    wait_published(conn)
    require(rest("/connectors") == [] and query(conn, "SELECT count(*) FROM pg_replication_slots") == [(0,)],
            "Expected fresh connector state and no slots")
    baseline = batch(conn, 950400)
    wait_published(conn)
    observe(conn, {**historical, **baseline}, legacy=True, cdc=False)
    counts = reconcile(conn)
    require(copies(counts) == len(counts), "Old events duplicated before cutover")
    print("[PASS] Existing records published through legacy only; fresh CDC state.", flush=True)

    print("=== 3. NEW PRODUCTION CONNECTOR + REAL OVERLAP ===", flush=True)
    cfg = json.loads((ROOT / "infrastructure/cdc/orders-prod-connector.json").read_text())
    require(cfg["name"] == NAME and cfg["slot.name"] == SLOT and cfg["topic.prefix"] == NAME
            and cfg["snapshot.mode"] == "no_data" and cfg["slot.drop.on.stop"] == "false"
            and cfg["transforms.outbox.route.topic.replacement"] == PROD
            and cfg["database.password"] == "${fleetenv:CDC_POSTGRES_PASSWORD}", "Unsafe production config")
    rest(f"/connectors/{NAME}/config", "PUT", cfg)
    wait_for("production connector and task RUNNING", connector_running)
    wait_for("production slot active", lambda: query(conn, "SELECT active FROM pg_replication_slots WHERE slot_name=%s", (SLOT,)) == [(True,)])
    wait_for("technical heartbeat", lambda: bool(snapshot(TABLE_TOPIC, 1)))
    require(service_running("db-producer"), "Legacy stopped before proof")
    overlap = batch(conn, 950410)
    wait_published(conn)
    observe(conn, overlap, legacy=True, cdc=True)
    watermark(conn)
    counts = reconcile(conn)
    require_publishers(counts, historical, legacy=True, cdc=False)
    require_publishers(counts, baseline, legacy=True, cdc=False)
    require_publishers(counts, overlap, legacy=True, cdc=True)
    print("[PASS] All overlap identities seen from BOTH publishers; V1/baseline not republished by CDC.", flush=True)

    print("=== 4. SOLE CDC PUBLISHER ===", flush=True)
    start_cdc_only()
    wait_monitor(conn)
    cdc_only = batch(conn, 950420)
    observe(conn, cdc_only, legacy=False, cdc=True)
    watermark(conn)
    counts = reconcile(conn)
    require_publishers(counts, cdc_only, legacy=False, cdc=True)
    require(query(conn, "SELECT count(*) FROM outbox_events WHERE NOT published") == [(len(cdc_only),)],
            "CDC-only events must remain pending for legacy rollback")
    print("[PASS] CDC alone, legacy stopped/scale=0, rollback flags preserved.", flush=True)

    print("=== 5. REAL OUTAGE AND ROLLBACK ===", flush=True)
    compose("stop", "kafka-connect", active=True)
    wait_for("same slot inactive", lambda: slot(conn)[0] is False)
    require(not service_running("db-producer"), "Unexpected legacy start before rollback")
    during_outage = batch(conn, 950430)
    counts = classify_records(snapshot(PROD), source(conn, cdc=False), complete=False)
    require_publishers(counts, during_outage, legacy=False, cdc=False)
    # Start legacy only after Connect has stopped; no slot/offset reset.
    compose("up", "-d", "--no-deps", "db-producer")
    compose("up", "-d", "--no-deps", "--force-recreate", "scheduled-jobs-core")
    require(service_running("db-producer"), "Legacy not restarted")
    wait_published(conn)
    observe(conn, during_outage, legacy=True, cdc=False)
    observe(conn, cdc_only, legacy=True, cdc=True)
    counts = reconcile(conn)
    require_publishers(counts, historical, legacy=True, cdc=False)
    require_publishers(counts, during_outage, legacy=True, cdc=False)
    print("[PASS] Rollback recovered outage writes; CDC-only rows replayed with identical IDs and no double effects.", flush=True)

    print("=== 6. RE-CUTOVER USING SAME PRODUCTION SLOT ===", flush=True)
    compose("up", "-d", "--no-deps", "--wait", "--wait-timeout", "240", "kafka-connect")
    wait_for("connector RUNNING again", connector_running, timeout=180)
    wait_for("same slot active", lambda: slot(conn)[0])
    observe(conn, during_outage, legacy=True, cdc=True)
    repeat_overlap = batch(conn, 950440)
    wait_published(conn)
    observe(conn, repeat_overlap, legacy=True, cdc=True)
    watermark(conn)
    counts = reconcile(conn)
    require_publishers(counts, during_outage, legacy=True, cdc=True)
    require_publishers(counts, repeat_overlap, legacy=True, cdc=True)
    start_cdc_only()
    final = batch(conn, 950450)
    observe(conn, final, legacy=False, cdc=True)
    watermark(conn)
    counts = reconcile(conn)
    require_publishers(counts, final, legacy=False, cdc=True)
    require_publishers(counts, historical, legacy=True, cdc=False)
    require_publishers(counts, baseline, legacy=True, cdc=False)
    require(all(counts[eid]["legacy"] == 1 for eid in {**historical, **baseline}),
            "Previously published baseline was replayed by the legacy producer")
    require(query(conn, "SELECT count(*) FROM pg_replication_slots") == [(1,)],
            "Unexpected extra slot")
    require(not service_running("db-producer") and slot(conn)[0], "Invalid final CDC-only state")
    print("[PASS] Re-cutover qualified; same slot, no loss/duplicate business effects.", flush=True)
    print("S5.04 CDC CUTOVER & ROLLBACK ACCEPTANCE PASSED", flush=True)


def main():
    guard()
    with closing(psycopg2.connect(host=os.environ["POSTGRES_HOST"], port=os.environ["POSTGRES_PORT"],
                                 dbname=os.environ["POSTGRES_DB"], user=os.environ["POSTGRES_USER"],
                                 password=os.environ["POSTGRES_PASSWORD"], connect_timeout=10,
                                 options="-c statement_timeout=15000")) as conn:
        conn.autocommit = True
        run(conn)


if __name__ == "__main__":
    main()
