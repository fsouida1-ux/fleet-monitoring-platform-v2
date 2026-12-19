"""Minimal S5.05: actual CDC source, twelve consumer crash barriers and Connect SIGKILL."""
from contextlib import closing
from pathlib import Path
import json
import os
import re
import subprocess
import uuid

import psycopg2
from kafka import KafkaConsumer, TopicPartition

from s502_cdc_acceptance import PROD, query, rest, wait_for, create_order, wait_published, snapshot, source
from s502_contract import require, check_records, parse_payload, same_json
from s504_contract import classify_records, require_publishers
from s504_cutover_acceptance import (
    NAME, SLOT, TABLE_TOPIC, GROUPS, connector_running, slot, watermark, drain_consumers,
    reconcile, ch_rows,
)

ROOT = Path(__file__).resolve().parents[2]
CAMPAIGN = 1000
BASE = 5050000


def guard():
    require(os.environ.get("POSTGRES_DB") == "fleet_s505"
            and os.environ.get("POSTGRES_HOST") == "127.0.0.1"
            and os.environ["KAFKA_BOOTSTRAP_SERVERS"].startswith("127.0.0.1:")
            and os.environ["S502_CONNECT_URL"].startswith("http://127.0.0.1:")
            and re.fullmatch(r"fleet-s505-[0-9a-f]{12}", os.environ.get("FLEET_S505_PROJECT", "")),
            "Disposable S5.05 project required")


def compose(*args, capture=False, active=False, probe=None, env=None):
    guard()
    cmd = ["docker", "compose", "-p", os.environ["FLEET_S505_PROJECT"], "-f", "docker-compose.yml",
           "-f", "tools/simulation/s505-compose.override.yml"]
    if active:
        cmd += ["-f", "docker-compose.cdc-active.yml"]
    if probe:
        filename = {"processing-consumer": "s306-compose.override.yml",
                    "analytics-consumer": "s405-crash.compose.override.yml"}[probe]
        cmd += ["-f", "tools/simulation/" + filename]
    cmd += ["--env-file", ".env.example", "--profile", "core", "--profile", "cdc",
            "--profile", "analytics", *args]
    result = subprocess.run(cmd, cwd=ROOT, env={**os.environ, **(env or {})}, check=True,
                            capture_output=capture, text=True, encoding="utf-8", errors="replace")
    return result.stdout if capture else None


def running(name):
    return name in compose("ps", "--status", "running", "--services", capture=True).splitlines()


def assert_killed(name):
    cid = compose("ps", "-a", "-q", name, capture=True).strip()
    require(cid, f"{name}: container missing")
    state = subprocess.run(["docker", "inspect", "--format",
                            "{{.State.Status}}|{{.State.ExitCode}}|{{.RestartCount}}", cid],
                           check=True, capture_output=True, text=True).stdout.strip()
    require(state == "exited|137|0", f"{name}: unexpected state {state}")
    print(f"[PASS] {name} SIGKILL {state}", flush=True)


def sample(ids, conn, *, publisher="cdc", timeout=180):
    expected = source(conn, cdc=False)
    def ready():
        records = snapshot(PROD)
        counts = classify_records(records, expected, complete=False)
        if not all(counts.get(eid, {}).get(publisher) for eid in ids):
            return False
        return records, counts
    return wait_for(f"{len(ids)} identities from {publisher}", ready, timeout)


def create_orders(conn, lower, upper):
    require(BASE <= lower < upper <= BASE+CAMPAIGN, "Fixture bounds")
    rows = query(conn, """INSERT INTO orders(customer_id,merchant_id,zone_id,amount,currency,
        promised_at,pickup_lat,pickup_lon,delivery_lat,delivery_lon)
        SELECT i,1,1,100,'MAD',now()+interval '30 minutes',33.5,-7.5,33.51,-7.51
        FROM generate_series(%s,%s) AS i RETURNING order_id""", (lower, upper-1))
    require(len(rows) == upper-lower, "Unexpected fixture order count")
    return [r[0] for r in rows]


def setup(conn):
    require(query(conn, "SELECT current_database()") == [("fleet_s505",)], "Wrong DB")
    historical = source(conn, cdc=False)
    require(len(historical) == 12, "Wrong historical baseline")
    wait_published(conn)
    require(rest("/connectors") == [] and query(conn, "SELECT count(*) FROM pg_replication_slots") == [(0,)],
            "Expected fresh connector state")
    sample(historical, conn, publisher="legacy")
    cfg = json.loads((ROOT / "infrastructure/cdc/orders-prod-connector.json").read_text())
    require(cfg["name"] == NAME and cfg["slot.name"] == SLOT and cfg["topic.prefix"] == NAME
            and cfg["snapshot.mode"] == "no_data" and cfg["slot.drop.on.stop"] == "false"
            and cfg["transforms.outbox.route.topic.replacement"] == PROD, "Unexpected CDC config")
    rest(f"/connectors/{NAME}/config", "PUT", cfg)
    wait_for("production connector RUNNING", connector_running)
    wait_for("slot active", lambda: query(conn, "SELECT active FROM pg_replication_slots WHERE slot_name=%s",
                                         (SLOT,)) == [(True,)])
    wait_for("technical heartbeat", lambda: bool(snapshot(TABLE_TOPIC, 1)))
    require(running("db-producer"), "Legacy stopped too soon")
    oid = create_order(conn, BASE-1, "9.99")
    sentinel = source(conn, (oid,), cdc=True)
    require(len(sentinel) == 1, "Missing sentinel")
    wait_published(conn)
    sample(sentinel, conn, publisher="cdc")
    sample(sentinel, conn, publisher="legacy")
    watermark(conn)
    counts = reconcile(conn, compose)
    require_publishers(counts, historical, legacy=True, cdc=False)
    require_publishers(counts, sentinel, legacy=True, cdc=True)
    compose("stop", "db-producer")
    compose("up", "-d", "--no-deps", "db-producer", active=True)
    require(not running("db-producer"), "CDC-only mode not established")
    print("[PASS] 12 historical + one overlap sentinel; CDC-only campaign starts now.", flush=True)
    return historical, sentinel


def offset_probe(group, tp):
    with closing(KafkaConsumer(bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
                               group_id=group, enable_auto_commit=False, request_timeout_ms=20000)) as scan:
        return scan.committed(tp, timeout_ms=5000) or 0, scan.end_offsets([tp])[tp]


def wait_marker(service, marker):
    def found():
        logs = compose("logs", "--no-color", "--tail", "100", service, capture=True)
        require(running(service), f"{service}: exited before marker")
        return marker in logs
    wait_for(marker, found, timeout=120)
    print(marker, flush=True)


def checkpoint(conn, service, record, effects, committed, *, wait=False):
    eid = parse_payload(record.value)["event_id"]
    require(str(uuid.UUID(eid)) == eid, "Invalid crash UUID")
    tp = TopicPartition(PROD, record.partition)
    group = GROUPS[0] if service == "processing-consumer" else GROUPS[1]
    if wait:
        wait_for("replayed target committed", lambda: offset_probe(group, tp)[0] == committed)
    actual, end = offset_probe(group, tp)
    require(actual == committed and end == record.offset+1, "Unexpected committed offset or source end")
    payload = parse_payload(record.value)
    require(query(conn, "SELECT published FROM outbox_events WHERE id=%s", (eid,)) == [(False,)],
            "Missing CDC-only durable Outbox")
    if service == "processing-consumer":
        p = query(conn, """SELECT md5(to_jsonb(p)::text) FROM processed_events p
            WHERE consumer_group=%s AND event_id=%s""", (group, eid))
        h = query(conn, """SELECT md5(to_jsonb(h)::text),order_id,event_seq,status,received_at
            FROM order_status_history h WHERE event_id=%s""", (eid,))
        require(len(p) == len(h) == effects, "Wrong PostgreSQL durable effect")
        if h:
            require(h[0][1:4] == (payload["order_id"], payload["event_seq"], payload["status"])
                    and h[0][4] is not None, "Wrong history content")
        fingerprint = (p, h)
    else:
        logical = ch_rows("SELECT event_id,source_partition,source_offset,raw_payload "
                          f"FROM raw.order_events FINAL WHERE event_id='{eid}'", compose)
        require(len(logical) == effects, "Wrong ClickHouse durable effect")
        if logical:
            row = logical[0]
            require((int(row["source_partition"]), int(row["source_offset"])) ==
                    (record.partition, record.offset)
                    and same_json(parse_payload(row["raw_payload"]), payload), "Wrong CH provenance")
        fingerprint = logical
    print(f"[PASS] {service} event_id={eid} partition={tp.partition} "
          f"committed={actual} durable_effects={effects}", flush=True)
    return fingerprint


def crash_consumer(conn, service, index, mode):
    compose("stop", service)
    oid, = create_orders(conn, BASE+index, BASE+index+1)
    expected = source(conn, (oid,), cdc=True)
    require(len(expected) == 1, "Expected one new crash target")
    eid, = expected
    records, counts = sample(expected, conn)
    require_publishers(counts, expected, legacy=False, cdc=True)
    targets = [r for r in records if parse_payload(r.value)["event_id"] == eid]
    require(len(targets) == 1, "Expected single physical crash target")
    record = targets[0]
    effects = int(mode == "after_write")
    if service == "processing-consumer":
        env = {"S306_MODE": mode, "S306_EVENT_ID": eid, "S306_TOPIC": PROD,
               "S306_PARTITION": str(record.partition)}
        marker = f"S306_BARRIER mode={mode} event_id={eid} offset={record.offset}"
        replay = f"S306_REPLAY mode=observe event_id={eid} offset={record.offset}"
        key = "S306_MODE"
    else:
        env = {"S405_MODE": mode, "S405_EVENT_ID": eid}
        marker = f"S405_BARRIER mode={mode} event_id={eid} offset={record.offset}"
        replay = f"S405_REPLAY_WRITTEN event_id={eid} offset={record.offset}"
        key = "S405_MODE"
    compose("up", "-d", "--no-deps", "--force-recreate", service, probe=service, env=env)
    wait_marker(service, marker)
    before = checkpoint(conn, service, record, effects, record.offset)
    compose("kill", "--signal", "SIGKILL", service, probe=service, env=env)
    assert_killed(service)
    require(checkpoint(conn, service, record, effects, record.offset) == before, "Effect changed across crash")
    env[key] = "observe"
    compose("up", "-d", "--no-deps", "--force-recreate", service, probe=service, env=env)
    wait_marker(service, replay)
    recovered = checkpoint(conn, service, record, 1, record.offset+1, wait=True)
    if effects:
        require(recovered == before, "Replay changed durable logical effect")
    drain_consumers()
    print(f"[PASS] Consumer crash {index+1}/12: {service} {mode}; same identity, next offset, one logical effect.",
          flush=True)
    return expected


def offsets():
    result = rest(f"/connectors/{NAME}/offsets")
    rows = result.get("offsets", [])
    if not rows:
        return None
    require(len(rows) == 1 and isinstance(rows[0].get("partition"), dict)
            and isinstance(rows[0].get("offset"), dict), "Missing persisted source offset")
    row = rows[0]
    value = row["offset"].get("lsn_commit") or row["offset"].get("lsn")
    require(type(value) is int and value > 0, "Unrecognized source LSN in persisted offset")
    return row["partition"], value


def connect_crash(conn):
    watermark(conn)
    before = wait_for("persisted Connect source offset", offsets)
    old_slot = slot(conn)
    print(f"[PASS] Before SIGKILL: Connect partition={before[0]} committed_lsn={before[1]} "
          f"slot_confirmed={old_slot[1]}", flush=True)
    # Commit a batch while the connector is healthy, then abruptly kill it.
    ids = create_orders(conn, BASE+12, BASE+112)
    compose("kill", "--signal", "SIGKILL", "kafka-connect")
    assert_killed("kafka-connect")
    wait_for("slot inactive after Connect SIGKILL", lambda: not slot(conn)[0])
    down = create_orders(conn, BASE+112, BASE+212)
    pending = source(conn, down, cdc=True)
    counts = classify_records(snapshot(PROD), source(conn, cdc=False), complete=False)
    require_publishers(counts, pending, legacy=False, cdc=False)
    print(f"[PASS] {len(pending)} committed Outbox events while Connect down; no source messages yet.", flush=True)
    compose("up", "-d", "--no-deps", "--wait", "--wait-timeout", "240", "kafka-connect")
    wait_for("same connector RUNNING", connector_running, timeout=180)
    wait_for("same slot active", lambda: slot(conn)[0])
    recovered = source(conn, ids+down, cdc=True)
    sample(recovered, conn, timeout=240)
    watermark(conn)
    def advanced_offset():
        after = offsets()
        if after is None:
            return False
        require(after[0] == before[0], "Connector source partition changed")
        return after if after[1] > before[1] else False
    after = wait_for("persisted source offset advanced", advanced_offset)
    drain_consumers()
    print(f"[PASS] Connect recovered same slot/partition. Persisted LSN {before[1]} -> {after[1]}; "
          f"{len(recovered)} identities recovered; slot_confirmed={slot(conn)[1]}.", flush=True)
    return recovered


def run(conn):
    print("=== 2. BASELINE AND PRODUCTION CONNECTOR ===", flush=True)
    historical, sentinel = setup(conn)
    print("=== 3. TWELVE CDC CONSUMER CRASH CHECKPOINTS ===", flush=True)
    campaign = {}
    for service in ("processing-consumer", "analytics-consumer"):
        for mode in ("before_write", "after_write"):
            for _ in range(3):
                campaign.update(crash_consumer(conn, service, len(campaign), mode))
        # Restore actual normal entrypoint for this consumer.
        compose("up", "-d", "--no-deps", "--force-recreate", service)
    require(len(campaign) == 12, "Missing repeated consumer crash")
    print("=== 4. CONNECT SIGKILL AND WAL RECOVERY ===", flush=True)
    campaign.update(connect_crash(conn))
    require(len(campaign) == 212, "Wrong partial campaign size")
    print("=== 5. COMPLETE 1000 CDC EVENTS ===", flush=True)
    # 394 creations + 394 cancellation transitions = remaining 788 events.
    ids = create_orders(conn, BASE+212, BASE+606)
    rows = query(conn, """UPDATE orders SET status='CANCELLED',cancellation_reason='CUSTOMER_REQUEST'
        WHERE customer_id >= %s AND customer_id < %s RETURNING order_id""", (BASE+212, BASE+606))
    require({r[0] for r in rows} == set(ids), "Unexpected cancellation fixture")
    campaign.update(source(conn, ids, cdc=True))
    require(len(campaign) == CAMPAIGN, "Wrong campaign cardinality")
    sample(campaign, conn, timeout=300)
    watermark(conn)
    counts = reconcile(conn, compose)
    require(len(counts) == len(historical)+len(sentinel)+CAMPAIGN, "Unexpected event population")
    require_publishers(counts, historical, legacy=True, cdc=False)
    require_publishers(counts, sentinel, legacy=True, cdc=True)
    require_publishers(counts, campaign, legacy=False, cdc=True)
    require(all(counts[eid]["legacy"] == 1 for eid in historical),
            "V1 historical events republished")
    require(query(conn, "SELECT count(*) FROM outbox_events WHERE NOT published") == [(CAMPAIGN,)],
            "Rollback flags not preserved")
    require(query(conn, "SELECT count(*) FROM pg_replication_slots") == [(1,)]
            and slot(conn)[0] and not running("db-producer"), "Final state not CDC-only")
    print(f"[PASS] 1000 new CDC identities; 12 legacy + 1 overlap sentinel; "
          "zero missing, zero duplicate logical effects, DLQ=0, both consumer offsets drained.", flush=True)
    print("S5.05 CDC CRASH TESTS & ACCEPTANCE PASSED", flush=True)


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
