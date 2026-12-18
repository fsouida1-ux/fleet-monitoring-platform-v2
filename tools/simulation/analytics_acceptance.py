"""S4.02 smoke: disposable Kafka/PostgreSQL/ClickHouse only."""
import argparse
import base64
from datetime import datetime, timedelta, timezone
import json
import os
import time

import clickhouse_connect
import psycopg2
from kafka import KafkaConsumer, KafkaProducer, TopicPartition

from delivery_shared.config import get_kafka_bootstrap_servers, get_postgres_dsn
from delivery_shared.kafka_producer import idempotent_producer_options

GPS, ORDERS = "gps-events", "orders-events"
OPS, ANALYTICS = "delivery-processing-group", "delivery-analytics-group"
TOPICS = (GPS, ORDERS)
DRIVER = 1
LEGACY_GPS = "s402-gps-legacy"
LEGACY_ORDER = "s402-order-legacy"
MISSING_TIME = "s402-order-no-time"
CURRENT = "00000402-0000-4000-8000-000000000001"
LATE = "00000402-0000-4000-8000-000000000002"
JUMP = "00000402-0000-4000-8000-000000000003"
BAD_BYTES = b"\xff\x00"


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def reader(group=None):
    return KafkaConsumer(bootstrap_servers=get_kafka_bootstrap_servers(),
                         group_id=group, enable_auto_commit=False)


def partitions(topics):
    return [TopicPartition(topic, p) for topic in topics for p in range(3)]


def snapshot(topics):
    scanner = reader()
    try:
        tps = partitions(topics)
        scanner.assign(tps)
        starts = scanner.beginning_offsets(tps)
        ends = scanner.end_offsets(tps)
        for tp in tps:
            scanner.seek(tp, starts[tp])
        result = []
        deadline = time.monotonic() + 30
        while any(scanner.position(tp) < ends[tp] for tp in tps):
            require(time.monotonic() < deadline, "Kafka snapshot timed out")
            for tp, records in scanner.poll(timeout_ms=500, max_records=100).items():
                result.extend(record for record in records if record.offset < ends[tp])
        return result
    finally:
        scanner.close()


def wait_for(label, predicate, timeout=120):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.4)
    raise RuntimeError(f"Timed out: {label}")


def offsets(group, expected, *, wait=True):
    probe = reader(group)
    try:
        def matches():
            actual = {tp: probe.committed(tp, timeout_ms=5000) or 0 for tp in expected}
            require(all(actual[tp] <= expected[tp] for tp in expected),
                    f"{group}: unexpected offset advance {actual}")
            return actual == expected

        if wait:
            wait_for(f"{group} offsets", matches)
        else:
            require(matches(), f"{group}: unexpected offsets")
    finally:
        probe.close()


def query(conn, sql, args=()):
    with conn.cursor() as cur:
        cur.execute(sql, args) if args else cur.execute(sql)
        return cur.fetchall() if cur.description else None


def encode(event):
    return json.dumps(event, ensure_ascii=False).encode("utf-8")


def seed(conn, ch):
    require(not snapshot(TOPICS), "Source topics must be empty")
    require(all(ch.query(f"SELECT count() FROM raw.{table}").result_rows == [(0,)]
                for table in ("gps_events", "order_events")), "Raw tables must be empty")
    order_id = query(conn, """INSERT INTO orders(customer_id,merchant_id,zone_id,amount,currency,
        promised_at,pickup_lat,pickup_lon,delivery_lat,delivery_lon)
        VALUES (2402001,1,1,100,'MAD',now()+interval '30 minutes',33.5,-7.5,33.51,-7.51)
        RETURNING order_id""")[0][0]
    order = query(conn, """SELECT payload FROM outbox_events
        WHERE aggregateid=%s AND event_seq=1""", (str(order_id),))[0][0]
    require(order["schema_version"] == 2, "Expected canonical V2 trigger payload")
    at = datetime.now(timezone.utc).replace(microsecond=123000) - timedelta(seconds=30)
    legacy = dict(event_id=LEGACY_GPS, event_type="GPS_UPDATE", driver_id=DRIVER,
                  latitude=33.5, longitude=-7.5, speed=0, timestamp=at.isoformat())

    def gps(eid, delta, lat=33.5):
        ts = (at + timedelta(seconds=delta)).isoformat()
        return dict(event_id=eid, schema_version=2, event_type="GPS_UPDATE",
                    driver_id=DRIVER, latitude=lat, longitude=-7.5, speed_kmh=0,
                    gps_accuracy_m=5.0, event_time=ts, produced_at=ts)

    old_order = dict(event_id=LEGACY_ORDER, order_id=order_id, event_type="ORDER_CREATED",
                     status="CREATED", timestamp=at.isoformat())
    missing_time = dict(event_id=MISSING_TIME, order_id=order_id, event_type="ORDER_CREATED")
    gps_key, order_key = str(DRIVER).encode(), str(order_id).encode()
    current = encode(gps(CURRENT, 10))
    canonical = encode(order)
    messages = [
        (GPS, gps_key, encode(legacy)), (GPS, gps_key, current),
        (GPS, gps_key, encode(gps(LATE, 5))), (GPS, gps_key, encode(gps(JUMP, 11, 40))),
        (GPS, gps_key, current), (GPS, b"bad", BAD_BYTES),
        (ORDERS, order_key, canonical), (ORDERS, order_key, encode(old_order)),
        (ORDERS, order_key, canonical), (ORDERS, order_key, encode(missing_time)),
    ]
    producer = KafkaProducer(bootstrap_servers=get_kafka_bootstrap_servers(),
                             **idempotent_producer_options())
    try:
        for topic, key, value in messages:
            producer.send(topic, partition=0, key=key, value=value).get(timeout=20)
    finally:
        producer.close(timeout=10)
    expected = {TopicPartition(GPS, 0): 6, TopicPartition(ORDERS, 0): 4}
    offsets(OPS, expected)
    offsets(ANALYTICS, dict.fromkeys(expected, 0), wait=False)
    require(all(ch.query(f"SELECT count() FROM raw.{table}").result_rows == [(0,)]
                for table in ("gps_events", "order_events")), "Analytics unexpectedly wrote rows")
    print("PASS: operational group drained 10 physical records; analytics offsets unchanged", flush=True)


def verify(conn, ch):
    records = snapshot(TOPICS)
    require(len(records) == 10, "Unexpected physical source count")
    expected = {TopicPartition(GPS, 0): 6, TopicPartition(ORDERS, 0): 4}
    offsets(ANALYTICS, expected)
    offsets(OPS, expected, wait=False)
    valid = {GPS: {}, ORDERS: {}}
    rejected = {}
    canonical_id = None
    for record in sorted(records, key=lambda r: (r.topic, r.partition, r.offset)):
        identity = (record.topic, record.partition, record.offset)
        if record.value == BAD_BYTES:
            rejected[identity] = (record, "INVALID_JSON")
            continue
        event = json.loads(record.value)
        if event["event_id"] == MISSING_TIME:
            rejected[identity] = (record, "INVALID_EVENT")
            continue
        if record.topic == ORDERS and event.get("schema_version") == 2:
            canonical_id = event["event_id"]
        valid[record.topic][event["event_id"]] = record

    for topic, table in ((GPS, "gps_events"), (ORDERS, "order_events")):
        rows = ch.query(f"""SELECT event_id, source_topic, source_partition, source_offset,
            raw_payload, ingest_version FROM raw.{table} FINAL""").result_rows
        require(len(rows) == len(valid[topic]), f"{table}: wrong logical count")
        require({r[0] for r in rows} == set(valid[topic]), f"{table}: unexpected identities")
        for eid, source, partition, offset, raw, version in rows:
            r = valid[topic][eid]
            require((source, partition, offset, raw) ==
                    (r.topic, r.partition, r.offset, r.value.decode("utf-8"))
                    and version > 0, f"{eid}: wrong latest metadata or payload")
    require(canonical_id is not None and len(valid[GPS]) == 4 and len(valid[ORDERS]) == 2,
            "Unexpected fixture cardinality")
    require(ch.query("""SELECT schema_version, gps_accuracy_m FROM raw.gps_events FINAL
        WHERE event_id='s402-gps-legacy'""").result_rows == [(1, None)], "Legacy GPS not preserved")
    require(ch.query("""SELECT schema_version,legacy_order,event_seq,merchant_id,amount
        FROM raw.order_events FINAL WHERE event_id='s402-order-legacy'""").result_rows ==
        [(1, True, None, None, None)], "Legacy order missing fields must remain NULL")
    require(ch.query("""SELECT count() FROM raw.gps_events FINAL
        WHERE schema_version=2 AND gps_accuracy_m=5
          AND toUnixTimestamp64Milli(event_time)%1000=123""").result_rows == [(3,)],
        "V2 GPS accuracy or UTC millisecond precision lost")
    v2 = ch.query("""SELECT schema_version,event_seq,amount,currency,status
        FROM raw.order_events FINAL WHERE schema_version=2""").result_rows
    require(len(v2) == 1 and v2[0] == (2, 1, 100, "MAD", "CREATED"), "Wrong V2 order mapping")
    print("PASS: 4 logical GPS + 2 logical orders, exact payload/offsets, V1 NULL, V2 replay", flush=True)

    dlqs = snapshot([topic + "-dlq-analytics" for topic in TOPICS])
    require(len(dlqs) == len(rejected) == 2, "Unexpected analytics DLQ count")
    seen = set()
    for record in dlqs:
        envelope = json.loads(record.value)
        identity = (envelope["source_topic"], envelope["source_partition"], envelope["source_offset"])
        require(identity in rejected and identity not in seen, "Wrong or duplicate DLQ source")
        original, code = rejected[identity]
        require(record.topic == original.topic + "-dlq-analytics"
                and envelope["consumer_group"] == ANALYTICS and envelope["error_code"] == code
                and envelope["attempts"] == 1
                and base64.b64decode(envelope["payload_original"]) == original.value
                and base64.b64decode(envelope["source_key"]) == original.key
                and record.key == original.key, "DLQ envelope mismatch")
        seen.add(identity)
    ops_dlqs = snapshot([topic + "-dlq-ops" for topic in TOPICS])
    require(len(ops_dlqs) == 1 and json.loads(ops_dlqs[0].value)["consumer_group"] == OPS,
            "Operational DLQ must be independent")
    require(query(conn, "SELECT reason FROM invalid_events WHERE event_id=%s", (JUMP,))
            == [("GPS_JUMP",)], "Operational jump not quarantined")
    require(query(conn, "SELECT event_id FROM driver_positions_current WHERE driver_id=%s", (DRIVER,))
            == [(CURRENT,)], "Late or impossible GPS replaced current position")
    require(query(conn, "SELECT count(*) FROM driver_positions WHERE event_id=ANY(%s)",
                  ([LEGACY_GPS, CURRENT, LATE, JUMP],)) == [(3,)], "Wrong operational GPS effects")
    require(query(conn, "SELECT count(*) FROM order_status_history WHERE event_id=%s",
                  (canonical_id,)) == [(1,)], "Duplicate operational order effect")
    print("PASS: independent DLQs; invalid bytes preserved; GPS_JUMP raw but quarantined in ops", flush=True)

    wait_for("analytics duration metrics for both topics", lambda: query(conn, """
        SELECT count(DISTINCT tags->>'topic') FROM technical.pipeline_metrics
        WHERE metric_name='clickhouse_insert_duration_ms'
          AND tags->>'consumer_group'=%s AND value>=0""", (ANALYTICS,)) == [(2,)])
    print("PASS: analytical insert metrics persisted; both groups drained", flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("phase", choices=("seed", "verify"))
    phase = parser.parse_args().phase
    require(os.getenv("S402_ISOLATED") == "1" and os.getenv("POSTGRES_DB") == "fleet_s402"
            and os.getenv("POSTGRES_HOST") == "postgres"
            and os.getenv("CLICKHOUSE_HOST") == "clickhouse"
            and get_kafka_bootstrap_servers() == "kafka:19092", "Disposable project required")
    conn = psycopg2.connect(get_postgres_dsn(), connect_timeout=5)
    conn.autocommit = True
    ch = None
    try:
        ch = clickhouse_connect.get_client(host="clickhouse", username="fleet_analytics",
                                              password=os.environ["CLICKHOUSE_ANALYTICS_PASSWORD"])
        (seed if phase == "seed" else verify)(conn, ch)
    finally:
        if ch is not None:
            ch.close()
        conn.close()


if __name__ == "__main__":
    main()
