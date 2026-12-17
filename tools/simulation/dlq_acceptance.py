"""S3.02 real-broker acceptance; run ONLY via the disposable Compose smoke."""
import argparse
import base64
from datetime import datetime, timedelta, timezone
import json
import time

from kafka import KafkaConsumer, KafkaProducer, TopicPartition
import psycopg2

from delivery_shared.config import get_kafka_bootstrap_servers, get_postgres_dsn
from delivery_shared.kafka_producer import idempotent_producer_options

GROUP = "delivery-processing-group"
GPS = "gps-events"
ORDERS = "orders-events"
DLQS = (GPS + "-dlq-ops", ORDERS + "-dlq-ops")
GPS_DRIVER = 2100305
OUTAGE_DRIVER = 2100306


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def connection():
    return psycopg2.connect(get_postgres_dsn(), connect_timeout=5)


def consumer(group=None):
    return KafkaConsumer(bootstrap_servers=get_kafka_bootstrap_servers(),
                         group_id=group, enable_auto_commit=False)


def write_messages(messages):
    producer = KafkaProducer(bootstrap_servers=get_kafka_bootstrap_servers(),
                             **idempotent_producer_options())
    try:
        return [(topic, key, value, producer.send(topic, key=key, value=value,
                partition=0).get(timeout=20).offset) for topic, key, value in messages]
    finally:
        producer.close(timeout=10)


def payload(event):
    return json.dumps(event, separators=(",", ":")).encode()


def gps(event_id, driver=GPS_DRIVER, latitude=33.5, time_delta=0):
    at = datetime.now(timezone.utc) - timedelta(seconds=30-time_delta)
    return payload(dict(event_id=event_id, event_type="GPS_UPDATE", driver_id=driver,
                        latitude=latitude, longitude=-7.5, speed=40,
                        timestamp=at.isoformat()))


def wait_offsets(reader, expected, timeout=100):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        actual = {tp: reader.committed(tp) or 0 for tp in expected}
        if actual == expected:
            return
        if any(actual[tp] > expected[tp] for tp in expected):
            raise RuntimeError(f"Unexpected offset advance: {actual}")
        time.sleep(0.5)
    raise RuntimeError(f"Offsets did not drain: {actual}; expected={expected}")


def dlq_snapshot():
    scanner = consumer()
    try:
        partitions = [TopicPartition(topic, p) for topic in DLQS for p in range(3)]
        scanner.assign(partitions)
        starts = scanner.beginning_offsets(partitions)
        ends = scanner.end_offsets(partitions)
        for partition in partitions:
            scanner.seek(partition, starts[partition])
        found = []
        deadline = time.monotonic() + 20
        while any(scanner.position(p) < ends[p] for p in partitions):
            require(time.monotonic() < deadline, "DLQ snapshot timed out")
            for p, records in scanner.poll(timeout_ms=500, max_records=100).items():
                for record in records:
                    if record.offset < ends[p]:
                        found.append((record.topic, record.key, json.loads(record.value)))
        return found
    finally:
        scanner.close()


def nominal():
    conn = connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""ALTER TABLE driver_positions ADD CONSTRAINT test_s302_retry
                            CHECK (event_id <> 's302-retry-exhausted') NOT VALID""")
        conn.commit()
    finally:
        conn.close()

    good_order = payload({"event_id": "s302-order-ok", "event_type": "ORDER_CREATED",
                          "order_id": 1})
    unsupported = payload({"event_id": "s302-unsupported", "schema_version": 999,
                           "driver_id": GPS_DRIVER})
    records = write_messages([
        (GPS, b"\xff", b"\xff\x00"),
        (GPS, b"bad", unsupported),
        (GPS, str(GPS_DRIVER).encode(), gps("s302-gps-ok")),
        (GPS, str(GPS_DRIVER).encode(), gps("s302-gps-jump", latitude=40, time_delta=1)),
        (GPS, b"2100307", gps("s302-retry-exhausted", driver=2100307)),
        (ORDERS, b"bad-order", b"{"),
        (ORDERS, b"1", good_order),
    ])
    reader = consumer(GROUP)
    try:
        expected_ends = {TopicPartition(topic, 0): offset+1 for topic, _, _, offset in records}
        wait_offsets(reader, expected_ends)
    finally:
        reader.close()
    # Expected rejections indexed by authoritative Kafka physical identity.
    expected = {}
    for index, code, attempts, expected_key in (
        (0, "INVALID_JSON", 1, b"\xff"),
        (1, "UNSUPPORTED_SCHEMA", 1, str(GPS_DRIVER).encode()),
        (4, "RETRY_EXHAUSTED", 4, b"2100307"),
        (5, "INVALID_JSON", 1, b"bad-order"),
    ):
        topic, key, value, offset = records[index]
        expected[(topic, 0, offset)] = (key, value, code, attempts, expected_key)

    found = dlq_snapshot()
    require(len(found) == len(expected), f"Unexpected physical DLQ count: {len(found)}")
    seen = {}
    for topic, key, envelope in found:
        source = (envelope["source_topic"], envelope["source_partition"], envelope["source_offset"])
        original_key, original_value, code, attempts, expected_key = expected[source]
        require(topic == source[0] + "-dlq-ops", "Wrong DLQ routing")
        require(key == expected_key, "Wrong DLQ key")
        require(base64.b64decode(envelope["payload_original"]) == original_value
                and base64.b64decode(envelope["source_key"]) == original_key, "Original bytes changed")
        require(envelope["error_code"] == code and envelope["attempts"] == attempts,
                f"Wrong classification: {envelope}")
        require(envelope["consumer_group"] == GROUP, "Wrong source group")
        require(source not in seen, "Duplicate terminal source")
        seen[source] = envelope

    conn = connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""SELECT topic,source_partition,source_offset,raw_payload,dlq_confirmed_at
                           FROM invalid_events WHERE consumer_group=%s""", (GROUP,))
            trace = cur.fetchall()
            require(len(trace) == 4, "Wrong DLQ trace count")
            for topic, partition, offset, envelope, confirmed in trace:
                require(confirmed is not None and envelope == seen[(topic, partition, offset)],
                        "DLQ trace does not match confirmed message")
            cur.execute("SELECT count(*) FROM invalid_events WHERE reason='GPS_JUMP' AND consumer_group IS NULL")
            require(cur.fetchone()[0] == 1, "GPS_JUMP did not remain in business quarantine")
            cur.execute("SELECT event_id FROM processed_events WHERE consumer_group=%s AND event_id LIKE %s ORDER BY event_id", (GROUP, "s302-%"))
            require([r[0] for r in cur.fetchall()] == ["s302-gps-jump", "s302-gps-ok", "s302-order-ok"],
                    "Unexpected business effects")
            cur.execute("SELECT event_id FROM driver_positions WHERE driver_id=%s", (GPS_DRIVER,))
            require(cur.fetchall() == [("s302-gps-ok",)], "Unexpected GPS history")
            cur.execute("ALTER TABLE driver_positions DROP CONSTRAINT test_s302_retry")
        conn.commit()
    finally:
        conn.close()
    # Best-effort counters flush asynchronously, independent of the DLQ ACK.
    deadline = time.monotonic()+30
    totals = {}
    conn = connection()
    conn.autocommit = True
    try:
        while time.monotonic()<deadline:
            with conn.cursor() as cur:
                cur.execute("""SELECT metric_name,sum(value) FROM technical.pipeline_metrics
                    WHERE tags->>'consumer_group'=%s AND tags->>'kind'='delta'
                    GROUP BY metric_name""",(GROUP,))
                totals = dict(cur.fetchall())
            if (totals.get("messages_written")==2 and totals.get("messages_rejected")==5
                    and totals.get("event_retries")==3 and totals.get("messages_read",0)>=7):
                break
            time.sleep(0.2)
        else:
            raise RuntimeError(f"Unexpected nominal counters: {totals}")
    finally:
        conn.close()
    print("PASS: counters written=2, rejected=5, event retries=3; read>=7")
    print("PASS: 4 DLQ records, exact bytes, 4 attempts on RETRY_EXHAUSTED, GPS_JUMP quarantined, offsets drained")


def send_outage():
    record, = write_messages([(GPS, str(OUTAGE_DRIVER).encode(),
                               gps("s302-after-outage", driver=OUTAGE_DRIVER))])
    offset = record[3]
    reader = consumer(GROUP)
    try:
        # While PostgreSQL is stopped, no offset can advance past this record.
        for _ in range(10):
            actual = reader.committed(TopicPartition(GPS, 0)) or 0
            require(actual == offset, f"Offset moved during PostgreSQL outage: {actual}")
            time.sleep(0.5)
    finally:
        reader.close()
    require(len(dlq_snapshot()) == 4, "Infra failure produced a DLQ record")
    print(f"PASS: PostgreSQL unavailable, source offset={offset} remains pending; DLQ unchanged")


def verify_outage():
    reader = consumer(GROUP)
    try:
        partition = TopicPartition(GPS, 0)
        wait_offsets(reader, {partition: reader.end_offsets([partition])[partition]})
    finally:
        reader.close()
    conn = connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM driver_positions WHERE event_id='s302-after-outage'")
            require(cur.fetchone()[0] == 1, "Valid record not recovered exactly once in PostgreSQL")
    finally:
        conn.close()
    require(len(dlq_snapshot()) == 4, "Infra failure produced unexpected DLQ")
    print("PASS: PostgreSQL restored; pending record recovered with one durable effect")


def send_dlq_outage():
    record, = write_messages([(GPS, b"dlq-outage", b"{s302-dlq-outage")])
    offset = record[3]
    conn = connection()
    reader = consumer(GROUP)
    try:
        deadline = time.monotonic() + 35
        while time.monotonic() < deadline:
            with conn.cursor() as cur:
                cur.execute("""SELECT dlq_confirmed_at FROM invalid_events
                            WHERE consumer_group=%s AND topic=%s AND source_partition=0
                              AND source_offset=%s""", (GROUP, GPS, offset))
                row = cur.fetchone()
            conn.rollback()
            require((reader.committed(TopicPartition(GPS, 0)) or 0) == offset,
                    "Offset advanced without DLQ ACK")
            if row is not None:
                require(row[0] is None, "DLQ was confirmed while topic absent")
                time.sleep(3)
                require((reader.committed(TopicPartition(GPS, 0)) or 0) == offset,
                        "Offset advanced while DLQ unavailable")
                print(f"PASS: DLQ topic unavailable; pending trace and offset={offset}")
                return
            time.sleep(0.5)
        raise RuntimeError("Pending DLQ trace not found")
    finally:
        reader.close()
        conn.close()


def verify_dlq_outage():
    reader = consumer(GROUP)
    try:
        partition = TopicPartition(GPS, 0)
        end = reader.end_offsets([partition])[partition]
        wait_offsets(reader, {partition: end}, timeout=120)
    finally:
        reader.close()
    conn = connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""SELECT raw_payload,dlq_confirmed_at FROM invalid_events
                        WHERE consumer_group=%s AND topic=%s AND source_partition=0
                          AND source_offset=%s""", (GROUP, GPS, end-1))
            envelope, confirmed = cur.fetchone()
            require(confirmed is not None, "Recovered DLQ was not confirmed")
            require(base64.b64decode(envelope["payload_original"]) == b"{s302-dlq-outage",
                    "Recovered DLQ payload changed")
    finally:
        conn.close()
    # GPS DLQ was intentionally recreated in this disposable scenario.
    found = [(key, item) for topic, key, item in dlq_snapshot() if topic == GPS+"-dlq-ops"]
    require(bool(found) and all(key == b"dlq-outage" and item == envelope for key, item in found),
            "Recovered DLQ contents differ from persistent trace")
    print("PASS: DLQ recreated; original envelope recovered; source offset resumed")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("nominal", "send-outage", "verify-outage", "send-dlq-outage", "verify-dlq-outage"))
    parser.add_argument("--isolated", action="store_true", required=True)
    args = parser.parse_args()
    {"nominal": nominal, "send-outage": send_outage, "verify-outage": verify_outage,
     "send-dlq-outage": send_dlq_outage, "verify-dlq-outage": verify_dlq_outage}[args.mode]()


if __name__ == "__main__":
    main()
