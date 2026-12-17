"""Real Kafka/PostgreSQL reconciliation for isolated S3.06 crash campaign."""
import argparse
import os
import time

from kafka import KafkaProducer, TopicPartition
from crash_dataset import DRIVER, TOTAL, event, event_id, value
from dlq_acceptance import GROUP, GPS, ORDERS, connection, consumer, require
from delivery_shared.config import get_kafka_bootstrap_servers
from delivery_shared.kafka_producer import idempotent_producer_options

TP = TopicPartition(GPS, 0)
SOURCE = [TopicPartition(topic, p) for topic in (GPS, ORDERS) for p in range(3)]
DLQ = [TopicPartition(topic + "-dlq-" + suffix, p)
       for topic in (GPS, ORDERS) for suffix in ("ops", "analytics") for p in range(3)]


def rows(conn, statement, args=()):
    with conn.cursor() as cur:
        cur.execute(statement, args)
        return cur.fetchall()


def offset(reader, tp=TP):
    result = reader.committed(tp, timeout_ms=5000)
    return 0 if result is None else result


def end_offsets(reader, partitions):
    return reader.end_offsets(partitions, timeout_ms=10000)


def assert_no_rejects(conn, reader):
    require(rows(conn, "SELECT count(*) FROM invalid_events") == [(0,)],
            "Unexpected invalid events")
    require(all(v == 0 for v in end_offsets(reader, DLQ).values()), "Unexpected DLQ records")


def initialize(conn, reader):
    require(all(v == 0 for v in end_offsets(reader, SOURCE).values()), "Source topics not empty")
    require(all(offset(reader, tp) == 0 for tp in SOURCE), "Offsets not empty")
    for table in ("driver_positions", "driver_positions_current", "processed_events"):
        require(rows(conn, f"SELECT count(*) FROM {table}") == [(0,)], f"{table} not empty")
    require(rows(conn, "SELECT count(*) FROM drivers WHERE driver_id=%s", (DRIVER,)) == [(1,)],
            "Expected seeded driver")
    assert_no_rejects(conn, reader)
    print("PASS: isolated source and target baseline", flush=True)


def publish(reader, start, stop):
    require(end_offsets(reader, [TP])[TP] == start, "Unexpected source end before publication")
    producer = KafkaProducer(bootstrap_servers=get_kafka_bootstrap_servers(),
                             **idempotent_producer_options())
    try:
        # One key, explicit test partition: stable physical offsets.
        for low in range(start, stop, 100):
            futures = [producer.send(GPS, key=str(DRIVER).encode(), value=value(i), partition=0)
                       for i in range(low, min(stop, low + 100))]
            for i, future in enumerate(futures, low):
                metadata = future.get(timeout=20)
                require(metadata.partition == 0 and metadata.offset == i, "Unexpected ACK identity")
    finally:
        producer.close(timeout=10)
    print(f"PASS: acknowledged offsets {start}..{stop-1}", flush=True)


def wait_offset(reader, expected, timeout=180):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        actual = offset(reader)
        require(actual <= expected, f"Offset jumped: {actual} > {expected}")
        if actual == expected:
            return
        time.sleep(0.3)
    raise RuntimeError(f"Offset did not reach {expected}")


def checkpoint(conn, reader, index, effects, committed, wait):
    if wait:
        wait_offset(reader, committed)
    require(offset(reader) == committed, "Unexpected committed offset")
    require(end_offsets(reader, [TP])[TP] == index+1, "Unexpected source end")
    eid = event_id(index)
    p = rows(conn, "SELECT md5(to_jsonb(p)::text) FROM processed_events p "
             "WHERE consumer_group=%s AND event_id=%s", (GROUP, eid))
    g = rows(conn, "SELECT md5(to_jsonb(g)::text) FROM driver_positions g WHERE event_id=%s", (eid,))
    c = rows(conn, "SELECT md5(to_jsonb(c)::text) FROM driver_positions_current c WHERE event_id=%s", (eid,))
    require(len(p) == len(g) == len(c) == effects, "Missing or unexpected durable effect")
    require(rows(conn, "SELECT count(*) FROM processed_events WHERE consumer_group=%s", (GROUP,))
            == [(index + effects,)], "Unexpected total dedup rows")
    require(rows(conn, "SELECT count(*) FROM driver_positions") == [(index + effects,)],
            "Unexpected total GPS rows")
    assert_no_rejects(conn, reader)
    print(f"PASS: offset={committed} event_id={eid} durable_effects={effects}", flush=True)
    print("FINGERPRINT=" + ":".join(x[0] for x in p+g+c), flush=True)


def reconcile(conn, reader):
    wait_offset(reader, TOTAL, timeout=300)
    expected_ends = {tp: TOTAL if tp == TP else 0 for tp in SOURCE}
    require(end_offsets(reader, SOURCE) == expected_ends, "Unexpected source record volume")
    require({tp: offset(reader, tp) for tp in SOURCE} == expected_ends, "Consumer lag is nonzero")
    scanner = consumer()
    try:
        scanner.assign([TP])
        require(scanner.beginning_offsets([TP])[TP] == 0, "Source retention removed records")
        scanner.seek(TP, 0)
        seen = []
        deadline = time.monotonic() + 60
        while len(seen) < TOTAL:
            require(time.monotonic() < deadline, "Source scan timeout")
            for record in scanner.poll(timeout_ms=500, max_records=100).get(TP, []):
                i = len(seen)
                require(record.offset == i and record.key == str(DRIVER).encode()
                        and record.value == value(i), f"Source bytes mismatch at index {i}")
                seen.append(event_id(i))
        require(len(seen) == len(set(seen)) == TOTAL, "Nonunique identities")
    finally:
        scanner.close()
    expected = sorted(seen)
    require(rows(conn, "SELECT event_id FROM processed_events WHERE consumer_group=%s ORDER BY event_id",
                 (GROUP,)) == [(eid,) for eid in expected], "Deduplication identity mismatch")
    actual = rows(conn, """SELECT event_id, driver_id, latitude::float8, longitude::float8,
        speed::float8, recorded_at, produced_at, schema_version, gps_accuracy_m, unknown_driver
        FROM driver_positions ORDER BY recorded_at""")
    from datetime import datetime
    expected_rows = [(event_id(i), DRIVER, 33.5, -7.5, 0.0,
                      datetime.fromisoformat(event(i)["event_time"]),
                      datetime.fromisoformat(event(i)["produced_at"]), 2, 8.0, False)
                     for i in range(TOTAL)]
    require(actual == expected_rows, "GPS history payload mismatch")
    require(rows(conn, "SELECT driver_id,event_id FROM driver_positions_current")
            == [(DRIVER,event_id(TOTAL-1))], "Wrong current GPS position")
    assert_no_rejects(conn, reader)
    print(f"PASS: source={TOTAL}, Kafka physical={TOTAL}, distinct={TOTAL}, "
          f"dedup={TOTAL}, GPS history={TOTAL}, current=1, DLQ=0, lag=0", flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--isolated", action="store_true")
    p.add_argument("phase", choices=("init", "publish", "checkpoint", "reconcile"))
    p.add_argument("--index", type=int, default=0)
    p.add_argument("--stop", type=int, default=0)
    p.add_argument("--effects", type=int, choices=(0,1), default=0)
    p.add_argument("--committed", type=int, default=0)
    p.add_argument("--wait", action="store_true")
    a = p.parse_args()
    require(a.isolated and os.environ.get("POSTGRES_DB") == "fleet_s306"
            and os.environ.get("KAFKA_BOOTSTRAP_SERVERS") == "kafka:19092", "Not isolated")
    conn = connection()
    conn.autocommit = True
    reader = consumer(GROUP)
    try:
        if a.phase == "init":
            initialize(conn, reader)
        elif a.phase == "publish":
            require(0 <= a.index < a.stop <= TOTAL, "Invalid publication bounds")
            publish(reader, a.index, a.stop)
        elif a.phase == "checkpoint":
            checkpoint(conn, reader, a.index, a.effects, a.committed, a.wait)
        else:
            reconcile(conn, reader)
    finally:
        reader.close(autocommit=False)
        conn.close()


if __name__ == "__main__":
    main()
