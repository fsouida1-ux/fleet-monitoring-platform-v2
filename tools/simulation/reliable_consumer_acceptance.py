"""S3.03 acceptance: run only against the disposable smoke Compose project.

The second member is intentionally a non-committing probe. It exercises an
actual group rebalance while the operational worker is blocked in PostgreSQL.
"""
import argparse
import time

from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.coordinator.assignors.range import RangePartitionAssignor

from delivery_shared.config import get_kafka_bootstrap_servers
from delivery_shared.kafka_producer import idempotent_producer_options
from dlq_acceptance import GROUP, GPS, ORDERS, connection, gps, require

GROUP_TOPICS = (GPS, ORDERS)
A = TopicPartition(GPS, 0)
B = TopicPartition(GPS, 2)
ALL_SOURCE = [TopicPartition(t, i) for t in GROUP_TOPICS for i in range(3)]
ALL_DLQ = [TopicPartition(t + "-dlq-ops", i) for t in GROUP_TOPICS for i in range(3)]
BLOCKED = "s303-blocked"
LATER = "s303-later"
FREE = "s303-free"
REBALANCE = "s303-rebalance"
DRIVER = 2100331
REBALANCE_DRIVER = 2100333


def query(conn, sql, args=()):
    with conn.cursor() as cur:
        # Some SQL contains literal percent characters; no formatting without args.
        cur.execute(sql, args) if args else cur.execute(sql)
        return cur.fetchall() if cur.description is not None else None


def wait_for(label, predicate, timeout=90):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = predicate()
        if result:
            return result
        time.sleep(0.2)
    raise RuntimeError(f"Timed out: {label}")


def committed(reader, partition):
    return reader.committed(partition, timeout_ms=5000) or 0


def publish(producer, event_id, driver, partition, delta=0):
    return producer.send(
        GPS, key=str(driver).encode(), value=gps(event_id, driver=driver, time_delta=delta),
        partition=partition.partition,
    ).get(timeout=20).offset


def counts(conn, ids):
    rows = query(conn, """
        SELECT event_id, count(*) FROM processed_events
        WHERE consumer_group=%s AND event_id=ANY(%s) GROUP BY event_id
        """, (GROUP, list(ids)))
    return dict(rows)


def assert_effects(conn, ids):
    require(counts(conn, ids) == dict.fromkeys(ids, 1), "Wrong deduplication rows")
    rows = query(conn, """
        SELECT event_id,count(*) FROM driver_positions
        WHERE event_id=ANY(%s) GROUP BY event_id
        """, (list(ids),))
    require(dict(rows) == dict.fromkeys(ids, 1), "Wrong GPS history effects")


def assert_dlq_empty(conn, reader):
    require(all(v == 0 for v in reader.end_offsets(ALL_DLQ, timeout_ms=10000).values()),
            "Infrastructure or rebalance unexpectedly produced a DLQ")
    require(query(conn, "SELECT count(*) FROM invalid_events")[0][0] == 0,
            "Unexpected invalid event trace")


def partition_backpressure(conn, reader, producer):
    # A nontransactional sequence proves a real processing attempt took place.
    # The trigger deliberately makes only one business record raise a known
    # infrastructure-class SQLSTATE. Other partitions retain a healthy target.
    query(conn, "CREATE SEQUENCE s303_attempts")
    query(conn, """
        CREATE FUNCTION s303_fail_one() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF NEW.event_id = 's303-blocked' THEN
                PERFORM nextval('s303_attempts');
                RAISE EXCEPTION 'isolated synthetic infrastructure failure'
                    USING ERRCODE = '08006';
            END IF;
            RETURN NEW;
        END $$;
        """)
    query(conn, """CREATE TRIGGER s303_fail_one BEFORE INSERT ON driver_positions
                   FOR EACH ROW EXECUTE FUNCTION s303_fail_one()""")
    first = publish(producer, BLOCKED, DRIVER, A)
    later = publish(producer, LATER, DRIVER, A, delta=1)
    require(later == first + 1, "Expected adjacent offsets in partition A")
    wait_for("first partition failure", lambda: query(conn, "SELECT is_called FROM s303_attempts")[0][0])
    require(committed(reader, A) == first, "Failed record was committed")
    independent = publish(producer, FREE, DRIVER+1, B)
    wait_for("independent partition commit", lambda: committed(reader, B) == independent+1)

    require(committed(reader, A) == first, "Failed partition advanced during outage")
    require(counts(conn, (BLOCKED, LATER, FREE)) == {FREE: 1},
            "Same-partition later record overtook the failing record")
    assert_effects(conn, (FREE,))
    assert_dlq_empty(conn, reader)
    attempts = query(conn, "SELECT last_value FROM s303_attempts")[0][0]
    print(f"PASS: partition 0 pending at {first}; partition 2 committed {independent+1}; "
          f"later record held; synthetic infrastructure attempts={attempts}; no DLQ", flush=True)

    query(conn, "DROP TRIGGER s303_fail_one ON driver_positions")
    query(conn, "DROP FUNCTION s303_fail_one()")
    query(conn, "DROP SEQUENCE s303_attempts")
    wait_for("failed partition recovery", lambda: committed(reader, A) == later+1)
    assert_effects(conn, (BLOCKED, LATER, FREE))
    require(query(conn, "SELECT event_id FROM driver_positions_current WHERE driver_id=%s",
                  (DRIVER,)) == [(LATER,)], "Same-key current position did not advance")
    assert_dlq_empty(conn, reader)
    print(f"PASS: partition 0 resumed through {later+1}; three unique effects", flush=True)


def rebalance_in_flight(conn, reader, producer):
    # This is precisely the advisory lock that the operational GPS transaction
    # acquires before checking the previous position. Holding it here provides
    # a deterministic barrier without adding test hooks to the application.
    query(conn, "SELECT pg_advisory_lock(203,%s)", (REBALANCE_DRIVER,))
    probe = None
    locked = True
    try:
        offset = publish(producer, REBALANCE, REBALANCE_DRIVER, A)
        def worker_waiting():
            return query(conn, """
                SELECT EXISTS(SELECT 1 FROM pg_locks
                    WHERE locktype='advisory' AND classid=203 AND objid=%s
                      AND objsubid=2 AND NOT granted)
                """, (REBALANCE_DRIVER,))[0][0]

        wait_for("operational worker blocked on real PostgreSQL lock", worker_waiting, timeout=30)
        require(committed(reader, A) == offset and not counts(conn, (REBALANCE,)),
                "Offset or business row advanced before durable write")
        print(f"IN FLIGHT: partition 0 offset={offset}; PostgreSQL transaction waiting", flush=True)

        # Range assignment sorts member IDs. Kafka generates IDs from client_id;
        # this prefix precedes the operational client's default kafka-python ID.
        # Still verify actual ownership: do not infer it from the prefix.
        probe = KafkaConsumer(
            bootstrap_servers=get_kafka_bootstrap_servers(), group_id=GROUP,
            client_id="000-s303-rebalance-probe", enable_auto_commit=False,
            auto_offset_reset="earliest",
            partition_assignment_strategy=[RangePartitionAssignor],
        )
        probe.subscribe(list(GROUP_TOPICS))
        seen = set()

        def poll_probe():
            for tp, batch in probe.poll(timeout_ms=250, max_records=10).items():
                for record in batch:
                    seen.add((tp, record.offset))

        def assigned():
            poll_probe()
            assigned_now = probe.assignment()
            return assigned_now if A in assigned_now and len(assigned_now) == 4 else None

        actual = wait_for("second member owns target partition with split group", assigned, timeout=35)
        require(worker_waiting(), "Transaction no longer in flight when partition transferred")
        require(committed(reader, A) == offset, "Offset advanced during rebalance")
        print(f"REBALANCE: second member assigned {sorted((p.topic, p.partition) for p in actual)}",
              flush=True)

        query(conn, "SELECT pg_advisory_unlock(203,%s)", (REBALANCE_DRIVER,))
        locked = False

        def old_worker_durable():
            poll_probe()
            return counts(conn, (REBALANCE,)) == {REBALANCE: 1}

        wait_for("old worker completes durable business effect", old_worker_durable, timeout=20)
        # The probe never commits. Keep it alive and owning A while the old
        # worker finishes and has several chances to incorrectly commit.
        def still_uncommitted():
            poll_probe()
            require(A in probe.assignment(), "Probe lost the target partition")
            require(committed(reader, A) == offset, "Stale worker committed a revoked partition")
            return (A, offset) in seen

        wait_for("second member reads the pending physical record", still_uncommitted, timeout=10)
        deadline = time.monotonic()+3
        while time.monotonic() < deadline:
            still_uncommitted()
        assert_effects(conn, (REBALANCE,))
        print(f"PASS: old worker durable but offset {offset} uncommitted after revocation; "
              "second member read the same physical record", flush=True)
    finally:
        if locked:
            query(conn, "SELECT pg_advisory_unlock(203,%s)", (REBALANCE_DRIVER,))
        if probe is not None:
            probe.close(autocommit=False, timeout_ms=5000)

    # The probe leaves deliberately without commit. The real consumer rejoins,
    # replays the pending record and commits its already durable result.
    wait_for("operational consumer resumes after probe leaves",
             lambda: committed(reader, A) == offset+1, timeout=90)
    assert_effects(conn, (BLOCKED, LATER, FREE, REBALANCE))
    assert_dlq_empty(conn, reader)
    print(f"PASS: replay after reassignment committed {offset+1}; four unique effects; no DLQ", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--isolated", action="store_true", required=True)
    parser.parse_args()
    require(get_kafka_bootstrap_servers() == "kafka:19092", "Expected isolated Compose broker")
    conn = connection()
    conn.autocommit = True
    reader = producer = None
    try:
        require(query(conn, "SELECT current_database()")[0][0] == "fleet_s303",
                "Refusing to run on a non-test database")
        reader = KafkaConsumer(
            bootstrap_servers=get_kafka_bootstrap_servers(), group_id=GROUP,
            enable_auto_commit=False,
        )  # no subscription: offset inspection only, not a group member
        require(all(v == 0 for v in reader.end_offsets(ALL_SOURCE+ALL_DLQ, timeout_ms=10000).values()),
                "Refusing to use non-empty test topics")
        require(query(conn, "SELECT count(*) FROM processed_events")[0][0] == 0,
                "Refusing to use non-empty processed_events")
        producer = KafkaProducer(bootstrap_servers=get_kafka_bootstrap_servers(),
                                 **idempotent_producer_options())
        partition_backpressure(conn, reader, producer)
        rebalance_in_flight(conn, reader, producer)
        ends = reader.end_offsets(ALL_SOURCE, timeout_ms=10000)
        require(all(committed(reader, tp) == end for tp, end in ends.items()),
                "Consumer lag is non-zero at end of test")
        print("PASS: all source partitions drained; consumer lag=0", flush=True)
        print("S3.03 ACCEPTANCE PASS", flush=True)
    finally:
        if producer is not None:
            producer.close(timeout=5)
        if reader is not None:
            reader.close(autocommit=False, timeout_ms=5000)
        conn.close()


if __name__ == "__main__":
    main()
