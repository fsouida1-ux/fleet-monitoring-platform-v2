"""S3.01 capability probe against an explicitly isolated Kafka broker.

Run via scripts/test-s301-qualification.ps1. No application topics, data
or consumer groups are used. This qualifies configuration and real I/O;
it does not simulate a lost ACK or prove end-to-end exactly-once.
"""

import json
import time
from uuid import uuid4

from delivery_shared.kafka_producer import idempotent_producer_options


EXPECTED_VERSION = "3.0.13"
OPTIONS = idempotent_producer_options()
CONFLICTS = (
    {"acks": 1},
    {"retries": 0},
    {"max_in_flight_requests_per_connection": 6},
)


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def check_conflicts(producer_factory, bootstrap):
    for conflict in CONFLICTS:
        producer = None
        try:
            producer = producer_factory(
                bootstrap_servers=bootstrap, **(OPTIONS | conflict)
            )
        except Exception as exc:
            # Do not mistake a broker/network problem for a valid rejection.
            if type(exc).__name__ not in ("KafkaConfigurationError", "ValueError"):
                raise
            print(f"REJECTED {conflict}: {type(exc).__name__}: {exc}", flush=True)
        else:
            raise RuntimeError(f"Incompatible options were accepted: {conflict}")
        finally:
            if producer is not None:
                producer.close(timeout=10)


def check_records(expected, actual):
    """Compare per-key bytes and strict order, including intentional replay."""
    require(set(expected) == set(actual), "Missing or unexpected keys")
    for key, values in expected.items():
        records = actual[key]
        require(
            [value for _, _, value in records] == values,
            f"Unexpected bytes/order/count for key {key!r}",
        )
        require(len({partition for partition, _, _ in records}) == 1,
                f"Key {key!r} spans multiple partitions")
        offsets = [offset for _, offset, _ in records]
        require(all(a < b for a, b in zip(offsets, offsets[1:])),
                f"Non-increasing offsets for {key!r}")


def main():
    import kafka
    from kafka import KafkaConsumer, KafkaProducer, TopicPartition
    from kafka.admin import KafkaAdminClient, NewTopic
    from delivery_shared.config import get_kafka_bootstrap_servers

    print(f"CLIENT_VERSION={kafka.__version__}", flush=True)
    require(kafka.__version__ == EXPECTED_VERSION, "Unexpected client version")
    if "enable_idempotence" not in KafkaProducer.DEFAULT_CONFIG:
        raise RuntimeError("CAPABILITY_UNSUPPORTED: enable_idempotence is absent")

    bootstrap = get_kafka_bootstrap_servers()
    topic = f"s301-qualification-{uuid4().hex}"
    producer = KafkaProducer(bootstrap_servers=bootstrap, **OPTIONS)
    try:
        effective = {name: producer.config.get(name) for name in OPTIONS}
        print("EFFECTIVE_CONFIG=" + json.dumps(effective, sort_keys=True), flush=True)
        require(effective == (OPTIONS | {"acks": -1}), "Effective producer configuration differs")
        check_conflicts(KafkaProducer, bootstrap)

        admin = KafkaAdminClient(bootstrap_servers=bootstrap)
        try:
            admin.create_topics(
                [NewTopic(name=topic, num_partitions=3, replication_factor=1)]
            )
        finally:
            admin.close()
        print(f"PROBE_TOPIC={topic}", flush=True)

        expected = {b"order-1": [], b"driver-1": []}
        pending = []
        # Queue several messages without waiting individually. Same-key order
        # must survive asynchronous production; the replay is a separate send.
        for seq in range(1, 7):
            for key in expected:
                payload = json.dumps(
                    {"event_id": str(uuid4()), "seq": seq}
                ).encode("utf-8")
                expected[key].append(payload)
                pending.append((key, producer.send(topic, key=key, value=payload)))
        duplicate = expected[b"order-1"][-1]
        expected[b"order-1"].append(duplicate)
        pending.append((b"order-1", producer.send(topic, key=b"order-1", value=duplicate)))

        acked = {key: [] for key in expected}
        for key, future in pending:
            metadata = future.get(timeout=30)
            require(metadata.topic == topic, "Unexpected ACK topic")
            acked[key].append((metadata.partition, metadata.offset))
        for key, values in acked.items():
            require(len({partition for partition, _ in values}) == 1,
                    f"ACKs for {key!r} span partitions")
            offsets = [offset for _, offset in values]
            require(all(a < b for a, b in zip(offsets, offsets[1:])),
                    f"ACK offsets out of order for {key!r}")
        print(f"ACKNOWLEDGED={len(pending)}", flush=True)
    finally:
        producer.close(timeout=10)

    consumer = KafkaConsumer(bootstrap_servers=bootstrap, group_id=None,
                             enable_auto_commit=False)
    try:
        partitions = [TopicPartition(topic, i) for i in range(3)]
        consumer.assign(partitions)
        ends = consumer.end_offsets(partitions)
        starts = consumer.beginning_offsets(partitions)
        for partition in partitions:
            consumer.seek(partition, starts[partition])
        require(sum(ends[p] - starts[p] for p in partitions) == len(pending),
                "Unexpected physical record count")
        actual = {}
        deadline = time.monotonic() + 30
        while any(consumer.position(p) < ends[p] for p in partitions):
            require(time.monotonic() < deadline, "Read-back timed out")
            for p, records in consumer.poll(timeout_ms=500, max_records=100).items():
                for record in records:
                    require(record.offset < ends[p], "Unexpected record beyond snapshot")
                    actual.setdefault(record.key, []).append(
                        (record.partition, record.offset, record.value)
                    )
        check_records(expected, actual)
        for key, records in actual.items():
            require([(p, o) for p, o, _ in records] == acked[key],
                    f"Read-back metadata differs from ACKs for {key!r}")
        require(actual[b"order-1"][-2][2] == actual[b"order-1"][-1][2],
                "Intentional duplicate disappeared")
        print("READ_BACK=13 physical records; 12 distinct event IDs", flush=True)
        print("SAME_KEY_ORDER=PASS; APPLICATION_DUPLICATE=PASS", flush=True)
    finally:
        consumer.close()

    print("S3.01 KAFKA CAPABILITY PASS", flush=True)


if __name__ == "__main__":
    main()
