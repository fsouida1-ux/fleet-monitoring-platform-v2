"""Replay a bounded snapshot of existing order records, preserving key and bytes."""
import argparse
from dataclasses import dataclass
import json
import time

TOPIC = 'orders-events'


@dataclass(frozen=True)
class Record:
    key: bytes
    value: bytes
    partition: int
    offset: int


def replay_plan(records, mode):
    if len(records) < 2:
        raise ValueError('At least two source events required')
    if mode == 'duplicate':
        return [record for record in records for _ in range(2)]
    if mode == 'delay':
        return list(records[1:]) + list(records[:1])
    if mode == 'reorder':
        return list(reversed(records))
    raise ValueError('Unknown replay mode')


def read_snapshot(consumer, partitions, order_id, limit, timeout=30):
    """Manual assignment, no production group/commits, never follow our own replay."""
    consumer.assign(partitions)
    ends = consumer.end_offsets(partitions)
    starts = consumer.beginning_offsets(partitions)
    for p in partitions:
        consumer.seek(p, starts[p])
    matches = {}
    deadline = time.monotonic() + timeout
    while any(consumer.position(p) < ends[p] for p in partitions):
        if time.monotonic() >= deadline:
            raise TimeoutError('Snapshot scan timed out')
        for p, messages in consumer.poll(timeout_ms=500,max_records=500).items():
            for msg in messages:
                if msg.offset >= ends[p]:
                    continue
                try:
                    data = json.loads(msg.value)
                    if not isinstance(data,dict) or data.get('order_id') != order_id or data.get('schema_version') != 2:
                        continue
                    if msg.key != str(order_id).encode() or not isinstance(data.get('event_id'),str) or type(data.get('event_seq')) is not int:
                        raise ValueError('Invalid source record key/identity/sequence')
                    record = Record(msg.key,msg.value,msg.partition,msg.offset)
                    old = matches.setdefault(data['event_id'],record)
                    if old.key != record.key or old.value != record.value:
                        raise ValueError('Conflicting source payload for the same event_id')
                except (json.JSONDecodeError,UnicodeDecodeError,TypeError):
                    continue
    records = sorted(matches.values(),key=lambda r: json.loads(r.value)['event_seq'])[:limit]
    if len({r.partition for r in records}) > 1:
        raise ValueError('Selected order spans partitions; cannot assert replay ordering')
    return records


def publish_replay(producer, records, mode, delay=2, sleep=time.sleep):
    planned = replay_plan(records,mode)
    offsets = []
    for i, record in enumerate(planned):
        if mode == 'delay' and i == len(planned)-1:
            sleep(delay)
        metadata = producer.send(TOPIC,key=record.key,value=record.value,partition=record.partition).get(timeout=10)
        offsets.append(metadata.offset)
    return offsets


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--apply',action='store_true')
    parser.add_argument('--order-id',type=int,required=True)
    parser.add_argument('--mode',choices=('duplicate','delay','reorder'),required=True)
    parser.add_argument('--limit',type=int,default=5)
    parser.add_argument('--delay-seconds',type=float,default=2)
    a = parser.parse_args(argv)
    if not a.apply or not 0 < a.order_id <= 2**31-1 or not 2 <= a.limit <= 100 or not 0 <= a.delay_seconds <= 60:
        parser.error('Explicit --apply and valid bounded arguments required')
    from kafka import KafkaConsumer,KafkaProducer,TopicPartition
    from delivery_shared.config import get_kafka_bootstrap_servers
    from delivery_shared.kafka_producer import idempotent_producer_options
    bootstrap = get_kafka_bootstrap_servers()
    consumer = KafkaConsumer(bootstrap_servers=bootstrap,group_id=None,enable_auto_commit=False)
    try:
        partitions = consumer.partitions_for_topic(TOPIC)
        if not partitions:
            raise RuntimeError('orders-events has no partitions')
        records = read_snapshot(consumer,[TopicPartition(TOPIC,p) for p in sorted(partitions)],a.order_id,a.limit)
    finally:
        consumer.close()
    # No serializers: preserve the original Kafka key and payload bytes.
    producer = KafkaProducer(bootstrap_servers=bootstrap, **idempotent_producer_options())
    try:
        offsets = publish_replay(producer,records,a.mode,a.delay_seconds)
        print(json.dumps(dict(mode=a.mode,source_ids=[json.loads(r.value)['event_id'] for r in records],
                              acknowledged=len(offsets),offsets=offsets)),flush=True)
    finally:
        producer.close(timeout=10)


if __name__ == '__main__':
    main()
