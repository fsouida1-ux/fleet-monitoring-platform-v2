"""Pure comparison utilities for the CDC test (no broker/database dependencies)."""
import json
from collections import Counter, defaultdict
from decimal import Decimal


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def parse_payload(value):
    require(isinstance(value, (str, bytes)), "Kafka value is missing or not JSON")
    obj = json.loads(value, parse_float=Decimal)
    require(isinstance(obj, dict), "Kafka value must be a JSON object, not an escaped string")
    return obj


def same_json(left, right):
    """Exact logical JSON equality: preserve null/missing, boolean and number types."""
    if isinstance(left, dict) and isinstance(right, dict):
        return left.keys() == right.keys() and all(same_json(left[k], right[k]) for k in left)
    if isinstance(left, list) and isinstance(right, list):
        return len(left) == len(right) and all(same_json(a, b) for a, b in zip(left, right))
    if isinstance(left, bool) or isinstance(right, bool):
        return type(left) is type(right) and left == right
    if isinstance(left, (int, Decimal)) and isinstance(right, (int, Decimal)):
        return left == right
    return type(left) is type(right) and left == right


def check_records(records, expected, *, cdc):
    """Expected: event_id -> (key bytes, event_type, canonical JSON object)."""
    seen = Counter()
    sequences = defaultdict(list)
    for record in records:
        body = parse_payload(record.value)
        eid = body.get("event_id")
        require(isinstance(eid, str) and eid in expected, "Unexpected event identity in Kafka")
        key, event_type, original = expected[eid]
        require(record.key == key, f"{eid}: key mismatch")
        require(same_json(body, original), f"{eid}: Outbox/Kafka JSON mismatch")
        if cdc:
            for name, value in (("id", eid), ("type", event_type)):
                headers = [v for k, v in (record.headers or []) if k == name]
                require(headers == [value.encode("utf-8")], f"{eid}: header {name} mismatch")
            require(record.timestamp is not None and record.timestamp >= 0,
                    f"{eid}: Kafka timestamp missing")
            require(isinstance(body.get("event_seq"), int) and not isinstance(body["event_seq"], bool),
                    f"{eid}: event sequence missing or invalid")
            sequences[key].append((record.partition, record.offset, body["event_seq"]))
        seen[eid] += 1
    require(set(seen) == set(expected), "Event set mismatch")
    require(all(count == 1 for count in seen.values()), "Unexpected duplicate in no-crash qualification")
    for key, items in sequences.items():
        require(len({p for p, _, _ in items}) == 1, f"{key!r}: key split across partitions")
        seq = [n for _, _, n in sorted(items, key=lambda item: item[1])]
        require(seq == sorted(set(seq)), f"{key!r}: event_seq not in increasing order")
    return seen
