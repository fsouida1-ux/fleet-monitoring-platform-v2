"""Pure reconciliation for an intentional two-publisher overlap."""
from collections import Counter, defaultdict
from s502_contract import parse_payload, require, same_json


def classify_records(records, expected, *, complete=True):
    """Group by identity and publisher; CDC's qualified headers distinguish its copies.

    db-producer sends neither id nor type headers. CDC must send both exactly.
    Replays with the same event_id are acceptable only with the same key/payload.
    Never infer the publisher from message timestamp or arrival order.
    """
    counts = defaultdict(Counter)
    partitions = defaultdict(set)
    for record in records:
        body = parse_payload(record.value)
        eid = body.get("event_id")
        require(isinstance(eid, str) and eid in expected, "Unexpected event identity")
        key, event_type, original = expected[eid]
        require(record.key == key and same_json(body, original),
                f"{eid}: key or canonical payload mismatch")
        headers = record.headers or []
        ids = [v for k, v in headers if k == "id"]
        types = [v for k, v in headers if k == "type"]
        if ids or types:
            require(ids == [eid.encode()] and types == [event_type.encode()],
                    f"{eid}: CDC headers mismatch")
            publisher = "cdc"
        else:
            publisher = "legacy"
        counts[eid][publisher] += 1
        partitions[key].add(record.partition)
    require(all(len(p) == 1 for p in partitions.values()), "Same key across multiple partitions")
    if complete:
        require(set(counts) == set(expected), "Missing source identity")
    return dict(counts)


def require_publishers(counts, identities, *, legacy=None, cdc=None):
    """None = not constrained; True = at least one, False = exactly zero."""
    for eid in identities:
        seen = counts.get(eid, {})
        for name, required in (("legacy", legacy), ("cdc", cdc)):
            if required is not None:
                require(bool(seen.get(name, 0)) == required,
                        f"{eid}: unexpected/missing {name} copy")


def copies(counts):
    return sum(sum(v.values()) for v in counts.values())
