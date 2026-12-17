"""Order crash test using real PostgreSQL trigger and db-producer, never direct Kafka writes."""
import argparse
import json
import os
import time

from kafka import TopicPartition
from crash_acceptance import rows, offset, end_offsets, assert_no_rejects, SOURCE
from dlq_acceptance import GROUP, ORDERS, connection, consumer, require

PARTITIONS = [TopicPartition(ORDERS, p) for p in range(3)]
CUSTOMERS = (306001, 306002)
STATUSES = ("CREATED", "ASSIGNED", "CANCELLED")


def fixture(index):
    if not 0 <= index < 6:
        raise ValueError("Invalid crash index")
    return CUSTOMERS[index // 3], index % 3 + 1, STATUSES[index % 3]


def wait_for(label, condition, timeout=120):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = condition()
        if result:
            return result
        time.sleep(0.3)
    raise RuntimeError("Timeout: " + label)


def snapshot():
    scanner = consumer()
    try:
        scanner.assign(PARTITIONS)
        starts = scanner.beginning_offsets(PARTITIONS)
        ends = end_offsets(scanner, PARTITIONS)
        require(all(v == 0 for v in starts.values()), "Source retention changed")
        for tp in PARTITIONS:
            scanner.seek(tp, starts[tp])
        records = []
        deadline = time.monotonic() + 60
        while any(scanner.position(tp) < ends[tp] for tp in PARTITIONS):
            require(time.monotonic() < deadline, "Kafka snapshot timeout")
            for tp, batch in scanner.poll(timeout_ms=500, max_records=100).items():
                records.extend(r for r in batch if r.offset < ends[tp])
        return records
    finally:
        scanner.close()


def drain(conn, reader):
    wait_for("Outbox publication", lambda: rows(conn,
             "SELECT count(*) FROM outbox_events WHERE NOT published") == [(0,)])
    ends = end_offsets(reader, SOURCE)
    wait_for("consumer offsets", lambda: all(offset(reader, tp) == end for tp, end in ends.items()))
    assert_no_rejects(conn, reader)


def create_target(conn, index):
    customer, seq, status = fixture(index)
    with conn.cursor() as cur:
        if seq == 1:
            cur.execute("""INSERT INTO orders(customer_id, merchant_id, zone_id, amount, currency,
                promised_at,pickup_lat,pickup_lon,delivery_lat,delivery_lon)
                VALUES (%s,1,1,100,'MAD',now()+interval '30 minutes',33.5,-7.5,33.51,-7.51)
                RETURNING order_id""", (customer,))
        elif seq == 2:
            cur.execute("""UPDATE orders SET status='ASSIGNED',driver_id=1
                WHERE customer_id=%s AND NOT legacy_order AND status='CREATED' RETURNING order_id""", (customer,))
        else:
            cur.execute("""UPDATE orders SET status='CANCELLED',cancellation_reason='CUSTOMER_REQUEST'
                WHERE customer_id=%s AND NOT legacy_order AND status='ASSIGNED' RETURNING order_id""", (customer,))
        ids = cur.fetchall()
        require(len(ids) == 1, "Fixture mutation must affect exactly one order")
        oid = ids[0][0]
    result = rows(conn, """SELECT payload->>'event_id',payload->>'status' FROM outbox_events
           WHERE aggregateid=%s AND event_seq=%s""", (str(oid),seq))
    require(len(result)==1 and result[0][1]==status, "Missing real trigger event")
    eid = result[0][0]
    wait_for("db-producer ACK", lambda: rows(conn,
             "SELECT published FROM outbox_events WHERE id=%s", (eid,)) == [(True,)])
    found = [r for r in snapshot() if json.loads(r.value)["event_id"] == eid]
    require(len(found) == 1, "Expected one real Kafka record")
    record = found[0]
    require(record.key == str(oid).encode(), "Bad Kafka order key")
    print(f"TARGET={eid}|{record.partition}|{record.offset}", flush=True)


def checkpoint(conn, reader, eid, partition, physical, effects, committed, wait):
    tp = TopicPartition(ORDERS, partition)
    if wait:
        wait_for("target committed", lambda: offset(reader, tp) == committed)
    require(offset(reader, tp) == committed, "Unexpected committed offset")
    require(end_offsets(reader,[tp])[tp] == physical+1, "Unexpected source end")
    outbox = rows(conn, "SELECT published,payload FROM outbox_events WHERE id=%s", (eid,))
    require(len(outbox)==1 and outbox[0][0], "Missing durable Outbox")
    payload = outbox[0][1]
    p = rows(conn, "SELECT md5(to_jsonb(p)::text) FROM processed_events p "
             "WHERE consumer_group=%s AND event_id=%s", (GROUP,eid))
    h = rows(conn, "SELECT md5(to_jsonb(h)::text),order_id,event_seq,status,received_at "
             "FROM order_status_history h WHERE event_id=%s", (eid,))
    require(len(p)==len(h)==effects, "Unexpected history or dedup effect")
    if h:
        require(h[0][1:4] == (payload["order_id"],payload["event_seq"],payload["status"])
                and h[0][4] is not None, "Wrong history effect")
    assert_no_rejects(conn, reader)
    print(f"PASS: order={payload['order_id']} seq={payload['event_seq']} offset={committed} durable_effects={effects}",flush=True)
    print("FINGERPRINT="+":".join(x[0] for x in p+h),flush=True)


def reconcile(conn, reader):
    drain(conn, reader)
    source = rows(conn, "SELECT payload->>'event_id',aggregateid,payload FROM outbox_events")
    expected = {eid: (str(key).encode(),payload) for eid,key,payload in source}
    require(len(expected)==len(source), "Duplicate Outbox identity")
    actual = {}
    for r in snapshot():
        payload = json.loads(r.value)
        eid = payload["event_id"]
        require(eid not in actual,"Duplicate physical Kafka identity")
        actual[eid] = (r.key,payload)
    require(actual==expected,"Kafka/Outbox identity, key or payload mismatch")
    processed = rows(conn,"SELECT event_id FROM processed_events WHERE consumer_group=%s",(GROUP,))
    require(set(x[0] for x in processed)==set(expected) and len(processed)==len(expected),
            "Processed identities differ from Outbox")
    require(rows(conn, "SELECT count(*) FROM order_status_history") == [(len(expected),)],
            "History count mismatch")
    new = rows(conn, """SELECT o.customer_id,h.event_seq,h.status,h.event_id
        FROM order_status_history h JOIN orders o USING(order_id)
        WHERE NOT o.legacy_order AND h.schema_version=2 AND h.received_at IS NOT NULL
        ORDER BY o.customer_id,h.event_seq""")
    require([x[:3] for x in new] == [fixture(i) for i in range(6)],"Wrong V2 histories")
    for _,seq,status,eid in new:
        require(eid in expected and expected[eid][1]["event_seq"]==seq
                and expected[eid][1]["status"]==status,"History/Outbox mismatch")
    require(rows(conn,"SELECT customer_id,event_seq,status FROM orders WHERE NOT legacy_order ORDER BY customer_id")
            == [(c,3,"CANCELLED") for c in CUSTOMERS],"Wrong current order state")
    print(f"PASS: Outbox={len(expected)}, Kafka={len(actual)}, processed={len(processed)}, "
          "new V2 history=6, orders=2, DLQ=0, lag=0",flush=True)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--isolated",action="store_true")
    p.add_argument("phase",choices=("drain","create","checkpoint","reconcile"))
    p.add_argument("--index",type=int,default=0)
    p.add_argument("--event-id")
    p.add_argument("--partition",type=int)
    p.add_argument("--physical",type=int)
    p.add_argument("--effects",type=int,choices=(0,1))
    p.add_argument("--committed",type=int)
    p.add_argument("--wait",action="store_true")
    a=p.parse_args()
    require(a.isolated and os.environ.get("POSTGRES_DB")=="fleet_s306"
            and os.environ.get("KAFKA_BOOTSTRAP_SERVERS")=="kafka:19092","Not isolated")
    conn=connection()
    conn.autocommit=True
    reader=consumer(GROUP)
    try:
        if a.phase=="drain":
            drain(conn,reader)
            print("PASS: legacy baseline drained",flush=True)
        elif a.phase=="create":
            create_target(conn,a.index)
        elif a.phase=="checkpoint":
            checkpoint(conn,reader,a.event_id,a.partition,a.physical,a.effects,a.committed,a.wait)
        else:
            reconcile(conn,reader)
    finally:
        reader.close(autocommit=False)
        conn.close()


if __name__=="__main__":
    main()
