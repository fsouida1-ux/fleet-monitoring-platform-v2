"""S4.05: six crash barriers, outage and exact source/target reconciliation."""
import argparse
from contextlib import closing
from datetime import datetime, timedelta
import json
import os

import clickhouse_connect
import psycopg2
from kafka import KafkaProducer, TopicPartition

from analytics_acceptance import (GPS, ORDERS, OPS, ANALYTICS, TOPICS,
                                  reader, partitions, snapshot, wait_for,
                                  offsets, query, require, encode)
from delivery_shared.config import get_kafka_bootstrap_servers, get_postgres_dsn
from delivery_shared.kafka_producer import idempotent_producer_options

SIZE = 500
CUSTOMER_BASE = 4050000
TABLES = {GPS: "gps_events", ORDERS: "order_events"}
DLQS = [topic + "-dlq-" + role for topic in TOPICS for role in ("ops", "analytics")]


def gps_event(index):
    require(0 <= index < SIZE, "GPS fixture index out of range")
    at = datetime.fromisoformat(os.environ["S405_START"]) + timedelta(seconds=index)
    return dict(event_id=f"00000405-0000-4000-8000-{index:012d}",
                schema_version=2, event_type="GPS_UPDATE", driver_id=1,
                latitude=33.5, longitude=-7.5, speed_kmh=0, gps_accuracy_m=5.0,
                event_time=at.isoformat(), produced_at=at.isoformat())


def publish_gps(start, stop):
    require(0 <= start < stop <= SIZE, "Bad publication range")
    tp = TopicPartition(GPS, 0)
    with closing(reader()) as scan:
        require(scan.end_offsets([tp])[tp] == start, "Unexpected GPS source end")
    producer = KafkaProducer(bootstrap_servers=get_kafka_bootstrap_servers(),
                             **idempotent_producer_options())
    try:
        for low in range(start, stop, 100):
            futures = [producer.send(GPS, partition=0, key=b"1", value=encode(gps_event(i)))
                       for i in range(low, min(stop, low + 100))]
            for i, future in enumerate(futures, low):
                ack = future.get(timeout=20)
                require((ack.partition, ack.offset) == (0, i), "Unexpected GPS ACK")
    finally:
        producer.close(timeout=10)
    print(f"GPS ACK: {start}..{stop-1}", flush=True)


def create_orders(conn, start, stop):
    require(0 <= start < stop <= SIZE, "Bad order range")
    ids = query(conn, """INSERT INTO orders(customer_id,merchant_id,zone_id,amount,currency,
        promised_at,pickup_lat,pickup_lon,delivery_lat,delivery_lon)
        SELECT %s + i,1,1,100,'MAD',now()+interval '30 minutes',33.5,-7.5,33.51,-7.51
        FROM generate_series(%s,%s) AS i RETURNING order_id""",
        (CUSTOMER_BASE, start, stop-1))
    require(len(ids) == stop-start, "Missing new orders")
    wait_outbox(conn)
    return [x[0] for x in ids]


def wait_outbox(conn):
    wait_for("Outbox publication", lambda: query(conn,
             "SELECT count(*) FROM outbox_events WHERE NOT published") == [(0,)], timeout=300)


def no_rejections(conn):
    require(query(conn, "SELECT count(*) FROM invalid_events") == [(0,)], "Unexpected quarantine")
    require(not snapshot(DLQS), "Unexpected DLQ record")


def ends():
    with closing(reader()) as scan:
        return scan.end_offsets(partitions(TOPICS))


def drain(conn):
    wait_outbox(conn)
    expected = ends()
    for group in (OPS, ANALYTICS):
        with closing(reader(group)) as scan:
            def drained():
                actual = {tp: scan.committed(tp, timeout_ms=5000) or 0 for tp in expected}
                require(all(actual[tp] <= expected[tp] for tp in expected), "Offset exceeds source end")
                return actual == expected
            wait_for(group + " drain", drained, timeout=300)
        print(f"{group}: committed={expected}", flush=True)
    no_rejections(conn)


def target(conn, topic, index):
    if topic == GPS:
        publish_gps(index, index+1)
        eid = gps_event(index)["event_id"]
    else:
        oid, = create_orders(conn, index, index+1)
        eid, = query(conn, "SELECT payload->>'event_id' FROM outbox_events WHERE aggregateid=%s AND event_seq=1",
                     (str(oid),))[0]
    records = [r for r in snapshot([topic]) if json.loads(r.value)["event_id"] == eid]
    require(len(records) == 1, "Missing or duplicate crash target")
    r = records[0]
    print(f"TARGET={eid}|{r.partition}|{r.offset}", flush=True)


def checkpoint(conn, ch, a):
    tp = TopicPartition(a.topic, a.partition)
    offsets(ANALYTICS, {tp: a.committed}, wait=a.wait)
    require(ends()[tp] == a.offset+1, "Unexpected source end at crash")
    table = TABLES[a.topic]
    logical = ch.query(f"SELECT event_id,source_partition,source_offset FROM raw.{table} FINAL "
                       "WHERE event_id={eid:String}", parameters={"eid": a.event_id}).result_rows
    require(logical == ([(a.event_id, a.partition, a.offset)] if a.effects else []),
            "Wrong logical ClickHouse effect")
    physical = ch.query(f"SELECT count() FROM raw.{table} WHERE event_id={{eid:String}}",
                        parameters={"eid": a.event_id}).result_rows[0][0]
    require(physical >= a.effects and (a.effects or physical == 0), "Wrong physical effect")
    no_rejections(conn)
    print(f"CHECKPOINT event_id={a.event_id} topic={a.topic} offset={a.committed} "
          f"logical={len(logical)} physical={physical}", flush=True)


def outage(conn):
    tp = TopicPartition(GPS, 0)
    require(ends()[tp] == 13, "Missing outage batch")
    offsets(OPS, {tp: 13})
    offsets(ANALYTICS, {tp: 3}, wait=False)
    no_rejections(conn)
    print("PASS: ClickHouse down; 10 GPS pending, analytics offset=3, ops offset=13, DLQ=0", flush=True)


def reconcile(conn, ch):
    drain(conn)
    source_orders = query(conn, "SELECT payload->>'event_id',aggregateid,payload FROM outbox_events")
    expected_orders = {eid: (str(key).encode(), payload) for eid, key, payload in source_orders}
    require(len(expected_orders) == len(source_orders), "Duplicate source order identity")
    campaign_orders = query(conn, """SELECT e.payload->>'event_id' FROM outbox_events e JOIN orders o
        ON e.aggregateid=o.order_id::text WHERE o.customer_id >= %s AND o.customer_id < %s""",
        (CUSTOMER_BASE, CUSTOMER_BASE+SIZE))
    require(len(campaign_orders) == SIZE and len(set(campaign_orders)) == SIZE, "Wrong order campaign size")
    expected_gps = {gps_event(i)["event_id"]: (b"1", gps_event(i)) for i in range(SIZE)}
    all_ids = set(expected_gps) | {row[0] for row in campaign_orders}
    require(len(all_ids) == 1000, "Wrong campaign cardinality")
    for topic, expected, history in ((GPS, expected_gps, "driver_positions"),
                                      (ORDERS, expected_orders, "order_status_history")):
        records = snapshot([topic])
        actual = {json.loads(r.value)["event_id"]: (r.key, json.loads(r.value)) for r in records}
        require(actual == expected, f"{topic}: source/Kafka mismatch")
        require(len(records) == len(expected), f"{topic}: unexpected source duplicates")
        logical = ch.query(f"SELECT event_id,source_topic,source_partition,source_offset,raw_payload "
                           f"FROM raw.{TABLES[topic]} FINAL").result_rows
        require(len(logical) == len(expected) and {r[0] for r in logical} == set(expected),
                f"{topic}: logical ClickHouse identity mismatch")
        by_id = {json.loads(r.value)["event_id"]: r for r in records}
        for eid, source_topic, partition, offset, raw in logical:
            r = by_id[eid]
            require((source_topic, partition, offset, raw) ==
                    (r.topic, r.partition, r.offset, r.value.decode()), f"{eid}: raw mismatch")
        ids = query(conn, f"SELECT event_id FROM {history}")
        require(len(ids) == len(expected) and {row[0] for row in ids} == set(expected),
                f"{topic}: operational history mismatch")
        physical = ch.query(f"SELECT count() FROM raw.{TABLES[topic]}").result_rows[0][0]
        require(physical >= len(logical), "Physical count below logical count")
        print(f"PASS: {topic}: source={len(expected)} Kafka={len(records)} PG={len(ids)} "
              f"CH_physical={physical} CH_logical={len(logical)} duplicates_now={physical-len(logical)}",
              flush=True)
    processed = query(conn, "SELECT event_id FROM processed_events WHERE consumer_group=%s", (OPS,))
    require(len(processed) == len(expected_gps)+len(expected_orders)
            and {row[0] for row in processed} == set(expected_gps)|set(expected_orders),
            "Operational dedup mismatch")
    print(f"PASS: 1000 campaign identities (500 GPS + 500 orders), "
          f"legacy baseline={len(expected_orders)-SIZE}, missing=0, logical duplicates=0, DLQ=0, lag=0", flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("phase", choices=("drain", "target", "checkpoint", "publish-gps", "outage", "finish", "reconcile"))
    p.add_argument("--topic", choices=TOPICS)
    p.add_argument("--index", type=int)
    p.add_argument("--stop", type=int)
    p.add_argument("--event-id")
    p.add_argument("--partition", type=int)
    p.add_argument("--offset", type=int)
    p.add_argument("--effects", type=int, choices=(0, 1))
    p.add_argument("--committed", type=int)
    p.add_argument("--wait", action="store_true")
    a = p.parse_args()
    require(os.getenv("S405_ISOLATED") == "1" and os.getenv("POSTGRES_DB") == "fleet_s405"
            and os.getenv("POSTGRES_HOST") == "postgres" and os.getenv("CLICKHOUSE_HOST") == "clickhouse"
            and get_kafka_bootstrap_servers() == "kafka:19092", "Disposable project required")
    conn = psycopg2.connect(get_postgres_dsn(), connect_timeout=5)
    conn.autocommit = True
    ch = None
    try:
        if a.phase in ("checkpoint", "reconcile"):
            ch = clickhouse_connect.get_client(host="clickhouse", username="fleet_analytics",
                password=os.environ["CLICKHOUSE_ANALYTICS_PASSWORD"], connect_timeout=5, send_receive_timeout=15)
        if a.phase == "drain":
            drain(conn)
        elif a.phase == "target":
            target(conn, a.topic, a.index)
        elif a.phase == "checkpoint":
            checkpoint(conn, ch, a)
        elif a.phase == "publish-gps":
            publish_gps(a.index, a.stop)
        elif a.phase == "outage":
            outage(conn)
        elif a.phase == "finish":
            publish_gps(13, SIZE)
            create_orders(conn, 3, SIZE)
        else:
            reconcile(conn, ch)
    finally:
        if ch is not None:
            ch.close()
        conn.close()


if __name__ == "__main__":
    main()
