"""S3.04 smoke: Kafka GPS and real periodic scans in an isolated Compose stack."""
import argparse
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from kafka import KafkaConsumer, KafkaProducer, TopicPartition

from delivery_shared.alerts import apply_gps_alerts, episode_id
from delivery_shared.config import get_kafka_bootstrap_servers
from delivery_shared.kafka_producer import idempotent_producer_options
from dlq_acceptance import GROUP, GPS, ORDERS, connection, payload, require
from reliable_consumer_acceptance import query, wait_for, committed, assert_dlq_empty

UTC = timezone.utc
GPS_PARTITION = TopicPartition(GPS, 0)
SOURCE = [TopicPartition(topic, p) for topic in (GPS, ORDERS) for p in range(3)]
DLQ = [TopicPartition(topic + "-dlq-ops", p) for topic in (GPS, ORDERS) for p in range(3)]


def now():
    return datetime.now(UTC)


def gps(driver, at, speed):
    return dict(event_id=str(uuid4()), event_type="GPS_UPDATE", schema_version=2,
                driver_id=driver, latitude=33.5, longitude=-7.5, speed_kmh=speed,
                gps_accuracy_m=8, event_time=at.isoformat(), produced_at=now().isoformat())


def send(reader, producer, *events):
    for event in events:
        offset = producer.send(GPS, key=str(event["driver_id"]).encode(),
                               value=payload(event), partition=0).get(timeout=20).offset
    wait_for("GPS source offsets", lambda: committed(reader, GPS_PARTITION) == offset + 1)


def driver(conn, name):
    return query(conn, "INSERT INTO drivers(name) VALUES (%s) RETURNING driver_id", (name,))[0][0]


def order(conn, driver_id, customer, created, assigned, promised):
    oid = query(conn, """INSERT INTO orders(customer_id,merchant_id,zone_id,
        amount,currency,promised_at,created_at) VALUES (%s,1,1,25,'MAD',%s,%s)
        RETURNING order_id""", (customer, promised, created))[0][0]
    query(conn, """UPDATE orders SET status='ASSIGNED',driver_id=%s,updated_at=%s
        WHERE order_id=%s""", (driver_id, assigned, oid))
    return oid


def by_type(conn, driver_id, kind):
    return query(conn, """SELECT alert_id::text,status,evidence_count,normal_streak,
        last_event_id,reason FROM alerts WHERE driver_id=%s AND alert_type=%s ORDER BY id""",
        (driver_id, kind))


def transitions(conn, alert_id):
    return query(conn, """SELECT status,reason FROM alert_state_changes
        WHERE alert_id=%s ORDER BY change_id""", (alert_id,))


def verify_speed(conn, reader, producer, all_events):
    d = driver(conn, "S304 speed")
    base = now()-timedelta(seconds=30)
    first, second, late, normal, late_high, normal2, reopened = [
        gps(d, base+timedelta(seconds=t), s)
        for t, s in ((1,160),(3,170),(2,40),(4,130),(3.5,160),(5,40),(6,175))]
    all_events.extend([first, second, late, normal, late_high, normal2, reopened])
    identity = episode_id("ANOMALOUS_SPEED", d, first["event_id"])
    send(reader, producer, first, second, second, late, normal, late_high)
    require(by_type(conn,d,"ANOMALOUS_SPEED") ==
            [(identity,"ACTIVE",2,1,second["event_id"],"SPEED_ABOVE_THRESHOLD")],
            "Speed episode affected by duplicate or late event")
    require(transitions(conn,identity) == [("ACTIVE","SPEED_ABOVE_THRESHOLD")],
            "Duplicate ACTIVE history")
    send(reader, producer, normal2, normal2)
    require(by_type(conn,d,"ANOMALOUS_SPEED") ==
            [(identity,"RESOLVED",2,2,second["event_id"],"TWO_NORMAL_POSITIONS")],
            "Two normal current positions did not resolve the episode")
    require(transitions(conn,identity) == [("ACTIVE","SPEED_ABOVE_THRESHOLD"),
            ("RESOLVED","TWO_NORMAL_POSITIONS")], "Wrong speed history")
    send(reader, producer, reopened)
    second_id = episode_id("ANOMALOUS_SPEED",d,reopened["event_id"])
    require(len(by_type(conn,d,"ANOMALOUS_SPEED")) == 2 and
            by_type(conn,d,"ANOMALOUS_SPEED")[1][:2] == (second_id,"ACTIVE"),
            "New speed episode did not open")
    print("PASS: speed lifecycle, replay, late GPS, two normal positions, new episode", flush=True)


def verify_scans(conn, reader, producer, all_events):
    d = driver(conn, "S304 assigned")
    base = now()
    # Publish the stale but valid position BEFORE assignment; the scan's
    # reference will be this position, not the earlier assignment.
    previous = gps(d, base-timedelta(minutes=7), 40)
    all_events.append(previous)
    send(reader, producer, previous)
    created = base-timedelta(minutes=12)
    assigned = base-timedelta(minutes=9)
    promised = base-timedelta(minutes=2)
    oids = [order(conn,d,c,created,assigned,promised) for c in (93401,93402)]
    inactive_id = episode_id("DRIVER_INACTIVE",d,
                            datetime.fromisoformat(previous["event_time"]).astimezone(UTC).isoformat())
    delays = [episode_id("DELIVERY_DELAY", oid) for oid in oids]
    ids = [inactive_id, *delays]

    def active():
        return query(conn, """SELECT count(*) FROM alerts WHERE alert_id::text=ANY(%s)
            AND status='ACTIVE'""", (ids,))[0][0] == 3

    wait_for("one inactivity and two overdue orders", active, timeout=30)
    # Wait for two additional real aggregator cycles, without sleeping minutes.
    cycles = query(conn,"SELECT count(*) FROM technical.pipeline_metrics WHERE metric_name='job_execution' AND tags->>'job'='alert_scan' AND tags->>'status'='SUCCESS'")[0][0]
    wait_for("two repeated scans", lambda: query(conn,"SELECT count(*) FROM technical.pipeline_metrics WHERE metric_name='job_execution' AND tags->>'job'='alert_scan' AND tags->>'status'='SUCCESS'")[0][0]
             >= cycles+2, timeout=30)
    require(len(by_type(conn,d,"DRIVER_INACTIVE")) == 1, "Inactivity must be per driver")
    for identity in ids:
        require(len(transitions(conn,identity)) == 1, "Scan duplicated ACTIVE transition")
    require(query(conn, """SELECT count(*) FROM alerts WHERE alert_id::text=ANY(%s)
        AND (details->>'delay_minutes')::numeric > 0""", (delays,))[0][0] == 2,
        "Delay must be positive and based on promised_at")
    print("PASS: actual scans, one inactivity for two assignments, two overdue episodes", flush=True)

    late = gps(d, base-timedelta(minutes=8),160)
    all_events.append(late)
    send(reader,producer,late)
    require(active() and not by_type(conn,d,"ANOMALOUS_SPEED"),
            "Older valid GPS changed current alert state")
    require(query(conn,"SELECT event_id FROM driver_positions_current WHERE driver_id=%s",(d,))
            == [(previous["event_id"],)], "Older position replaced current")
    resumed = gps(d,now()-timedelta(seconds=1),40)
    all_events.append(resumed)
    send(reader,producer,resumed,resumed)
    require(transitions(conn,inactive_id) == [("ACTIVE","GPS_INACTIVE"),("RESOLVED","GPS_RESUMED")],
            "GPS did not resolve inactivity exactly once")
    query(conn,"UPDATE orders SET status='CANCELLED',cancellation_reason='TEST' WHERE order_id=%s",(oids[0],))
    for status in ("PICKED_UP","IN_TRANSIT","DELIVERED"):
        query(conn,"UPDATE orders SET status=%s WHERE order_id=%s",(status,oids[1]))
    wait_for("terminal order resolution",lambda: query(conn,
             """SELECT count(*) FROM alerts WHERE alert_id::text=ANY(%s) AND status='RESOLVED'""",
             (delays,))[0][0] == 2,timeout=30)
    for identity in delays:
        require(transitions(conn,identity) == [("ACTIVE","PROMISE_EXCEEDED"),
                ("RESOLVED","ORDER_TERMINAL")], "Wrong overdue history")
    print("PASS: late GPS ignored by alerts, current GPS resolves inactivity, delivery and cancellation resolve delays", flush=True)

    # A fresh assignment without GPS must not be inactive yet.
    fresh = driver(conn,"S304 fresh assignment")
    timestamp = now()-timedelta(seconds=1)
    fresh_oid = order(conn,fresh,93403,timestamp,timestamp,now()+timedelta(minutes=30))
    cycles = query(conn,"SELECT count(*) FROM technical.pipeline_metrics WHERE metric_name='job_execution' AND tags->>'job'='alert_scan' AND tags->>'status'='SUCCESS'")[0][0]
    wait_for("fresh assignment scanned",lambda: query(conn,"SELECT count(*) FROM technical.pipeline_metrics WHERE metric_name='job_execution' AND tags->>'job'='alert_scan' AND tags->>'status'='SUCCESS'")[0][0]
             >= cycles+2,timeout=30)
    require(not by_type(conn,fresh,"DRIVER_INACTIVE"),"Fresh assignment falsely inactive")
    query(conn,"UPDATE orders SET status='CANCELLED',cancellation_reason='TEST' WHERE order_id=%s",(fresh_oid,))

    # Backdate a separate assignment; cancel it without publishing GPS.
    ended = driver(conn,"S304 ended assignment")
    end_oid = order(conn,ended,93404,created,assigned,base+timedelta(minutes=30))
    wait_for("inactive assignment without GPS",lambda: by_type(conn,ended,"DRIVER_INACTIVE"),timeout=30)
    end_id = by_type(conn,ended,"DRIVER_INACTIVE")[0][0]
    query(conn,"UPDATE orders SET status='CANCELLED',cancellation_reason='TEST' WHERE order_id=%s",(end_oid,))
    wait_for("end of assignment resolves inactivity",lambda: transitions(conn,end_id) ==
             [("ACTIVE","GPS_INACTIVE"),("RESOLVED","ASSIGNMENT_ENDED")],timeout=30)
    print("PASS: fresh assignment protected; ending an assignment resolves inactivity", flush=True)


def verify_expiry(conn):
    d = driver(conn,"S304 aged speed fixture")
    eid = str(uuid4())
    identity = episode_id("ANOMALOUS_SPEED",d,eid)
    # Explicit synthetic aged episode, created atomically with its original
    # state history; only the real aggregator may resolve it.
    conn.autocommit = False
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(203,%s)",(d,))
            apply_gps_alerts(cur,d,eid,160,now()-timedelta(minutes=11))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.autocommit = True
    wait_for("aged speed expiry by aggregator",lambda: transitions(conn,identity) ==
             [("ACTIVE","SPEED_ABOVE_THRESHOLD"),("RESOLVED","SPEED_EPISODE_EXPIRED")],timeout=30)
    print("PASS: real periodic expiration of synthetic aged episode (no 10-minute sleep)",flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--isolated",action="store_true",required=True)
    parser.parse_args()
    require(get_kafka_bootstrap_servers()=="kafka:19092","Expected isolated broker")
    conn = connection()
    conn.autocommit = True
    reader = producer = None
    try:
        require(query(conn,"SELECT current_database()")[0][0]=="fleet_s304","Expected test database")
        require(query(conn,"SELECT count(*) FROM processed_events")[0][0]==0,"Nonempty processed_events")
        reader = KafkaConsumer(bootstrap_servers=get_kafka_bootstrap_servers(),group_id=GROUP,
                               enable_auto_commit=False)
        require(all(v==0 for v in reader.end_offsets(SOURCE+DLQ,timeout_ms=10000).values()),
                "Nonempty Kafka topics")
        producer = KafkaProducer(bootstrap_servers=get_kafka_bootstrap_servers(),
                                 **idempotent_producer_options())
        events = []
        verify_speed(conn,reader,producer,events)
        verify_scans(conn,reader,producer,events)
        verify_expiry(conn)
        ids = [e["event_id"] for e in events]
        for table in ("processed_events","driver_positions"):
            require(dict(query(conn,f"SELECT event_id,count(*) FROM {table} WHERE event_id=ANY(%s) GROUP BY event_id",
                               (ids,))) == dict.fromkeys(ids,1),f"Duplicate or missing effect in {table}")
        ends = reader.end_offsets(SOURCE,timeout_ms=10000)
        require(all(committed(reader,p)==end for p,end in ends.items()),"Consumer lag is nonzero")
        assert_dlq_empty(conn,reader)
        print(f"PASS: {len(ids)} unique GPS effects; source lag=0; DLQ empty",flush=True)
        print("S3.04 ACCEPTANCE PASS",flush=True)
    finally:
        if producer is not None:
            producer.close(timeout=5)
        if reader is not None:
            reader.close(autocommit=False,timeout_ms=5000)
        conn.close()


if __name__=="__main__":
    main()
