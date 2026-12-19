"""S5.02 qualification: isolated DB/Kafka/Connect, real db-producer and test topic."""
from contextlib import closing
from pathlib import Path
import json
import os
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

import psycopg2
from kafka import KafkaConsumer, TopicPartition

from s502_contract import check_records, parse_payload, require

TEST = "orders-events-cdc-test"
PROD = "orders-events"
CONFIG_TOPIC = "fleet-cdc-connect-configs"
NAME = "fleet-orders-cdc-test"
SLOT = "fleet_outbox_test"
CREDENTIAL_REF = "${fleetenv:CDC_POSTGRES_PASSWORD}"


def query(conn, sql, args=()):
    with conn.cursor() as cur:
        cur.execute(sql, args)
        return cur.fetchall() if cur.description else None


def wait_for(label, predicate, timeout=120):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(0.5)
    raise RuntimeError(f"Timeout: {label}")


def redact(value):
    for name in ("POSTGRES_PASSWORD", "CDC_POSTGRES_PASSWORD"):
        secret = os.environ.get(name)
        if secret:
            value = value.replace(secret, "[REDACTED]")
    return value


def rest(path, method="GET", config=None):
    data = None if config is None else json.dumps(config).encode()
    req = Request(os.environ["S502_CONNECT_URL"] + path, data=data, method=method,
                  headers={"Content-Type": "application/json", "Accept": "application/json"})
    deadline = time.monotonic() + 60
    while True:
        try:
            with urlopen(req, timeout=15) as response:
                raw = response.read()
                return json.loads(raw) if raw else None
        except HTTPError as exc:
            message = redact(exc.read().decode("utf-8", errors="replace"))
            if exc.code not in (409, 502, 503, 504) or time.monotonic() >= deadline:
                raise RuntimeError(f"Connect REST {method} {path}: HTTP {exc.code}: {message[:1500]}") from None
        except (URLError, TimeoutError):
            if time.monotonic() >= deadline:
                raise RuntimeError(f"Connect REST unavailable: {method} {path}") from None
        time.sleep(1)


def snapshot(topic, count=3):
    """Independent, read-only snapshot of a fixed range of physical Kafka offsets."""
    with closing(KafkaConsumer(bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
                               group_id=None, enable_auto_commit=False,
                               request_timeout_ms=20000)) as scan:
        tps = [TopicPartition(topic, i) for i in range(count)]
        require(scan.partitions_for_topic(topic) == set(range(count)), f"{topic}: unexpected partitions")
        scan.assign(tps)
        starts = scan.beginning_offsets(tps)
        ends = scan.end_offsets(tps)
        for tp in tps:
            scan.seek(tp, starts[tp])
        records = []
        deadline = time.monotonic() + 30
        while any(scan.position(tp) < ends[tp] for tp in tps):
            require(time.monotonic() < deadline, f"{topic}: snapshot timeout")
            for tp, batch in scan.poll(timeout_ms=500, max_records=100).items():
                records.extend(rec for rec in batch if rec.offset < ends[tp])
        return records


def source(conn, order_ids=None, *, cdc):
    sql = "SELECT id::text, aggregateid, type, payload::text FROM outbox_events"
    if order_ids is not None:
        rows = query(conn, sql + " WHERE aggregateid = ANY(%s)", ([str(i) for i in order_ids],))
    else:
        rows = query(conn, sql)
    result = {}
    for row_id, key, event_type, raw in rows:
        body = parse_payload(raw)
        eid = body.get("event_id")
        require(isinstance(eid, str) and eid not in result, "Invalid or duplicate Outbox event identity")
        require(body.get("event_type") == event_type, "Outbox type mismatch")
        if cdc:
            require(eid == row_id, "New V2/legacy-continuation event ID must match Outbox UUID")
        result[eid] = (key.encode("utf-8"), event_type, body)
    return result


def wait_published(conn):
    wait_for("db-producer marks Outbox published",
             lambda: query(conn, "SELECT count(*) FROM outbox_events WHERE NOT published") == [(0,)])


def wait_count(topic, expected_count):
    def check():
        records = snapshot(topic)
        require(len(records) <= expected_count, f"{topic}: unexpected extra record(s)")
        if len(records) == expected_count:
            return records
        return None
    return wait_for(f"{topic} reaches {expected_count} records", check)


def connector_running():
    status = rest(f"/connectors/{NAME}/status")
    tasks = status.get("tasks", [])
    for part in [status.get("connector", {}), *tasks]:
        if part.get("state") == "FAILED":
            raise RuntimeError("Connector/task FAILED: " + redact(str(part.get("trace", "")))[:2000])
    return status.get("connector", {}).get("state") == "RUNNING" and len(tasks) == 1 and tasks[0]["state"] == "RUNNING"


def slot_active(conn):
    return query(conn, """SELECT plugin, active FROM pg_replication_slots
                           WHERE slot_name=%s AND database=current_database()""", (SLOT,)) == [("pgoutput", True)]


def create_order(conn, customer, amount):
    return query(conn, """INSERT INTO orders(customer_id,merchant_id,zone_id,amount,currency,promised_at)
        VALUES (%s,(SELECT min(merchant_id) FROM merchants),(SELECT min(zone_id) FROM zones),
        %s,'MAD',now()+interval '30 minutes') RETURNING order_id""", (customer, amount))[0][0]


def create_events(conn):
    """All writes use the real order trigger; one existing legacy order is continued."""
    driver = query(conn, "SELECT min(driver_id) FROM drivers")[0][0]
    delivered = create_order(conn, 950201, "150.25")
    query(conn, "UPDATE orders SET status='ASSIGNED',driver_id=%s WHERE order_id=%s", (driver, delivered))
    for status in ("PICKED_UP", "IN_TRANSIT", "DELIVERED"):
        query(conn, "UPDATE orders SET status=%s WHERE order_id=%s", (status, delivered))
    cancelled = create_order(conn, 950202, "20.10")
    query(conn, "UPDATE orders SET status='CANCELLED',cancellation_reason='CUSTOMER_REQUEST' WHERE order_id=%s",
          (cancelled,))
    legacy = query(conn, "SELECT min(order_id) FROM orders WHERE legacy_order AND status='CREATED'")[0][0]
    require(legacy is not None, "Missing legacy CREATED fixture")
    query(conn, "UPDATE orders SET status='ASSIGNED',driver_id=%s WHERE order_id=%s", (driver, legacy))
    return delivered, cancelled, legacy


def guard():
    require(os.environ.get("FLEET_S502_ISOLATED") == "1" and os.environ.get("POSTGRES_DB") == "fleet_s502"
            and os.environ.get("POSTGRES_HOST") == "127.0.0.1", "Refusing non-isolated qualification")
    require(os.environ["KAFKA_BOOTSTRAP_SERVERS"].startswith("127.0.0.1:")
            and os.environ["S502_CONNECT_URL"].startswith("http://127.0.0.1:"),
            "Refusing non-local endpoints")


def run(conn):
    print("=== 2. BASELINE V1: REAL DB-PRODUCER ===", flush=True)
    require(query(conn, "SELECT current_database()") == [("fleet_s502",)], "Wrong DB")
    historical = source(conn, cdc=False)
    require(len(historical) == 12, "Expected 12 historical seed events")
    wait_published(conn)
    check_records(wait_count(PROD, len(historical)), historical, cdc=False)
    require(not snapshot(TEST), "Test topic must be empty before registration")
    require(rest("/connectors") == [], "Unexpected existing connector")
    require(query(conn, "SELECT count(*) FROM pg_replication_slots") == [(0,)], "Unexpected existing slot")
    print("[PASS] 12 historical events really ACKed by db-producer; test topic empty.", flush=True)

    print("=== 3. REGISTER TEST-ONLY CONNECTOR ===", flush=True)
    config_path = Path(__file__).resolve().parents[2] / "infrastructure/cdc/orders-test-connector.json"
    config = json.loads(config_path.read_text(encoding="utf-8"))
    require(config["transforms.outbox.route.topic.replacement"] == TEST
            and config["slot.name"] == SLOT and config["snapshot.mode"] == "no_data"
            and config["database.password"] == CREDENTIAL_REF, "Unsafe test connector config")
    rest(f"/connectors/{NAME}/config", "PUT", config)
    wait_for("connector and task RUNNING", connector_running)
    wait_for("pgoutput slot active", lambda: slot_active(conn))
    require(rest("/connectors") == [NAME], "Unexpected registered connector")
    # Check actual persisted worker configuration, not only the request template.
    config_records = snapshot(CONFIG_TOPIC, 1)
    require(any(r.value and CREDENTIAL_REF.encode() in r.value for r in config_records),
            "Credential placeholder missing from persisted config")
    secret = os.environ["CDC_POSTGRES_PASSWORD"].encode()
    require(all(r.value is None or secret not in r.value for r in config_records),
            "Plaintext CDC password found in Connect config topic")
    print("[PASS] Test connector RUNNING, slot active, credential placeholder stored (not plaintext).", flush=True)

    print("=== 4. REAL ORDER EVENTS AND CONTRACT ===", flush=True)
    delivered, cancelled, legacy = create_events(conn)
    all_for_orders = source(conn, (delivered, cancelled, legacy), cdc=False)
    new = {eid: item for eid, item in all_for_orders.items() if eid not in historical}
    require(len(new) == 8, "Expected 5 delivery, 2 cancellation and 1 legacy continuation events")
    actual_uuid = query(conn, """SELECT count(*) FROM outbox_events
        WHERE payload->>'event_id' = id::text AND payload->>'event_id' = ANY(%s)""", (list(new),))
    require(actual_uuid == [(8,)], "New Outbox UUID mismatch")
    require(sum(item[2]["schema_version"] == 1 for item in new.values()) == 1, "Expected one new legacy continuation")
    records = wait_count(TEST, len(new))
    check_records(records, new, cdc=True)
    wait_published(conn)
    check_records(wait_count(PROD, len(historical) + len(new)), {**historical, **new}, cdc=False)
    print("[PASS] 8 events: exact JSON object, nulls/numbers, Kafka keys, id/type headers, sequences.", flush=True)
    print("[PASS] db-producer continues on orders-events; 12 historical IDs absent from CDC.", flush=True)

    print("=== 5. PUBLISHED UPDATE AND DELETE NEGATIVE TEST ===", flush=True)
    # All real published=false -> true updates above were ACK-driven by db-producer.
    # Delete exactly one already-published, newly generated test Outbox row.
    deleted = query(conn, """DELETE FROM outbox_events WHERE aggregateid=%s AND event_seq=2 AND published
                             RETURNING id::text""", (str(cancelled),))
    require(len(deleted) == 1 and deleted[0][0] in new, "Disposable DELETE fixture mismatch")
    # A later committed INSERT proves the stream progressed beyond preceding updates and DELETE.
    sentinel = create_order(conn, 950203, "9.99")
    last = source(conn, (sentinel,), cdc=True)
    require(len(last) == 1, "Sentinel missing")
    new.update(last)
    wait_count(TEST, len(new))
    wait_published(conn)
    wait_count(PROD, len(historical) + len(new))
    # Observe the bounded no-crash interval again to catch unintended extra records.
    time.sleep(5)
    check_records(snapshot(TEST), new, cdc=True)
    check_records(snapshot(PROD), {**historical, **new}, cdc=False)
    require(connector_running() and slot_active(conn), "Connector stopped during qualification")
    print("[PASS] Published UPDATEs and DELETE emitted no business event or tombstone; later INSERT received.", flush=True)
    print("[PASS] Final reconciliation: CDC 9 new / production 21 (12 historical + 9 new); zero extras.", flush=True)
    print("S5.02 OUTBOX EVENT ROUTER ACCEPTANCE PASSED", flush=True)


def main():
    guard()
    with closing(psycopg2.connect(host=os.environ["POSTGRES_HOST"], port=os.environ["POSTGRES_PORT"],
                                 dbname=os.environ["POSTGRES_DB"], user=os.environ["POSTGRES_USER"],
                                 password=os.environ["POSTGRES_PASSWORD"], connect_timeout=10,
                                 options="-c statement_timeout=10000")) as conn:
        conn.autocommit = True
        run(conn)


if __name__ == "__main__":
    main()
