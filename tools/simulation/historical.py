"""Historical simulation. Pure planning; orders written exclusively through the trigger."""
import argparse
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from math import isfinite
from random import Random
import re
import time

from order_data import generate_order_data
from generator import GPSGenerator
from publisher import build_kafka_producer, publish_event


@dataclass(frozen=True)
class OrderPlan:
    created: datetime
    promised: datetime
    customer: int
    merchant: int
    zone: int
    amount: object
    coordinates: tuple
    driver: int
    transitions: tuple
    reason: str | None


def parse_utc(value):
    at = datetime.fromisoformat(value)
    if at.utcoffset() is None:
        raise ValueError('Explicit timezone required')
    return at.astimezone(timezone.utc)


def plan_orders(seed, start, end, count, merchants, zones, drivers):
    """Same inputs/reference IDs yield identical plans; all transitions fit the interval."""
    if start.utcoffset() is None or end.utcoffset() is None or end-start < timedelta(hours=2):
        raise ValueError('Historical period must be timezone-aware and at least two hours')
    if count < 1 or not (merchants and zones and drivers):
        raise ValueError('Positive order count and references required')
    rng = Random(seed)
    span = (end - start - timedelta(hours=1)).total_seconds()
    for i in range(count):
        created = start + timedelta(seconds=span * (i + rng.random()) / count)
        profile = rng.choices(('normal', 'slow_delivery', 'cancelled'), (70, 20, 10))[0]
        customer, merchant, zone, amount, minutes, *coords = generate_order_data(rng, merchants, zones, profile)
        promised = created + timedelta(minutes=minutes)
        # Normal: 18-29 min (< promised); late: 35-55 min (> 2 min promise).
        final = rng.randint(35, 55) if profile == 'slow_delivery' else rng.randint(18, 29)
        steps = [('ASSIGNED', 2), ('PICKED_UP', 6), ('IN_TRANSIT', 10), ('DELIVERED', final)]
        reason = None
        if profile == 'cancelled':
            stage = rng.randrange(4)
            steps = steps[:stage] + [('CANCELLED', (1, 4, 8, 12)[stage])]
            reason = rng.choice(('CUSTOMER_REQUEST', 'MERCHANT_UNAVAILABLE', 'DELIVERY_ISSUE'))
        yield OrderPlan(created, promised, customer, merchant, zone, amount, tuple(coords), rng.choice(drivers),
                        tuple((status, created + timedelta(minutes=minute)) for status, minute in steps), reason)


def write_order(cur, plan):
    """No commit here: caller commits the complete lifecycle or rolls it back."""
    cur.execute('''INSERT INTO orders(customer_id,merchant_id,zone_id,amount,currency,
        created_at,promised_at,pickup_lat,pickup_lon,delivery_lat,delivery_lon)
        VALUES (%s,%s,%s,%s,'MAD',%s,%s,%s,%s,%s,%s) RETURNING order_id''',
        (plan.customer,plan.merchant,plan.zone,plan.amount,plan.created,plan.promised,*plan.coordinates))
    oid = cur.fetchone()[0]
    for status, at in plan.transitions:
        if status == 'ASSIGNED':
            cur.execute('UPDATE orders SET status=%s,updated_at=%s,driver_id=%s WHERE order_id=%s',
                        (status,at,plan.driver,oid))
        elif status == 'CANCELLED':
            cur.execute('UPDATE orders SET status=%s,updated_at=%s,cancellation_reason=%s WHERE order_id=%s',
                        (status,at,plan.reason,oid))
        else:
            cur.execute('UPDATE orders SET status=%s,updated_at=%s WHERE order_id=%s',(status,at,oid))
    return oid


def create_references(cur, label, count, start):
    """Append fictional drivers; never overwrite historical unknown fields."""
    cur.execute('SELECT pg_advisory_xact_lock(240204)')
    cur.execute('SELECT count(*) FROM drivers WHERE name LIKE %s', (f'SIM-{label}-%',))
    if cur.fetchone()[0]:
        raise ValueError('Run label already exists; use a fresh disposable database or a new label')
    ids = []
    for i in range(count):
        cur.execute('''INSERT INTO drivers(name,status,vehicle_type,created_at)
            VALUES (%s,'AVAILABLE',%s,%s) RETURNING driver_id''',
            (f'SIM-{label}-{i+1}', ('SCOOTER','BIKE','CAR')[i%3], start))
        ids.append(cur.fetchone()[0])
    cur.execute('SELECT merchant_id FROM merchants ORDER BY merchant_id')
    merchants = [r[0] for r in cur.fetchall()]
    cur.execute('SELECT zone_id FROM zones ORDER BY zone_id')
    zones = [r[0] for r in cur.fetchall()]
    if not merchants or not zones:
        raise ValueError('Missing merchant/zone references')
    return merchants,zones,ids


def gps_batches(seed, start, end, interval, probability, drivers):
    generator = GPSGenerator(seed, start, interval, probability, driver_ids=drivers, inactive_after=None)
    while start + timedelta(seconds=generator.tick*interval) < end:
        yield generator.next_batch()


def pace(began, count, rate):
    time.sleep(max(0, began + count/rate - time.monotonic()))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--apply', action='store_true', help='Explicitly authorize synthetic writes')
    parser.add_argument('--label', required=True)
    parser.add_argument('--seed', default='42')
    parser.add_argument('--start', required=True, type=parse_utc)
    parser.add_argument('--end', required=True, type=parse_utc)
    parser.add_argument('--orders', type=int, default=1000)
    parser.add_argument('--drivers', type=int, default=4)
    parser.add_argument('--gps-interval', type=float, default=300)
    parser.add_argument('--gps-fault-probability', type=float, default=0)
    parser.add_argument('--orders-per-second', type=float, default=100)
    parser.add_argument('--gps-per-second', type=float, default=200)
    a = parser.parse_args(argv)
    if not a.apply:
        parser.error('--apply required; use a disposable simulation environment')
    if not re.fullmatch(r'[a-zA-Z0-9]{1,24}', a.label):
        parser.error('label must be 1-24 alphanumeric characters')
    if not (1 <= a.orders <= 1_000_000 and 1 <= a.drivers <= 1000 and
            a.end <= datetime.now(timezone.utc) and a.end-a.start >= timedelta(hours=2) and
            all(isfinite(x) and x > 0 for x in (a.gps_interval,a.orders_per_second,a.gps_per_second)) and
            0 <= a.gps_fault_probability <= 1):
        parser.error('Invalid volume, period, interval, probability or rate')
    import psycopg2
    from delivery_shared.config import get_postgres_dsn
    conn = psycopg2.connect(get_postgres_dsn())
    producer = None
    try:
        # Check Kafka availability before creating persistent synthetic rows.
        producer = build_kafka_producer()
        with conn:
            with conn.cursor() as cur:
                merchants,zones,drivers = create_references(cur,a.label,a.drivers,a.start)
        began = time.monotonic()
        for i,plan in enumerate(plan_orders(a.seed,a.start,a.end,a.orders,merchants,zones,drivers)):
            pace(began,i,a.orders_per_second)
            with conn:
                with conn.cursor() as cur:
                    write_order(cur,plan)
        print(f'orders_committed={a.orders} driver_ids={drivers}',flush=True)
        began = time.monotonic()
        count = 0
        for batch in gps_batches(f'{a.seed}:{a.label}',a.start,a.end,a.gps_interval,a.gps_fault_probability,drivers):
            published = {}
            for event in batch:
                pace(began,count,a.gps_per_second)
                eid = event['event_id']
                published[eid] = publish_event(producer,published.get(eid,event))
                count += 1
        print(f'gps_messages_acknowledged={count}',flush=True)
    finally:
        conn.close()
        if producer is not None:
            producer.close(timeout=10)


if __name__ == '__main__':
    main()
