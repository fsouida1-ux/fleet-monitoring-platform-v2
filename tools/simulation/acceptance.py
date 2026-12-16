"""Isolated S2.04 acceptance assertions; run via test-s204-smoke.ps1."""
import argparse
import base64
import hashlib
import json
import time

from fault_injector import read_snapshot, replay_plan

GROUP = 'delivery-processing-group'


def digest(record):
    return hashlib.sha256(record.key+b'\x00'+record.value).hexdigest()


def database_state(conn):
    with conn.cursor() as cur:
        cur.execute('''SELECT json_build_object(
            'historical_orders',(SELECT count(*) FROM orders WHERE NOT legacy_order),
            'on_time',(SELECT count(*) FROM orders WHERE NOT legacy_order AND status='DELIVERED' AND delivered_at<=promised_at),
            'late',(SELECT count(*) FROM orders WHERE NOT legacy_order AND status='DELIVERED' AND delivered_at>promised_at),
            'cancelled',(SELECT count(*) FROM orders WHERE NOT legacy_order AND status='CANCELLED'),
            'drivers',(SELECT count(*) FROM drivers WHERE name LIKE 'SIM-S204-%%' AND vehicle_type IS NOT NULL),
            'outbox',(SELECT count(*) FROM outbox_events),
            'pending',(SELECT count(*) FROM outbox_events WHERE NOT published),
            'missing_processed',(SELECT count(*) FROM outbox_events e WHERE NOT EXISTS
                (SELECT 1 FROM processed_events p WHERE p.consumer_group=%(group)s AND p.event_id=e.payload->>'event_id')),
            'history',(SELECT count(*) FROM order_status_history),
            'history_mismatches',(SELECT count(*) FROM outbox_events e WHERE NOT EXISTS
                (SELECT 1 FROM order_status_history h WHERE h.order_id=e.aggregateid::integer AND h.event_seq=e.event_seq
                AND h.event_id=e.payload->>'event_id'
                AND h.status=CASE e.payload->>'status' WHEN 'ACCEPTED' THEN 'ASSIGNED' WHEN 'DELIVERING' THEN 'IN_TRANSIT' ELSE e.payload->>'status' END
                AND (NOT (e.payload ? 'schema_version') OR (h.event_time=(e.payload->>'event_time')::timestamptz
                    AND h.produced_at=e.created_at AND h.received_at IS NOT NULL)))),
            'gaps',(SELECT count(*) FROM (SELECT order_id FROM order_status_history GROUP BY order_id HAVING min(event_seq)<>1 OR max(event_seq)<>count(*)) x),
            'state_mismatches',(SELECT count(*) FROM orders o WHERE NOT EXISTS
                (SELECT 1 FROM order_status_history h WHERE h.order_id=o.order_id AND h.event_seq=o.event_seq AND h.status=o.status)),
            'gps',(SELECT count(*) FROM driver_positions),
            'gps_current',(SELECT count(*) FROM driver_positions_current),
            'gps_missing_processed',(SELECT count(*) FROM driver_positions g WHERE NOT EXISTS
                (SELECT 1 FROM processed_events p WHERE p.consumer_group=%(group)s AND p.event_id=g.event_id)),
            'gps_bad_metadata',(SELECT count(*) FROM driver_positions WHERE schema_version<>2 OR event_id IS NULL
                OR gps_accuracy_m IS NULL OR produced_at IS NULL OR received_at IS NULL OR unknown_driver IS DISTINCT FROM false
                OR recorded_at>produced_at OR produced_at>received_at),
            'gps_current_mismatches',(SELECT count(*) FROM (SELECT driver_id,max(recorded_at) at FROM driver_positions GROUP BY driver_id) p
                FULL JOIN driver_positions_current c USING(driver_id) WHERE p.at IS DISTINCT FROM c.event_time OR NOT EXISTS
                (SELECT 1 FROM driver_positions h WHERE h.driver_id=c.driver_id AND h.event_id=c.event_id AND h.recorded_at=c.event_time)),
            'invalid',(SELECT count(*) FROM invalid_events),
            'processed',(SELECT count(*) FROM processed_events WHERE consumer_group=%(group)s),
            'replay_order',(SELECT min(order_id) FROM orders WHERE NOT legacy_order AND status='DELIVERED'))''', {'group': GROUP})
        return cur.fetchone()[0]


def order_fingerprint(conn):
    """Compare exact logical rows, not just row counts (no active writer during replay)."""
    result = {}
    with conn.cursor() as cur:
        for table,key in [('orders','order_id'),('outbox_events','id'),('order_status_history','order_id,event_seq'),('processed_events','consumer_group,event_id'),('driver_positions','id'),('driver_positions_current','driver_id'),('invalid_events','id')]:
            cur.execute(f"SELECT md5(coalesce(string_agg(to_jsonb(t)::text, E'\\n' ORDER BY {key}),'')) FROM {table} t")
            result[table]=cur.fetchone()[0]
    return result


def end_positions(consumer,partitions):
    ends=consumer.end_offsets(partitions)
    committed={p:consumer.committed(p) for p in partitions}
    return {f'{p.topic}:{p.partition}':ends[p] for p in partitions}, all((committed[p] or 0)==ends[p] for p in partitions)


def assert_state(s,expected_orders,expected_gps):
    zeros=('pending','missing_processed','history_mismatches','gaps','state_mismatches','gps_missing_processed','gps_bad_metadata','gps_current_mismatches','invalid')
    if any(s[k]!=0 for k in zeros) or s['historical_orders']!=expected_orders or s['gps']!=expected_gps:
        raise AssertionError(f'Unexpected state: {s}')
    assert s['history']==s['outbox'] and s['processed']==s['outbox']+s['gps']
    assert s['drivers']==s['gps_current']==3
    assert s['on_time']>0 and s['late']>0 and s['cancelled']>0
    assert s['on_time']+s['late']+s['cancelled']==expected_orders


def check_replay_bytes(consumer,partition,start,end,expected):
    consumer.assign([partition])
    consumer.seek(partition,start)
    actual=[]
    deadline=time.monotonic()+30
    while consumer.position(partition)<end:
        if time.monotonic()>deadline:
            raise TimeoutError('Replay verification timed out')
        for records in consumer.poll(timeout_ms=500,max_records=100).values():
            for r in records:
                if start<=r.offset<end:
                    actual.append(hashlib.sha256(r.key+b'\x00'+r.value).hexdigest())
    assert actual==expected, f'Replay bytes/order mismatch: {actual}'


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--live',action='store_true',help='Check extra real-time activity after replay')
    p.add_argument('--baseline',help='Base64 snapshot from baseline phase')
    p.add_argument('--orders',type=int,default=60)
    p.add_argument('--gps',type=int,default=72)
    a=p.parse_args()
    import psycopg2
    from kafka import KafkaConsumer,TopicPartition
    from delivery_shared.config import get_postgres_dsn,get_kafka_bootstrap_servers
    conn=psycopg2.connect(get_postgres_dsn())
    conn.autocommit=True
    consumer=KafkaConsumer(bootstrap_servers=get_kafka_bootstrap_servers(),group_id=GROUP,enable_auto_commit=False)
    scanner=KafkaConsumer(bootstrap_servers=get_kafka_bootstrap_servers(),group_id=None,enable_auto_commit=False)
    try:
        partitions=[TopicPartition(topic,i) for topic in ('orders-events','gps-events') for i in range(3)]
        deadline=time.monotonic()+120
        while True:
            state=database_state(conn)
            ends,drained=end_positions(consumer,partitions)
            if drained and state['pending']==state['missing_processed']==0 and (state['gps']>a.gps if a.live else state['gps']==a.gps) and state['history']==state['outbox']:
                break
            if time.monotonic()>deadline:
                raise TimeoutError(f'Drain failed: {state}; offsets={ends}, drained={drained}')
            time.sleep(1)
        print(json.dumps(state),flush=True)
        if a.live:
            assert state['historical_orders']>a.orders and state['gps']>a.gps
            for key in ('pending','missing_processed','history_mismatches','gaps','state_mismatches','gps_missing_processed','gps_bad_metadata','gps_current_mismatches','invalid'):
                assert state[key]==0, f'{key}: {state[key]}'
            assert state['history']==state['outbox'] and state['processed']==state['outbox']+state['gps']
            assert state['gps_current']>=6
            print('PASS: live sources and historical data coexist; no unexpected rejects; lag=0',flush=True)
            return
        assert_state(state,a.orders,a.gps)
        fingerprint=order_fingerprint(conn)
        if a.baseline:
            before=json.loads(base64.b64decode(a.baseline))
            assert fingerprint==before['fingerprint'], 'Logical rows changed after replay'
            target=before['partition']
            expected=before['expected']
            for key,value in ends.items():
                assert value==before['ends'][key]+(len(expected) if key==target else 0), f'Unexpected offset increment: {key}'
            check_replay_bytes(scanner,TopicPartition('orders-events',int(target.split(':')[1])),before['ends'][target],ends[target],expected)
            print(f'PASS: {len(expected)} replay records verified byte-for-byte; logical rows unchanged; lag=0',flush=True)
        else:
            assert sum(v for k,v in ends.items() if k.startswith('gps-events:'))==a.gps
            assert sum(v for k,v in ends.items() if k.startswith('orders-events:'))==state['outbox']
            records=read_snapshot(scanner,[p for p in partitions if p.topic=='orders-events'],state['replay_order'],5)
            assert len(records)==5
            expected=[digest(r) for mode in ('duplicate','delay','reorder') for r in replay_plan(records,mode)]
            snapshot=dict(fingerprint=fingerprint,ends=ends,partition=f'orders-events:{records[0].partition}',expected=expected,order_id=state['replay_order'])
            print('BASELINE='+base64.b64encode(json.dumps(snapshot).encode()).decode(),flush=True)
            print('REPLAY_ORDER='+str(state['replay_order']),flush=True)
    finally:
        scanner.close()
        consumer.close()
        conn.close()


if __name__=='__main__':
    main()
