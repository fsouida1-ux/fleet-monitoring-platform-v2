"""PostgreSQL integration: episodes, replay, rollback, assignment and deadlines."""
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import psycopg2
import pytest

from consumer import process_gps_event
from delivery_shared.alerts import scan_driver_alerts, scan_delivery_alerts, apply_gps_alerts
from delivery_shared.config import get_postgres_dsn


def test_speed_lifecycle_and_atomicity():
    conn = psycopg2.connect(get_postgres_dsn())
    driver = 2100401
    base = datetime.now(timezone.utc)-timedelta(minutes=1)
    ids = []

    def gps(seconds, speed):
        eid = str(uuid4())
        ids.append(eid)
        return dict(event_id=eid, event_type='GPS_UPDATE', schema_version=2,
                    driver_id=driver, latitude=33.5, longitude=-7.5,
                    speed_kmh=speed, gps_accuracy_m=8,
                    event_time=(base+timedelta(seconds=seconds)).isoformat(),
                    produced_at=datetime.now(timezone.utc).isoformat())

    def state():
        with conn.cursor() as cur:
            cur.execute("""SELECT status,evidence_count,normal_streak,last_event_id,reason
                FROM alerts WHERE driver_id=%s ORDER BY id""", (driver,))
            return cur.fetchall()

    try:
        first, second, late, normal, normal2 = [gps(t,s) for t,s in
                                                [(1,160),(3,170),(2,40),(4,130),(5,40)]]
        for event in (first, second, second, late, normal):
            assert process_gps_event(conn, event)
        assert state() == [('ACTIVE',2,1,second['event_id'],'SPEED_ABOVE_THRESHOLD')]
        # A failure while writing state history must undo all GPS effects.
        with conn.cursor() as cur:
            cur.execute("""ALTER TABLE alert_state_changes ADD CONSTRAINT test_s304_failure
                CHECK (status <> 'RESOLVED') NOT VALID""")
        conn.commit()
        with pytest.raises(psycopg2.errors.CheckViolation):
            process_gps_event(conn, normal2)
        assert state()[0][:3] == ('ACTIVE',2,1)
        with conn.cursor() as cur:
            cur.execute('SELECT count(*) FROM processed_events WHERE event_id=%s',(normal2['event_id'],))
            assert cur.fetchone()[0] == 0
            cur.execute('SELECT event_id FROM driver_positions_current WHERE driver_id=%s',(driver,))
            assert cur.fetchone()[0] == normal['event_id']
            cur.execute('ALTER TABLE alert_state_changes DROP CONSTRAINT test_s304_failure')
        conn.commit()
        assert process_gps_event(conn, normal2)
        assert process_gps_event(conn, normal2)
        assert state()[0] == ('RESOLVED',2,2,second['event_id'],'TWO_NORMAL_POSITIONS')
        assert process_gps_event(conn, gps(6,160))
        assert len(state()) == 2
        with conn.cursor() as cur:
            cur.execute("""SELECT last_seen_at FROM alerts WHERE driver_id=%s AND status='ACTIVE'""",(driver,))
            seen = cur.fetchone()[0]
            scan_driver_alerts(cur, seen+timedelta(minutes=10))
            cur.execute("""SELECT c.status,count(*) FROM alert_state_changes c JOIN alerts a
                USING(alert_id) WHERE a.driver_id=%s GROUP BY c.status ORDER BY c.status""",(driver,))
            assert cur.fetchall() == [('ACTIVE',2),('RESOLVED',2)]
            assert state()[1][-1] == 'SPEED_EPISODE_EXPIRED'
        conn.rollback()
    finally:
        conn.rollback()
        with conn.cursor() as cur:
            cur.execute('ALTER TABLE alert_state_changes DROP CONSTRAINT IF EXISTS test_s304_failure')
            cur.execute('DELETE FROM alert_state_changes WHERE alert_id IN (SELECT alert_id FROM alerts WHERE driver_id=%s)',(driver,))
            for table in ('alerts','driver_positions_current','driver_positions'):
                cur.execute(f'DELETE FROM {table} WHERE driver_id=%s',(driver,))
            cur.execute('DELETE FROM processed_events WHERE event_id=ANY(%s)',(ids,))
        conn.commit()
        conn.close()


def test_scans_assignment_and_deadline():
    # All changes, including incidental scans of seed orders, are rolled back.
    conn = psycopg2.connect(get_postgres_dsn())
    try:
        with conn.cursor() as cur:
            cur.execute("INSERT INTO drivers(name) VALUES ('S304-test') RETURNING driver_id")
            driver = cur.fetchone()[0]
            cur.execute("SELECT clock_timestamp()")
            now = cur.fetchone()[0]
            promised = now + timedelta(minutes=5)
            orders = []
            for customer in (93401,93402):
                cur.execute("""INSERT INTO orders(customer_id,merchant_id,zone_id,amount,currency,promised_at)
                    VALUES (%s,1,1,25,'MAD',%s) RETURNING order_id""", (customer,promised))
                oid = cur.fetchone()[0]
                orders.append(oid)
                cur.execute("UPDATE orders SET status='ASSIGNED',driver_id=%s WHERE order_id=%s",(driver,oid))
            cur.execute("SELECT min(assigned_at) FROM orders WHERE order_id=ANY(%s)",(orders,))
            assignment = cur.fetchone()[0]

            scan_driver_alerts(cur, assignment+timedelta(minutes=5))
            scan_delivery_alerts(cur, promised)
            cur.execute("SELECT count(*) FROM alerts WHERE driver_id=%s",(driver,))
            assert cur.fetchone()[0] == 0
            at = max(assignment+timedelta(minutes=6),promised+timedelta(minutes=1))
            for _ in range(2):
                scan_driver_alerts(cur, at)
                scan_delivery_alerts(cur, at)
            cur.execute("SELECT alert_type,count(*) FROM alerts WHERE driver_id=%s AND status='ACTIVE' GROUP BY alert_type ORDER BY alert_type",(driver,))
            assert cur.fetchall() == [('DELIVERY_DELAY',2),('DRIVER_INACTIVE',1)]
            apply_gps_alerts(cur, driver, str(uuid4()), 40, at)
            cur.execute("SELECT status,reason FROM alerts WHERE driver_id=%s AND alert_type='DRIVER_INACTIVE'",(driver,))
            assert cur.fetchone() == ('RESOLVED','GPS_RESUMED')
            for oid in orders:
                cur.execute("UPDATE orders SET status='CANCELLED',cancellation_reason='TEST' WHERE order_id=%s",(oid,))
            scan_delivery_alerts(cur, at+timedelta(minutes=1))
            scan_driver_alerts(cur, at+timedelta(minutes=1))
            cur.execute("SELECT count(*) FROM alerts WHERE driver_id=%s AND status='ACTIVE'",(driver,))
            assert cur.fetchone()[0] == 0
            cur.execute("SELECT count(*) FROM alert_state_changes c JOIN alerts a USING(alert_id) WHERE a.driver_id=%s",(driver,))
            assert cur.fetchone()[0] == 6

            # A fresh assignment can open a new episode; ending it resolves
            # inactivity without requiring a GPS position.
            cur.execute("""INSERT INTO orders(customer_id,merchant_id,zone_id,amount,currency,promised_at)
                VALUES (93403,1,1,25,'MAD',now()+interval '30 minutes') RETURNING order_id""")
            fresh = cur.fetchone()[0]
            cur.execute("""UPDATE orders SET status='ASSIGNED',driver_id=%s WHERE order_id=%s
                RETURNING assigned_at""", (driver,fresh))
            fresh_at = cur.fetchone()[0]+timedelta(minutes=6)
            scan_driver_alerts(cur, fresh_at)
            cur.execute("SELECT count(*) FROM alerts WHERE driver_id=%s AND alert_type='DRIVER_INACTIVE' AND status='ACTIVE'",(driver,))
            assert cur.fetchone()[0] == 1
            cur.execute("UPDATE orders SET status='CANCELLED',cancellation_reason='TEST' WHERE order_id=%s",(fresh,))
            scan_driver_alerts(cur, fresh_at+timedelta(seconds=1))
            cur.execute("SELECT reason FROM alerts WHERE driver_id=%s AND alert_type='DRIVER_INACTIVE' ORDER BY id DESC LIMIT 1",(driver,))
            assert cur.fetchone()[0] == 'ASSIGNMENT_ENDED'
    finally:
        conn.rollback()
        conn.close()
