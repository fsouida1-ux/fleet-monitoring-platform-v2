"""Real transactional history: reorder, replay, and failure before durable write."""
import logging
import psycopg2
import pytest
from delivery_shared.config import get_postgres_dsn
from consumer import process_order_event


def test_order_history_gap_replay_and_atomicity(caplog):
    conn = psycopg2.connect(get_postgres_dsn())
    oid = None
    events = []
    try:
        with conn.cursor() as cur:
            cur.execute("""INSERT INTO orders(customer_id,merchant_id,zone_id,amount,currency,promised_at)
                VALUES (99120,1,1,25,'MAD',now()+interval '30 minutes') RETURNING order_id""")
            oid = cur.fetchone()[0]
            cur.execute("UPDATE orders SET status='ASSIGNED',driver_id=1 WHERE order_id=%s",(oid,))
            cur.execute("UPDATE orders SET status='PICKED_UP' WHERE order_id=%s",(oid,))
            cur.execute("SELECT payload FROM outbox_events WHERE aggregateid=%s ORDER BY event_seq",(str(oid),))
            events = [r[0] for r in cur.fetchall()]
        conn.commit()
        with caplog.at_level(logging.WARNING):
            assert process_order_event(conn,events[2])
        assert 'seq_gap' in caplog.text
        with conn.cursor() as cur:
            cur.execute("""SELECT value,tags->>'event_id' FROM technical.pipeline_metrics
                WHERE metric_name='seq_gap' AND tags->>'order_id'=%s""", (str(oid),))
            assert cur.fetchall() == [(2.0, events[2]['event_id'])]
        assert process_order_event(conn,events[0])
        assert process_order_event(conn,events[0])
        with conn.cursor() as cur:
            cur.execute("ALTER TABLE order_status_history ADD CONSTRAINT test_s202_failure CHECK (order_id <> %s OR event_seq <> 2) NOT VALID",(oid,))
        conn.commit()
        with pytest.raises(psycopg2.errors.CheckViolation):
            process_order_event(conn,events[1])
        conn.rollback()
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM processed_events WHERE event_id=%s",(events[1]['event_id'],))
            assert cur.fetchone()[0] == 0
            cur.execute("SELECT count(*) FROM order_status_history WHERE order_id=%s AND event_seq=2",(oid,))
            assert cur.fetchone()[0] == 0
            cur.execute("ALTER TABLE order_status_history DROP CONSTRAINT test_s202_failure")
        conn.commit()
        assert process_order_event(conn,events[1])
        assert process_order_event(conn,events[2])
        with conn.cursor() as cur:
            cur.execute("SELECT event_seq,event_id FROM order_status_history WHERE order_id=%s ORDER BY event_seq",(oid,))
            assert cur.fetchall() == [(i+1,e['event_id']) for i,e in enumerate(events)]
            cur.execute("SELECT status,event_seq FROM orders WHERE order_id=%s",(oid,))
            assert cur.fetchone() == ('PICKED_UP',3)
            cur.execute("SELECT count(*) FROM processed_events WHERE event_id=ANY(%s)",([e['event_id'] for e in events],))
            assert cur.fetchone()[0] == 3
    finally:
        conn.rollback()
        if oid is not None:
            with conn.cursor() as cur:
                cur.execute("ALTER TABLE order_status_history DROP CONSTRAINT IF EXISTS test_s202_failure")
                cur.execute("DELETE FROM technical.pipeline_metrics WHERE metric_name='seq_gap' AND tags->>'order_id'=%s", (str(oid),))
                cur.execute("DELETE FROM order_status_history WHERE order_id=%s",(oid,))
                cur.execute("DELETE FROM processed_events WHERE event_id=ANY(%s)",([e['event_id'] for e in events],))
                cur.execute("DELETE FROM outbox_events WHERE aggregateid=%s",(str(oid),))
                cur.execute("DELETE FROM orders WHERE order_id=%s",(oid,))
            conn.commit()
        conn.close()
