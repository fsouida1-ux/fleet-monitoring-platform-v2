"""Historical orders use the real trigger, then roll back the complete fixture."""
from datetime import datetime,timedelta,timezone
from pathlib import Path
import sys
import psycopg2
from delivery_shared.config import get_postgres_dsn
from validation import validate_order_event

ROOT = Path(__file__).resolve().parents[2]
for folder in ('tools/simulation','services/gps-simulator/src','services/order-simulator/src'):
    sys.path.insert(0,str(ROOT/folder))
from historical import plan_orders,write_order,create_references


def test_historical_trigger_and_reference_data():
    conn = psycopg2.connect(get_postgres_dsn())
    end = datetime.now(timezone.utc)-timedelta(days=1)
    start = end-timedelta(days=2)
    try:
        with conn.cursor() as cur:
            merchants,zones,drivers = create_references(cur,'CI204',3,start)
            plans = list(plan_orders('42',start,end,30,merchants,zones,drivers))
            for plan in plans:
                oid = write_order(cur,plan)
                cur.execute('SELECT payload,created_at,event_seq FROM outbox_events WHERE aggregateid=%s ORDER BY event_seq',(str(oid),))
                rows = cur.fetchall()
                assert len(rows) == len(plan.transitions)+1
                assert [r[2] for r in rows] == list(range(1,len(rows)+1))
                assert len({r[0]['event_id'] for r in rows}) == len(rows)
                for (payload,produced,_),(status,at) in zip(rows,(('CREATED',plan.created),)+plan.transitions):
                    assert validate_order_event(payload) == (True,None)
                    assert payload['status'] == status
                    assert datetime.fromisoformat(payload['event_time']) == at
                    assert datetime.fromisoformat(payload['produced_at']) == produced > end
                cur.execute('SELECT status,updated_at,legacy_order FROM orders WHERE order_id=%s',(oid,))
                assert cur.fetchone() == (*plan.transitions[-1],False)
            cur.execute('SELECT count(*) FROM drivers WHERE driver_id=ANY(%s) AND vehicle_type IS NOT NULL',(drivers,))
            assert cur.fetchone()[0] == 3
    finally:
        conn.rollback()
        conn.close()
