"""Real PostgreSQL: current position, late data, unknown driver, rollback."""
from datetime import datetime, timedelta, timezone
from uuid import uuid4
import psycopg2
import pytest
from consumer import process_gps_event
from delivery_shared.retry_policy import PermanentEventError
from delivery_shared.config import get_postgres_dsn


def test_gps_current_history_and_atomicity():
    conn = psycopg2.connect(get_postgres_dsn())
    driver = 2100302  # reserved for this isolated test; absent from drivers
    at = datetime.now(timezone.utc) - timedelta(seconds=30)
    ids = []

    def make(delta=0, **overrides):
        data = dict(event_id=str(uuid4()), event_type='GPS_UPDATE', schema_version=2,
                    driver_id=driver, latitude=33.5, longitude=-7.5, speed_kmh=130,
                    gps_accuracy_m=8, event_time=(at+timedelta(seconds=delta)).isoformat(),
                    produced_at=datetime.now(timezone.utc).isoformat())
        data.update(overrides)
        ids.append(data['event_id'])
        return data

    try:
        first, latest, late = make(), make(5, speed_kmh=160), make(2)
        jump, invalid, failing = make(6, latitude=34), make(7, speed_kmh=251), make(8)
        for data in (first, latest, late, latest, jump, jump):
            assert process_gps_event(conn, data)
        with pytest.raises(PermanentEventError, match="speed_kmh"):
            process_gps_event(conn, invalid)
        with conn.cursor() as cur:
            cur.execute('SELECT event_id,unknown_driver FROM driver_positions_current WHERE driver_id=%s',(driver,))
            assert cur.fetchone() == (latest['event_id'], True)
            cur.execute('SELECT count(*) FROM driver_positions WHERE driver_id=%s AND unknown_driver',(driver,))
            assert cur.fetchone()[0] == 3
            cur.execute('SELECT count(*) FROM alerts WHERE driver_id=%s AND alert_type=%s',(driver,'ANOMALOUS_SPEED'))
            assert cur.fetchone()[0] == 1
            cur.execute('SELECT reason,count(*) FROM invalid_events WHERE event_id=%s GROUP BY reason',(jump['event_id'],))
            assert cur.fetchone() == ('GPS_JUMP', 1)
            cur.execute('SELECT count(*) FROM invalid_events WHERE event_id=%s',(invalid['event_id'],))
            assert cur.fetchone()[0] == 0
            # Unknown IDs must also be usable by the existing metrics aggregation.
            cur.execute('''INSERT INTO driver_metrics(driver_id,window_start,window_end,gps_events_count)
                VALUES (%s,now(),now(),3)''',(driver,))
            cur.execute('''ALTER TABLE driver_positions_current ADD CONSTRAINT test_s203_failure
                CHECK (event_id <> %s) NOT VALID''',(failing['event_id'],))
        conn.commit()
        with pytest.raises(psycopg2.errors.CheckViolation):
            process_gps_event(conn, failing)
        with conn.cursor() as cur:
            cur.execute('SELECT count(*) FROM processed_events WHERE event_id=%s',(failing['event_id'],))
            assert cur.fetchone()[0] == 0
            cur.execute('SELECT count(*) FROM driver_positions WHERE event_id=%s',(failing['event_id'],))
            assert cur.fetchone()[0] == 0
            cur.execute('SELECT event_id FROM driver_positions_current WHERE driver_id=%s',(driver,))
            assert cur.fetchone()[0] == latest['event_id']
            cur.execute('ALTER TABLE driver_positions_current DROP CONSTRAINT test_s203_failure')
        conn.commit()
        assert process_gps_event(conn, failing)
    finally:
        conn.rollback()
        with conn.cursor() as cur:
            cur.execute('ALTER TABLE driver_positions_current DROP CONSTRAINT IF EXISTS test_s203_failure')
            cur.execute('DELETE FROM alert_state_changes WHERE alert_id IN (SELECT alert_id FROM alerts WHERE driver_id=%s)', (driver,))
            for table in ('driver_positions_current','driver_positions','driver_metrics','alerts'):
                cur.execute(f'DELETE FROM {table} WHERE driver_id=%s',(driver,))
            for table in ('processed_events','invalid_events'):
                cur.execute(f'DELETE FROM {table} WHERE event_id=ANY(%s)',(ids,))
        conn.commit()
        conn.close()
