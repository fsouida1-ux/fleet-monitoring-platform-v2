"""Transactional operational alerts. The caller owns commit and rollback."""
import json
from datetime import timedelta, timezone
from uuid import NAMESPACE_URL, uuid5

ACTIVE_ORDERS = ('ASSIGNED', 'PICKED_UP', 'IN_TRANSIT')
TERMINAL_ORDERS = ('DELIVERED', 'CANCELLED')


def episode_id(kind, entity, evidence=None):
    return str(uuid5(NAMESPACE_URL, json.dumps(
        ['fleet-alert-v2', kind, entity, evidence], separators=(',', ':'))))


def _state(cur, alert_id, status, at, reason):
    cur.execute("""INSERT INTO alert_state_changes(alert_id,status,changed_at,reason)
        VALUES (%s,%s,%s,%s)""", (alert_id, status, at, reason))


def _open(cur, kind, identity, driver, order, start, at, reason, details, event_id=None):
    cur.execute("""INSERT INTO alerts(alert_id,alert_type,driver_id,order_id,details,
        created_at,status,started_at,last_seen_at,reason,evidence_count,last_event_id,normal_streak)
        VALUES (%s,%s,%s,%s,%s,%s,'ACTIVE',%s,%s,%s,1,%s,0)
        ON CONFLICT (alert_id) DO NOTHING RETURNING alert_id""",
        (identity, kind, driver, order, json.dumps(details), at, start, at, reason, event_id))
    row = cur.fetchone()
    if row:
        _state(cur, row[0], 'ACTIVE', at, reason)
    return bool(row)


def _resolve(cur, identity, at, reason):
    cur.execute("""UPDATE alerts SET status='RESOLVED',
        resolved_at=GREATEST(%s,last_seen_at),reason=%s
        WHERE alert_id=%s AND status='ACTIVE' RETURNING resolved_at""",
        (at, reason, identity))
    row = cur.fetchone()
    if row:
        _state(cur, identity, 'RESOLVED', row[0], reason)
    return bool(row)


def _active_driver(cur, driver, kind):
    cur.execute("""SELECT alert_id,last_seen_at FROM alerts
        WHERE driver_id=%s AND alert_type=%s AND status='ACTIVE'""", (driver, kind))
    return cur.fetchone()


def apply_gps_alerts(cur, driver, event_id, speed, at, threshold=130.0):
    """Call only for a newly accepted current position, holding driver lock 203."""
    inactive = _active_driver(cur, driver, 'DRIVER_INACTIVE')
    if inactive:
        _resolve(cur, inactive[0], at, 'GPS_RESUMED')
    active = _active_driver(cur, driver, 'ANOMALOUS_SPEED')
    if speed > threshold:
        details = {'speed': speed, 'threshold': threshold, 'event_id': event_id}
        if active:
            cur.execute("""UPDATE alerts SET last_seen_at=GREATEST(last_seen_at,%s),
                evidence_count=evidence_count+1,last_event_id=%s,normal_streak=0,details=%s
                WHERE alert_id=%s""", (at, event_id, json.dumps(details), active[0]))
        else:
            _open(cur, 'ANOMALOUS_SPEED', episode_id('ANOMALOUS_SPEED', driver, event_id),
                  driver, None, at, at, 'SPEED_ABOVE_THRESHOLD', details, event_id)
    elif active:
        cur.execute("""UPDATE alerts SET normal_streak=normal_streak+1
            WHERE alert_id=%s RETURNING normal_streak""", (active[0],))
        if cur.fetchone()[0] >= 2:
            _resolve(cur, active[0], at, 'TWO_NORMAL_POSITIONS')


def inactivity_reference(assigned_at, latest_position):
    if assigned_at is None:
        return None
    return max(assigned_at, latest_position) if latest_position else assigned_at


def scan_driver_alerts(cur, at, inactive_minutes=5, expiry_minutes=10):
    """Recheck each driver under the same transaction lock as GPS processing."""
    cur.execute("""SELECT driver_id FROM orders WHERE status IN %s AND driver_id IS NOT NULL
        UNION SELECT driver_id FROM alerts WHERE status='ACTIVE'
            AND alert_type IN ('DRIVER_INACTIVE','ANOMALOUS_SPEED')
        ORDER BY driver_id""", (ACTIVE_ORDERS,))
    drivers = [row[0] for row in cur.fetchall()]
    for driver in drivers:
        cur.execute("SELECT pg_advisory_xact_lock(203,%s)", (driver,))
        cur.execute("""SELECT min(assigned_at) FROM orders
            WHERE driver_id=%s AND status IN %s""", (driver, ACTIVE_ORDERS))
        assigned = cur.fetchone()[0]
        cur.execute("SELECT event_time FROM driver_positions_current WHERE driver_id=%s", (driver,))
        position = cur.fetchone()
        reference = inactivity_reference(assigned, position[0] if position else None)
        inactive = _active_driver(cur, driver, 'DRIVER_INACTIVE')
        if inactive and reference is None:
            _resolve(cur, inactive[0], at, 'ASSIGNMENT_ENDED')
        elif not inactive and reference is not None and at-reference > timedelta(minutes=inactive_minutes):
            _open(cur, 'DRIVER_INACTIVE',
                  episode_id('DRIVER_INACTIVE', driver, reference.astimezone(timezone.utc).isoformat()),
                  driver, None, reference, at, 'GPS_INACTIVE',
                  {'reference_at': reference.isoformat(), 'threshold_minutes': inactive_minutes})
        speed = _active_driver(cur, driver, 'ANOMALOUS_SPEED')
        if speed and at-speed[1] >= timedelta(minutes=expiry_minutes):
            _resolve(cur, speed[0], at, 'SPEED_EPISODE_EXPIRED')


def scan_delivery_alerts(cur, at):
    """Lock candidate orders, recheck the authoritative status and promised time."""
    cur.execute("""SELECT order_id FROM orders WHERE
        (status NOT IN %s AND promised_at < %s)
        OR EXISTS (SELECT 1 FROM alerts a WHERE a.order_id=orders.order_id
                   AND a.alert_type='DELIVERY_DELAY' AND a.status='ACTIVE')
        ORDER BY order_id FOR UPDATE""", (TERMINAL_ORDERS, at))
    orders = [row[0] for row in cur.fetchall()]
    for order in orders:
        cur.execute("SELECT status,driver_id,promised_at FROM orders WHERE order_id=%s", (order,))
        status, driver, promised = cur.fetchone()
        identity = episode_id('DELIVERY_DELAY', order)
        if status in TERMINAL_ORDERS:
            _resolve(cur, identity, at, 'ORDER_TERMINAL')
        elif promised is not None and at > promised:
            details = {'promised_at': promised.isoformat(),
                       'delay_minutes': (at-promised).total_seconds()/60}
            cur.execute("""UPDATE alerts SET last_seen_at=GREATEST(last_seen_at,%s),details=%s,
                driver_id=%s WHERE alert_id=%s AND status='ACTIVE' RETURNING alert_id""",
                (at, json.dumps(details), driver, identity))
            if not cur.fetchone():
                _open(cur, 'DELIVERY_DELAY', identity, driver, order, promised, at,
                      'PROMISE_EXCEEDED', details)
