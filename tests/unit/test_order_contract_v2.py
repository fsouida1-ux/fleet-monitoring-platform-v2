from pathlib import Path
import random
from uuid import uuid4

import pytest
from validation import validate_order_event


def order_event(**changes):
    t = '2026-01-01T10:00:00Z'
    event = dict(event_id=str(uuid4()), schema_version=2, legacy_order=False,
                 event_type='ORDER_CREATED', order_id=100, event_seq=1, customer_id=2,
                 merchant_id=1, zone_id=2, amount=150.25, currency='MAD', status='CREATED',
                 created_at=t, promised_at='2026-01-01T11:00:00Z', driver_id=None,
                 assigned_at=None, delivered_at=None, cancellation_reason=None,
                 event_time=t, produced_at='2026-01-01T10:00:01Z')
    event.update(changes)
    return event


def test_v2_creation():
    assert validate_order_event(order_event()) == (True, None)


@pytest.mark.parametrize('field,value', [
    ('schema_version', True), ('schema_version', 3), ('schema_version', None),
    ('schema_version', 1), ('legacy_order', True), ('event_id', 'old-id'),
    ('merchant_id', None), ('zone_id', True), ('customer_id', 0),
    ('amount', None), ('amount', -1), ('amount', True), ('amount', 0.001),
    ('amount', float('nan')), ('amount', float('inf')), ('amount', 10000000000),
    ('currency', 'EUR'), ('promised_at', None), ('promised_at', '2025-01-01T10:00:00Z'),
    ('status', 'ACCEPTED'), ('event_type', 'ORDER_ACCEPTED'), ('event_seq', 2),
    ('driver_id', 2), ('assigned_at', '2026-01-01T10:00:00Z'),
    ('received_at', None), ('event_time', '2026-01-01T10:00:00'),
    ('produced_at', '2025-01-01T10:00:00Z'), ('delivered_at', '2026-01-01T10:00:00Z'),
    ('cancellation_reason', 'test'),
])
def test_invalid_v2(field, value):
    assert not validate_order_event(order_event(**{field: value}))[0]


@pytest.mark.parametrize('field', ['merchant_id','amount','event_type','driver_id','assigned_at','delivered_at','cancellation_reason'])
def test_absent_fields_rejected(field):
    event = order_event()
    del event[field]
    assert not validate_order_event(event)[0]


def test_legacy_continuation():
    event = order_event(schema_version=1, legacy_order=True, event_seq=2,
                        event_type='ORDER_STATUS_CHANGED', status='ASSIGNED',
                        merchant_id=None, zone_id=None, amount=None, currency=None,
                        promised_at=None, driver_id=1, assigned_at='2026-01-01T10:00:01Z',
                        event_time='2026-01-01T10:00:01Z')
    assert validate_order_event(event) == (True, None)
    assert not validate_order_event(dict(event, schema_version=2, legacy_order=False))[0]
    assert not validate_order_event(dict(event, driver_id=None))[0]


def test_cancel_before_assignment():
    event = order_event(event_seq=2,event_type='ORDER_STATUS_CHANGED',status='CANCELLED',
                        cancellation_reason='CUSTOMER_REQUEST')
    assert validate_order_event(event) == (True,None)
    assert not validate_order_event(dict(event,cancellation_reason=None))[0]


def test_delivered():
    event = order_event(event_seq=5,event_type='ORDER_STATUS_CHANGED',status='DELIVERED',
                        driver_id=1, assigned_at='2026-01-01T10:00:00Z',
                        delivered_at='2026-01-01T10:00:01Z',event_time='2026-01-01T10:00:01Z')
    assert validate_order_event(event) == (True,None)
    assert not validate_order_event(dict(event,delivered_at=None))[0]


def test_same_seed_same_business_data(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2]/'services/order-simulator/src'))
    from order_data import generate_order_data
    a, b = random.Random(42), random.Random(42)
    x = [generate_order_data(a,[1,2],[3,4],'normal') for _ in range(30)]
    assert x == [generate_order_data(b,[1,2],[3,4],'normal') for _ in range(30)]
    assert all(row[1] in [1,2] and row[2] in [3,4] and row[3]>0 for row in x)


def test_canonical_message_without_version_rejected():
    event = order_event()
    del event["schema_version"]
    assert not validate_order_event(event)[0]
