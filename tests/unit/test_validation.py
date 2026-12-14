"""Tests unitaires des règles de validation V1 (sans Kafka ni PostgreSQL)."""

from datetime import datetime, timedelta, timezone

import pytest

from validation import validate_gps_event, validate_order_event


def _valid_event(**overrides) -> dict:
    event = {
        "event_id": "gps-test-0001",
        "driver_id": 1,
        "latitude": 33.5731,
        "longitude": -7.5898,
        "speed": 42.0,
        "timestamp": (datetime.now(timezone.utc) - timedelta(seconds=1)).isoformat(),
    }
    event.update(overrides)
    return event


@pytest.mark.parametrize("overrides", [
    {},
    {"latitude": -90, "longitude": -180, "speed": 0},
    {"latitude": 90, "longitude": 180, "speed": 250},
    {"speed": 131},
    {"event_type": "GPS_UPDATE"},
    {"event_id": "historical-id-v1"},
    {"timestamp": "2026-09-27T10:00:00Z"},
    {"timestamp": "2026-09-27T11:00:00+01:00"},
    {"timestamp": "2026-09-27T05:00:00-05:00"},
    {"timestamp": "2026-09-27T11:00:00+0100"},
    {"timestamp": "2026-09-27 10:00:00+00:00"},
])
def test_valid_event_passes(overrides):
    assert validate_gps_event(_valid_event(**overrides)) == (True, None)


@pytest.mark.parametrize("field", [
    "event_id", "driver_id", "latitude", "longitude", "speed", "timestamp",
])
def test_missing_required_field_rejected(field):
    event = _valid_event()
    del event[field]
    valid, reason = validate_gps_event(event)
    assert valid is False
    assert field in reason


@pytest.mark.parametrize("event", [None, [], "abc", 42, True])
def test_non_object_event_rejected(event):
    valid, reason = validate_gps_event(event)
    assert valid is False
    assert "objet JSON" in reason


@pytest.mark.parametrize("field, values", [
    ("event_id", [None, "", "   ", 1, True, [], {}]),
    ("event_type", [None, "", "   ", 1, True, [], {}]),
    ("driver_id", [None, True, False, 0, -1, 1.0, "1", "abc", []]),
])
def test_invalid_identity_or_driver(field, values):
    for value in values:
        valid, reason = validate_gps_event(_valid_event(**{field: value}))
        assert valid is False, (field, value)
        assert field in reason


@pytest.mark.parametrize("field", ["latitude", "longitude", "speed"])
@pytest.mark.parametrize("value", [True, False, "42", None, [], {}, float("nan"), float("inf"), -float("inf"), 10**400])
def test_invalid_numeric_type_or_value(field, value):
    valid, reason = validate_gps_event(_valid_event(**{field: value}))
    assert valid is False
    assert field in reason


@pytest.mark.parametrize("field,value", [
    ("latitude", -90.1), ("latitude", 91.0),
    ("longitude", -181.0), ("longitude", 180.1),
    ("speed", -5.0), ("speed", 251.0),
])
def test_out_of_range_rejected(field, value):
    valid, reason = validate_gps_event(_valid_event(**{field: value}))
    assert valid is False
    assert field in reason


@pytest.mark.parametrize("value", [
    None, 42, True, [], "pas-une-date", "2026-02-30T10:00:00Z",
    "2026-09-27X10:00:00Z", "2026-09-27T10:00:00+00:60",
    "0001-01-01T00:00:00+01:00",
])
def test_unparseable_timestamp_rejected(value):
    valid, reason = validate_gps_event(_valid_event(timestamp=value))
    assert valid is False
    assert "timestamp" in reason


@pytest.mark.parametrize("value", ["2026-09-27T10:00:00", "2026-09-27"])
def test_naive_timestamp_rejected(value):
    valid, reason = validate_gps_event(_valid_event(timestamp=value))
    assert valid is False
    assert "fuseau" in reason


def test_future_timestamp_rejected():
    future = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
    valid, reason = validate_gps_event(_valid_event(timestamp=future))
    assert valid is False
    assert "futur" in reason


@pytest.mark.parametrize("event", [
    {"event_id": "order-v1-001"},
    {"event_id": "order-v1-002", "event_type": "ORDER_ACCEPTED", "status": "ACCEPTED"},
])
def test_order_identity_valid(event):
    assert validate_order_event(event) == (True, None)


@pytest.mark.parametrize("event,field", [
    (None, "objet JSON"), ([], "objet JSON"), ({}, "event_id"),
    ({"event_id": True}, "event_id"), ({"event_id": 1}, "event_id"),
    ({"event_id": "  "}, "event_id"),
    ({"event_id": "order-v1", "event_type": None}, "event_type"),
    ({"event_id": "order-v1", "event_type": False}, "event_type"),
])
def test_order_identity_invalid(event, field):
    valid, reason = validate_order_event(event)
    assert valid is False
    assert field in reason


@pytest.mark.parametrize("field,value", [
    ("event_id", "x" * 51), ("event_id", "bad\x00id"),
    ("event_id", "\ud800"), ("event_type", "x" * 31),
    ("event_type", "bad\x00type"), ("driver_id", 2**31),
])
def test_storage_incompatible_values_rejected(field, value):
    valid, reason = validate_gps_event(_valid_event(**{field: value}))
    assert not valid
    assert field in reason


def test_storage_boundary_values_accepted():
    assert validate_gps_event(_valid_event(
        event_id="x" * 50, event_type="x" * 30, driver_id=2**31 - 1,
    )) == (True, None)


@pytest.mark.parametrize("event", [
    {"event_id": "old-id", "order_id": 1, "driver_id": None,
     "status": "CREATED", "timestamp": "2026-09-27T10:00:00Z"},
    {"event_id": "order-id", "event_type": "ORDER_ACCEPTED", "order_id": 1,
     "driver_id": 2, "status": "ACCEPTED", "event_seq": 2,
     "assigned_at": "2026-09-27T10:00:00Z", "timestamp": "2026-09-27T11:00:00+01:00"},
    {"event_id": "new-id", "assigned_at": None, "driver_id": None},
])
def test_order_payloads_v1_and_s103_accepted(event):
    assert validate_order_event(event) == (True, None)


@pytest.mark.parametrize("field,value", [
    ("order_id", True), ("order_id", "1"), ("order_id", 1.0),
    ("driver_id", False), ("driver_id", -1), ("event_seq", 0),
    ("event_seq", True), ("status", 3), ("status", " "),
    ("timestamp", "2026-09-27T10:00:00"), ("timestamp", None),
    ("assigned_at", "2026-09-27T10:00:00"), ("assigned_at", False),
    ("event_id", "x" * 51), ("event_type", "x" * 31),
])
def test_order_fields_when_present_are_validated(field, value):
    event = {"event_id": "order-v1", field: value}
    valid, reason = validate_order_event(event)
    assert not valid
    assert field in reason
