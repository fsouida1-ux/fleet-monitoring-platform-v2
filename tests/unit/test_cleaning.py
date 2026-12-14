"""Tests du nettoyage de données GPS déjà validées."""

from datetime import datetime, timezone

import pytest

from cleaning import clean_gps_event
from validation import validate_gps_event


def _valid_event(**overrides):
    event = {
        "event_id": "gps-test-0001",
        "driver_id": 1,
        "latitude": 33,
        "longitude": -7.5898,
        "speed": 42,
        "timestamp": "2026-09-27T10:00:00+00:00",
    }
    event.update(overrides)
    assert validate_gps_event(event) == (True, None)
    return event


def test_types_are_normalized():
    cleaned = clean_gps_event(_valid_event())
    assert cleaned["event_id"] == "gps-test-0001"
    assert type(cleaned["driver_id"]) is int
    assert cleaned["driver_id"] == 1
    assert cleaned["latitude"] == 33.0
    assert cleaned["longitude"] == -7.5898
    assert cleaned["speed"] == 42.0
    for field in ("latitude", "longitude", "speed"):
        assert type(cleaned[field]) is float
    assert isinstance(cleaned["recorded_at"], datetime)


@pytest.mark.parametrize("timestamp", [
    "2026-09-27T10:00:00Z",
    "2026-09-27T11:00:00+01:00",
    "2026-09-27T05:00:00-05:00",
])
def test_timestamp_normalized_to_utc(timestamp):
    cleaned = clean_gps_event(_valid_event(timestamp=timestamp))
    assert cleaned["recorded_at"] == datetime(2026, 9, 27, 10, tzinfo=timezone.utc)
    assert cleaned["recorded_at"].tzinfo is timezone.utc


def test_original_event_is_not_mutated():
    raw_event = _valid_event()
    original = raw_event.copy()
    cleaned = clean_gps_event(raw_event)
    assert cleaned is not raw_event
    assert raw_event == original
    assert isinstance(raw_event["timestamp"], str)
