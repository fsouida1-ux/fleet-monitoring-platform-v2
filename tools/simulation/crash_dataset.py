"""Deterministic V2 GPS test fixture. No external dependencies."""
from datetime import datetime, timedelta, timezone
import json

TOTAL = 1000
DRIVER = 1
START = datetime(2025, 1, 1, tzinfo=timezone.utc)


def event_id(index):
    if not 0 <= index < TOTAL:
        raise ValueError("Event index out of range")
    return f"00000306-0000-4000-8000-{index:012d}"


def event(index):
    at = START + timedelta(seconds=index)
    return dict(event_id=event_id(index), schema_version=2, event_type="GPS_UPDATE",
                driver_id=DRIVER, latitude=33.5, longitude=-7.5, speed_kmh=0,
                gps_accuracy_m=8.0, event_time=at.isoformat(),
                produced_at=at.isoformat())


def value(index):
    return json.dumps(event(index), separators=(",", ":")).encode()
