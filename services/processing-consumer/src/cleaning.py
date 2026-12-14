"""Nettoyage des événements GPS V1 préalablement validés."""

from datetime import datetime, timezone


def clean_gps_event(event: dict) -> dict:
    """Normalise les nombres et l'instant en UTC, sans modifier l'original."""
    return {
        "event_id": event["event_id"],
        "driver_id": event["driver_id"],
        "latitude": float(event["latitude"]),
        "longitude": float(event["longitude"]),
        "speed": float(event["speed"]),
        "recorded_at": datetime.fromisoformat(event["timestamp"]).astimezone(
            timezone.utc
        ),
    }
