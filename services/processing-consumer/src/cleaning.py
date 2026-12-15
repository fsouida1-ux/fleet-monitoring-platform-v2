"""Nettoyage des événements GPS V1/V2 préalablement validés."""

from datetime import datetime, timezone


def clean_gps_event(event: dict) -> dict:
    """Normalise les nombres et l'instant en UTC, sans modifier l'original."""
    version = event.get("schema_version", 1)
    result = {
        "event_id": event["event_id"],
        "driver_id": event["driver_id"],
        "latitude": float(event["latitude"]),
        "longitude": float(event["longitude"]),
        "speed": float(event["speed_kmh" if version == 2 else "speed"]),
        "recorded_at": datetime.fromisoformat(event["event_time" if version == 2 else "timestamp"]).astimezone(
            timezone.utc
        ),
    }
    result.update(schema_version=version,
                  gps_accuracy_m=float(event["gps_accuracy_m"]) if version == 2 else None,
                  produced_at=datetime.fromisoformat(event["produced_at"]).astimezone(timezone.utc) if version == 2 else None)
    return result
