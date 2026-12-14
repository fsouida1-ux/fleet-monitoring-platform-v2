"""Validation des événements V1, avant nettoyage et écriture en base."""

import re
from datetime import datetime, timezone

# Limites du stockage PostgreSQL V1 (INTEGER et VARCHAR).
_MAX_INT = 2**31 - 1
_TIMESTAMP_FORMAT = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}[T ]"
    r"[0-9]{2}:[0-9]{2}(?::[0-9]{2}(?:[.,][0-9]+)?)?"
    r"(?:Z|[+-](?:[01][0-9]|2[0-3])(?::?[0-5][0-9])?)"
)


def _valid_text(value: object, max_length: int | None = None) -> bool:
    if not isinstance(value, str) or not value.strip() or "\x00" in value:
        return False
    if max_length is not None and len(value) > max_length:
        return False
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True


def valid_event_id(event: object) -> str | None:
    """Identifiant utilisable en base, ou None pour un rejet non identifiable."""
    if isinstance(event, dict):
        value = event.get("event_id")
        if _valid_text(value, 50):
            return value
    return None


def _positive_db_int(value: object) -> bool:
    return type(value) is int and 0 < value <= _MAX_INT


def _validate_identity(event: object) -> tuple[bool, str | None]:
    if not isinstance(event, dict):
        return False, "event doit être un objet JSON"
    if valid_event_id(event) is None:
        return False, "event_id doit être une chaîne valide de 1 à 50 caractères"
    # En V1, event_type est facultatif : le consumer fournit un défaut.
    if "event_type" in event and not _valid_text(event["event_type"], 30):
        return False, "event_type doit être une chaîne valide de 1 à 30 caractères"
    return True, None


def _validate_timestamp(value: object, field: str, *, reject_future: bool = False) -> tuple[bool, str | None]:
    if not isinstance(value, str):
        return False, f"{field} doit être une chaîne ISO 8601"
    try:
        event_time = datetime.fromisoformat(value)
        if event_time.tzinfo is None or event_time.utcoffset() is None:
            return False, f"{field} sans fuseau horaire explicite"
        if _TIMESTAMP_FORMAT.fullmatch(value) is None:
            return False, f"{field} au format ISO 8601 invalide"
        event_time = event_time.astimezone(timezone.utc)
    except (ValueError, OverflowError):
        return False, f"{field} non parseable: {value!r}"
    if reject_future and event_time > datetime.now(timezone.utc):
        return False, f"{field} dans le futur: {value!r}"
    return True, None


def validate_order_event(event: object) -> tuple[bool, str | None]:
    """Contrôle les champs V1 présents, sans réappliquer les transitions SQL.

    Seule l'identité est obligatoire pour le consumer historique. Les champs
    ajoutés à l'Outbox en S1.03 ne sont pas imposés aux anciens messages.
    """
    valid, reason = _validate_identity(event)
    if not valid:
        return valid, reason
    for field in ("order_id", "event_seq", "driver_id"):
        if field not in event or (field == "driver_id" and event[field] is None):
            continue
        if not _positive_db_int(event[field]):
            return False, f"{field} invalide: {event[field]!r}"
    if "status" in event and not _valid_text(event["status"]):
        return False, "status doit être une chaîne non vide"
    for field in ("timestamp", "assigned_at"):
        if field not in event or (field == "assigned_at" and event[field] is None):
            continue
        valid, reason = _validate_timestamp(event[field], field)
        if not valid:
            return valid, reason
    return True, None


def validate_gps_event(event: object) -> tuple[bool, str | None]:
    """Retourne (True, None) ou (False, raison) à la première erreur."""
    valid, reason = _validate_identity(event)
    if not valid:
        return valid, reason
    driver_id = event.get("driver_id")
    if not _positive_db_int(driver_id):
        return False, f"driver_id invalide: {driver_id!r}"
    for field, lower, upper in (
        ("latitude", -90, 90),
        ("longitude", -180, 180),
        ("speed", 0, 250),
    ):
        value = event.get(field)
        # bool est exclu ; la comparaison bornée exclut aussi NaN et Inf.
        if type(value) not in (int, float) or not (lower <= value <= upper):
            return False, f"{field} invalide ou hors bornes: {value!r}"
    return _validate_timestamp(event.get("timestamp"), "timestamp", reject_future=True)
