"""Contrats V1/V2 partagés par les consumers opérationnel et analytique."""

import re
import math
from decimal import Decimal, InvalidOperation
from uuid import UUID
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
    if "schema_version" in event:
        return _validate_versioned_order(event)
    if any(field in event for field in ("legacy_order", "event_time", "produced_at")):
        return False, "schema_version obligatoire pour le contrat canonique"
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



_ORDER_STATUSES = {"CREATED", "ASSIGNED", "PICKED_UP", "IN_TRANSIT", "DELIVERED", "CANCELLED"}


def _validate_versioned_order(event: dict) -> tuple[bool, str | None]:
    """V2 complete, or explicitly marked canonical V1 continuation."""
    version = event.get("schema_version")
    if type(version) is not int or version not in (1, 2):
        return False, "schema_version non supportée"
    legacy = version == 1
    if event.get("legacy_order", False) is not legacy:
        return False, "legacy_order incompatible avec schema_version"
    try:
        UUID(event["event_id"])
    except (ValueError, TypeError, AttributeError):
        return False, "event_id doit être un UUID"
    required = ("order_id", "event_seq", "customer_id", "merchant_id", "zone_id",
                "driver_id", "assigned_at", "amount", "currency", "status",
                "created_at", "promised_at", "delivered_at", "cancellation_reason",
                "event_time", "produced_at", "event_type")
    for field in required:
        if field not in event:
            return False, f"{field} absent"
    if "received_at" in event:
        return False, "received_at est réservé au consumer"
    for field in ("order_id", "event_seq", "customer_id", "merchant_id", "zone_id", "driver_id"):
        value = event[field]
        if value is None and (field == "driver_id" or (legacy and field in ("merchant_id", "zone_id"))):
            continue
        if not _positive_db_int(value):
            return False, f"{field} invalide"
    status = event["status"]
    if not isinstance(status, str) or status not in _ORDER_STATUSES:
        return False, "status invalide"
    if event["event_seq"] == 1:
        if event["event_type"] != "ORDER_CREATED" or status != "CREATED" or legacy:
            return False, "event_type/status incompatible avec event_seq initial"
    elif event["event_type"] != "ORDER_STATUS_CHANGED" or status == "CREATED":
        return False, "event_type/status incompatible avec une transition"
    amount = event["amount"]
    if not (legacy and amount is None):
        if type(amount) not in (int, float):
            return False, "amount doit être un nombre JSON"
        try:
            decimal = Decimal(str(amount))
            if not decimal.is_finite() or not 0 <= decimal <= Decimal("9999999999.99") or decimal != decimal.quantize(Decimal("0.01")):
                return False, "amount invalide"
        except InvalidOperation:
            return False, "amount invalide"
    if event["currency"] != "MAD" and not (legacy and event["currency"] is None):
        return False, "currency doit être MAD"
    dates = {}
    for field in ("created_at", "promised_at", "assigned_at", "delivered_at", "event_time", "produced_at"):
        value = event[field]
        if value is None and (field in ("assigned_at", "delivered_at") or (legacy and field == "promised_at")):
            dates[field] = None
            continue
        valid, reason = _validate_timestamp(value, field)
        if not valid:
            return valid, reason
        dates[field] = datetime.fromisoformat(value).astimezone(timezone.utc)
    created, at, produced = dates["created_at"], dates["event_time"], dates["produced_at"]
    if not created <= at <= produced:
        return False, "event_time/produced_at incohérents"
    if dates["promised_at"] is not None and dates["promised_at"] < created:
        return False, "promised_at antérieur à created_at"
    if status == "CREATED" and at != created:
        return False, "event_time doit correspondre à created_at"
    assigned = dates["assigned_at"]
    if (event["driver_id"] is None) != (assigned is None):
        return False, "driver_id/assigned_at incohérents"
    if status in {"ASSIGNED", "PICKED_UP", "IN_TRANSIT", "DELIVERED"} and assigned is None:
        return False, "assigned_at obligatoire après affectation"
    if status == "CREATED" and assigned is not None:
        return False, "assigned_at interdit avant affectation"
    if assigned is not None and (not created <= assigned <= at or (status == "ASSIGNED" and assigned != at)):
        return False, "assigned_at incohérent"
    if status == "DELIVERED":
        if dates["delivered_at"] != at:
            return False, "delivered_at doit correspondre à event_time"
    elif dates["delivered_at"] is not None:
        return False, "delivered_at interdit avant livraison"
    if status == "CANCELLED":
        if not _valid_text(event["cancellation_reason"]):
            return False, "cancellation_reason obligatoire"
    elif event["cancellation_reason"] is not None:
        return False, "cancellation_reason interdit hors annulation"
    return True, None

def validate_gps_event(event: object) -> tuple[bool, str | None]:
    """Retourne (True, None) ou (False, raison) à la première erreur."""
    valid, reason = _validate_identity(event)
    if not valid:
        return valid, reason
    if "schema_version" in event:
        return _validate_gps_v2(event)
    if any(key in event for key in ("speed_kmh", "gps_accuracy_m", "event_time", "produced_at", "received_at")):
        return False, "schema_version obligatoire pour GPS V2"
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


def _validate_gps_v2(event: dict) -> tuple[bool, str | None]:
    if type(event["schema_version"]) is not int or event["schema_version"] != 2:
        return False, "schema_version GPS non supportée"
    try:
        if str(UUID(event["event_id"])) != event["event_id"]:
            return False, "event_id doit être un UUID canonique"
    except (ValueError, AttributeError, TypeError):
        return False, "event_id doit être un UUID"
    if event.get("event_type") != "GPS_UPDATE":
        return False, "event_type GPS invalide"
    if "received_at" in event or "speed" in event or "timestamp" in event:
        return False, "champ réservé au consumer ou au contrat V1"
    if not _positive_db_int(event.get("driver_id")):
        return False, "driver_id invalide"
    for key, lo, hi in (("latitude", -90, 90), ("longitude", -180, 180),
                        ("speed_kmh", 0, 250), ("gps_accuracy_m", 0, float("inf"))):
        value = event.get(key)
        try:
            valid = type(value) in (int, float) and lo <= value <= hi and math.isfinite(value)
        except OverflowError:
            valid = False
        if not valid:
            return False, f"{key} invalide"
    for key in ("event_time", "produced_at"):
        valid, reason = _validate_timestamp(event.get(key), key, reject_future=True)
        if not valid:
            return valid, reason
    if datetime.fromisoformat(event["event_time"]) > datetime.fromisoformat(event["produced_at"]):
        return False, "event_time postérieur à produced_at"
    return True, None

def event_error_code(topic: str, event: object) -> str:
    """Same classification for both consumer groups after validation fails."""
    if topic not in ("gps-events", "orders-events"):
        raise ValueError("Unknown source topic")
    version = event.get("schema_version") if isinstance(event, dict) else None
    supported = (2,) if topic == "gps-events" else (1, 2)
    version_present = isinstance(event, dict) and "schema_version" in event
    return ("UNSUPPORTED_SCHEMA" if version_present and
            (type(version) is not int or version not in supported)
            else "INVALID_EVENT")
