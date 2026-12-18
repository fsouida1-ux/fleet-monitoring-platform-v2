"""Pure mapping of validated Kafka events to the S4.01 ClickHouse raw schema.

No database calls, offset management, operational decisions or dq_flag.
The caller retains the SourceRecord and decodes with the common DLQ decoder
before calling map_event, so failures can be routed with original bytes.
"""
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

from delivery_shared.dlq import SourceRecord
from delivery_shared.event_validation import (
    event_error_code, validate_gps_event, validate_order_event,
)
from delivery_shared.retry_policy import PermanentEventError

GPS_COLUMNS = (
    "event_id", "schema_version", "driver_id", "event_time", "produced_at",
    "received_at", "latitude", "longitude", "speed_kmh", "gps_accuracy_m",
    "source_topic", "source_partition", "source_offset", "raw_payload", "ingest_version",
)
ORDER_COLUMNS = (
    "event_id", "schema_version", "legacy_order", "order_id", "event_seq",
    "event_type", "status", "customer_id", "merchant_id", "zone_id", "driver_id",
    "amount", "currency", "created_at", "promised_at", "assigned_at", "delivered_at",
    "cancellation_reason", "event_time", "produced_at", "received_at",
    "source_topic", "source_partition", "source_offset", "raw_payload", "ingest_version",
)
MAX_DB_ID = 2**31 - 1
MAX_UINT64 = 2**64 - 1
STATUS_V2 = {"CREATED", "ASSIGNED", "PICKED_UP", "IN_TRANSIT", "DELIVERED", "CANCELLED"}
STATUS_V1_MAP = {"ACCEPTED": "ASSIGNED", "DELIVERING": "IN_TRANSIT"}


@dataclass(frozen=True)
class MappedRow:
    table: str
    columns: tuple[str, ...]
    values: tuple


def _invalid(reason):
    raise PermanentEventError("INVALID_EVENT", reason)


def _utc_date(value, field):
    """Parse the source instant with an explicit timezone, unchanged in UTC."""
    if not isinstance(value, str):
        _invalid(f"{field} absent ou invalide")
    try:
        dt = datetime.fromisoformat(value)
        if dt.tzinfo is None or dt.utcoffset() is None:
            _invalid(f"{field} sans fuseau")
        dt = dt.astimezone(timezone.utc)
    except (ValueError, OverflowError):
        _invalid(f"{field} invalide")
    return dt


def _optional_date(event, field):
    value = event.get(field)
    return None if value is None else _utc_date(value, field)


def _id(value, field, *, required=False):
    if value is None and not required:
        return None
    if type(value) is not int or not 0 < value <= MAX_DB_ID:
        _invalid(f"{field} absent ou invalide")
    return value


def _optional_text(event, field):
    value = event.get(field)
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip() or "\x00" in value:
        _invalid(f"{field} invalide")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        _invalid(f"{field} invalide")
    return value


def _amount(value):
    if value is None:
        return None
    if type(value) not in (int, float):
        _invalid("amount invalide")
    try:
        result = Decimal(str(value))
        if (not result.is_finite() or not 0 <= result <= Decimal("9999999999.99")
                or result != result.quantize(Decimal("0.01"))):
            _invalid("amount invalide")
        return result.quantize(Decimal("0.01"))
    except InvalidOperation:
        _invalid("amount invalide")


def _metadata(record, received_at, ingest_version):
    # These are supplied by our runtime, not by the Kafka payload.
    # A programming/configuration error must not be treated as bad source data.
    if (type(record.partition) is not int or not 0 <= record.partition < 2**32
            or type(record.offset) is not int or not 0 <= record.offset <= MAX_UINT64
            or type(ingest_version) is not int or not 0 < ingest_version <= MAX_UINT64
            or not isinstance(received_at, datetime) or received_at.tzinfo is None
            or received_at.utcoffset() is None):
        raise ValueError("Invalid ingestion metadata")
    received_at = received_at.astimezone(timezone.utc)
    if record.value is None:
        raise PermanentEventError("INVALID_JSON", "Kafka value is null")
    try:
        raw_payload = record.value.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise PermanentEventError("INVALID_JSON", "Invalid UTF-8 payload") from exc
    return {
        "received_at": received_at,
        "source_topic": record.topic,
        "source_partition": record.partition,
        "source_offset": record.offset,
        "raw_payload": raw_payload,
        "ingest_version": ingest_version,
    }


def _order(event):
    version = event.get("schema_version", 1)
    unversioned = "schema_version" not in event
    status = _optional_text(event, "status")
    if unversioned:
        status = STATUS_V1_MAP.get(status, status)
    if status is not None and status not in STATUS_V2:
        _invalid("status inconnu pour le stockage analytique")
    currency = _optional_text(event, "currency")
    if currency is not None and currency != "MAD":
        _invalid("currency doit être MAD")
    return {
        "event_id": event["event_id"],
        "schema_version": version,
        "legacy_order": version == 1,
        "order_id": _id(event.get("order_id"), "order_id", required=True),
        "event_seq": _id(event.get("event_seq"), "event_seq"),
        "event_type": _optional_text(event, "event_type"),
        "status": status,
        **{field: _id(event.get(field), field) for field in
           ("customer_id", "merchant_id", "zone_id", "driver_id")},
        "amount": _amount(event.get("amount")),
        "currency": currency,
        **{field: _optional_date(event, field) for field in
           ("created_at", "promised_at", "assigned_at", "delivered_at")},
        "cancellation_reason": _optional_text(event, "cancellation_reason"),
        "event_time": _utc_date(event.get("timestamp" if unversioned else "event_time"), "event_time"),
        "produced_at": _optional_date(event, "produced_at"),
    }


def _gps(event):
    version = event.get("schema_version", 1)
    return {
        "event_id": event["event_id"],
        "schema_version": version,
        "driver_id": event["driver_id"],
        "event_time": _utc_date(event["event_time" if version == 2 else "timestamp"], "event_time"),
        "produced_at": _optional_date(event, "produced_at"),
        "latitude": float(event["latitude"]),
        "longitude": float(event["longitude"]),
        "speed_kmh": float(event["speed_kmh" if version == 2 else "speed"]),
        "gps_accuracy_m": float(event["gps_accuracy_m"]) if version == 2 else None,
    }


def map_event(record: SourceRecord, decoded, *, received_at, ingest_version) -> MappedRow:
    """Validate shared contracts, enforce storage constraints, and keep exact JSON."""
    if record.topic == "orders-events":
        validator, mapper, table, columns = validate_order_event, _order, "raw.order_events", ORDER_COLUMNS
    elif record.topic == "gps-events":
        validator, mapper, table, columns = validate_gps_event, _gps, "raw.gps_events", GPS_COLUMNS
    else:
        raise ValueError("Unexpected source topic")
    valid, reason = validator(decoded)
    if not valid:
        raise PermanentEventError(event_error_code(record.topic, decoded), reason)
    if "received_at" in decoded:
        _invalid("received_at est réservé au consumer")
    fields = mapper(decoded)
    fields.update(_metadata(record, received_at, ingest_version))
    return MappedRow(table, columns, tuple(fields[name] for name in columns))
