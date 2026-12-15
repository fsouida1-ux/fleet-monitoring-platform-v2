"""S3.02: lossless Kafka DLQ envelope and confirmed publication."""

import base64
from dataclasses import dataclass
from datetime import datetime, timezone
import json

from delivery_shared.retry_policy import InfrastructureUnavailable, PermanentEventError, Rejection


_SOURCE_TOPICS = {"orders-events": "order_id", "gps-events": "driver_id"}
_GROUP_ROLES = {"ops", "analytics"}


@dataclass(frozen=True)
class SourceRecord:
    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes | None

    @classmethod
    def from_message(cls, message):
        return cls(message.topic, message.partition, message.offset, message.key, message.value)


def _reject_nonstandard_number(value):
    raise ValueError(f"Non-JSON number: {value}")


def decode_record(record: SourceRecord):
    """Decode only after retaining the exact Kafka key and original bytes."""
    if record.value is None:
        raise PermanentEventError("INVALID_JSON", "Kafka value is null (tombstone)")
    try:
        return json.loads(
            record.value.decode("utf-8"), parse_constant=_reject_nonstandard_number
        )
    except (UnicodeDecodeError, ValueError, RecursionError) as exc:
        raise PermanentEventError("INVALID_JSON", "Invalid UTF-8 or JSON payload") from exc


def dlq_topic(source_topic, role):
    if source_topic not in _SOURCE_TOPICS or role not in _GROUP_ROLES:
        raise ValueError("Unknown source topic or DLQ role")
    return f"{source_topic}-dlq-{role}"


def _base64(value):
    return None if value is None else base64.b64encode(value).decode("ascii")


def _recover_event_id(event):
    value = event.get("event_id") if isinstance(event, dict) else None
    if isinstance(value, str) and value.strip() and "\x00" not in value:
        try:
            value.encode("utf-8")
        except UnicodeEncodeError:
            return None
        return value
    return None


def dlq_key(record, decoded):
    """Use a valid business key if recoverable, else the original Kafka key."""
    if isinstance(decoded, dict):
        candidate = decoded.get(_SOURCE_TOPICS[record.topic])
        if type(candidate) is int and 0 < candidate <= 2**31 - 1:
            return str(candidate).encode("ascii")
    return record.key


def build_envelope(record: SourceRecord, decoded, consumer_group, rejection: Rejection,
                   *, now=None):
    if record.topic not in _SOURCE_TOPICS or not consumer_group:
        raise ValueError("Invalid source topic or consumer group")
    timestamp = now if now is not None else datetime.now(timezone.utc)
    if timestamp.tzinfo is None or timestamp.utcoffset() is None:
        raise ValueError("DLQ timestamp must have an explicit timezone")
    return {
        "payload_original": _base64(record.value),
        "payload_encoding": "base64",
        "source_key": _base64(record.key),
        "source_key_encoding": "base64",
        "event_id": _recover_event_id(decoded),
        "source_topic": record.topic,
        "source_partition": record.partition,
        "source_offset": record.offset,
        "consumer_group": consumer_group,
        "error_code": rejection.error_code,
        "error_message": rejection.error_message.encode("utf-8", "backslashreplace").decode("utf-8").replace("\x00", r"\u0000"),
        "failed_at": timestamp.astimezone(timezone.utc).isoformat(),
        "attempts": rejection.attempts,
    }


def publish_dlq(producer, record, decoded, *, consumer_group, role, rejection,
                ack_timeout=10):
    """Return only after confirmed Kafka write. Failures leave offset pending."""
    topic = dlq_topic(record.topic, role)
    envelope = build_envelope(record, decoded, consumer_group, rejection)
    publish_envelope(producer, record, decoded, topic, envelope, ack_timeout=ack_timeout)
    return envelope


def publish_envelope(producer, record, decoded, topic, envelope, *, ack_timeout=10):
    """Republish the same persisted envelope after an uncertain ACK."""
    data = json.dumps(envelope, ensure_ascii=True, allow_nan=False, sort_keys=True).encode("utf-8")
    try:
        producer.send(topic, key=dlq_key(record, decoded), value=data).get(timeout=ack_timeout)
    except Exception as exc:
        raise InfrastructureUnavailable("DLQ publication not confirmed") from exc
