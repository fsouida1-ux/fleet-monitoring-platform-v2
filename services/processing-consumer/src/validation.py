"""Compatibility import: the contracts now live in delivery_shared."""
from delivery_shared.event_validation import (
    valid_event_id,
    validate_gps_event,
    validate_order_event,
)

__all__ = ["valid_event_id", "validate_gps_event", "validate_order_event"]
