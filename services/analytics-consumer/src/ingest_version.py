"""Compatibility import; the clock is shared with analytical scheduled jobs."""
from delivery_shared.ingest_version import IngestVersionClock, MAX_UINT64

__all__ = ["IngestVersionClock", "MAX_UINT64"]
