"""Monotonic UInt64 microsecond ingestion stamps for a single writer."""
import time
from threading import Lock

MAX_UINT64 = 2**64 - 1


class IngestVersionClock:
    """Seed from the durable maximum at startup, if available.

    Strictly increases in this process even when the clock stalls or moves
    backward. This is not a distributed sequence or a Kafka identity.
    """
    def __init__(self, last_version=0, *, time_ns=time.time_ns):
        if type(last_version) is not int or not 0 <= last_version <= MAX_UINT64:
            raise ValueError("Invalid previous ingestion version")
        self._last = last_version
        self._time_ns = time_ns
        self._lock = Lock()

    def next(self):
        with self._lock:
            version = max(self._time_ns() // 1000, self._last + 1)
            if not 0 < version <= MAX_UINT64:
                raise OverflowError("Ingestion version exceeds UInt64")
            self._last = version
            return version
