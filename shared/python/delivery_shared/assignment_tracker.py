"""Thread-safe Kafka assignment epochs shared by both consumer groups."""
from threading import Lock


class AssignmentTracker:
    def __init__(self):
        self._lock = Lock()
        self._serial = 0
        self._tokens = {}

    def assigned(self, partitions):
        with self._lock:
            for tp in partitions:
                self._serial += 1
                self._tokens[tp] = self._serial

    def revoked(self, partitions):
        with self._lock:
            for tp in partitions:
                self._tokens.pop(tp, None)

    def snapshot(self):
        with self._lock:
            return dict(self._tokens)

    def owns(self, tp, token):
        with self._lock:
            return self._tokens.get(tp) == token
