"""Best-effort, bounded-cardinality counters; never part of Kafka acknowledgment."""
from collections import Counter
from datetime import datetime, timezone
import logging
import math
from threading import Event, Lock, Thread
from uuid import uuid4

from .pipeline_metrics import emit_metric

LOG = logging.getLogger(__name__)
COUNTERS = frozenset(("messages_read", "messages_written", "messages_rejected",
                      "messages_duplicate", "event_retries", "infrastructure_retries",
                      "session_retries"))
TOPICS = frozenset(("orders-events", "gps-events", "session"))


def notify_counter(observer, name, topic):
    """Instrumentation failure must not affect a business operation."""
    if observer is not None:
        try:
            observer(name, topic)
        except Exception as exc:
            LOG.warning("Counter observation dropped error_type=%s", type(exc).__name__)


class ConsumerMetrics:
    """One periodic writer per process. Lock only protects memory, never database IO.

    Positive deltas are drained in a single transaction. If a flush fails, the
    drained batch is discarded and logged (commit outcome may be ambiguous).
    No unbounded retry backlog; a later successful flush resumes collection.
    """
    def __init__(self, connect, group, interval_seconds=30, *, clock=None):
        if type(interval_seconds) is not int or interval_seconds <= 0:
            raise ValueError("Metrics interval must be a positive integer")
        self.connect = connect
        self.group = group
        self.interval = interval_seconds
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        self.instance = uuid4().hex
        self._counts = Counter()
        self._durations = {}
        self._lock = Lock()
        self._start = self.clock()
        self._stop = Event()
        self._thread = Thread(target=self._run, name="consumer-metrics", daemon=True)

    def observe(self, name, topic):
        if name not in COUNTERS or topic not in TOPICS:
            raise ValueError("Unknown counter or topic")
        with self._lock:
            self._counts[name, topic] += 1

    def observe_duration(self, topic, milliseconds, rows):
        """Fixed-size window aggregates per topic; called only by analytics."""
        if (topic not in TOPICS - {"session"}
                or type(milliseconds) not in (int, float) or not math.isfinite(milliseconds)
                or milliseconds < 0 or type(rows) is not int or rows < 1):
            raise ValueError("Invalid insert duration observation")
        with self._lock:
            count, total, maximum, row_count = self._durations.get(topic, (0, 0.0, 0.0, 0))
            self._durations[topic] = (count + 1, total + milliseconds,
                                      max(maximum, milliseconds), row_count + rows)

    def flush(self):
        with self._lock:
            counts, self._counts = self._counts, Counter()
            durations, self._durations = self._durations, {}
            start, end = self._start, self.clock()
            self._start = end
        if not counts and not durations:
            return True
        conn = None
        try:
            conn = self.connect()
            with conn.cursor() as cur:
                for (name, topic), value in sorted(counts.items()):
                    emit_metric(cur, name, value, {
                        "consumer_group": self.group, "topic": topic,
                        "instance_id": self.instance, "kind": "delta",
                        "window_start": start.isoformat(), "window_end": end.isoformat(),
                    }, measured_at=end)
                for topic, (count, total, maximum, row_count) in sorted(durations.items()):
                    emit_metric(cur, "clickhouse_insert_duration_ms", total / count, {
                        "consumer_group": self.group, "topic": topic,
                        "instance_id": self.instance, "kind": "window_mean",
                        "window_start": start.isoformat(), "window_end": end.isoformat(),
                        "insert_count": count, "rows_written": row_count,
                        "max_duration_ms": maximum,
                    }, measured_at=end)
            conn.commit()
            return True
        except Exception as exc:
            LOG.error("Consumer metric batch dropped count=%s error_type=%s",
                      sum(counts.values()), type(exc).__name__)
            if conn is not None:
                try:
                    conn.rollback()
                except Exception:
                    pass
            return False
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception as exc:
                    LOG.warning("Metric connection close failed error_type=%s", type(exc).__name__)

    def _run(self):
        while not self._stop.wait(self.interval):
            self.flush()
        self.flush()

    def start(self):
        self._thread.start()

    def close(self, timeout=8):
        self._stop.set()
        self._thread.join(timeout)
        if self._thread.is_alive():
            LOG.warning("Metrics shutdown deadline reached; last batch may be lost")
