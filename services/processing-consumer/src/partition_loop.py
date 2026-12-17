"""Bounded, partition-local scheduling. Only the caller uses the Kafka consumer.

The listener may run on kafka-python's IO thread. It only changes ownership
tokens; polling, pause/resume, seek and offset commits stay on the caller.
A single worker runs durable business operations outside that caller.
"""
from dataclasses import dataclass, field
import logging
from threading import Event, Lock
import time

from delivery_shared.consumer_metrics import notify_counter
from delivery_shared.retry_policy import (
    InfrastructureUnavailable, ProcessingStopped, infrastructure_delay,
    safe_failure_description,
)

logger = logging.getLogger(__name__)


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


@dataclass
class Pending:
    message: object
    token: int
    failures: int = 0
    retry_at: float = 0.0
    cancelled: Event = field(default_factory=Event)


class PartitionLoop:
    """At most one fetched record per assigned partition, one active worker.

    A worker cannot commit offsets or use the group consumer. A stale worker
    may complete its DB transaction; its result is discarded after revocation.
    Kafka rejection of an offset commit ends the session (replay from broker).
    """
    def __init__(self, consumer, tracker, executor, work, commit, settings,
                 shutdown, on_progress, *, clock=time.monotonic,
                 delay=infrastructure_delay, poll_ms=50, observer=None):
        self.consumer = consumer
        self.tracker = tracker
        self.executor = executor
        self.work = work
        self.commit = commit
        self.settings = settings
        self.shutdown = shutdown
        self.on_progress = on_progress
        self.clock = clock
        self.delay = delay
        self.poll_ms = poll_ms
        self.observer = observer
        self.pending = {}
        self.active = None

    def _owned(self, tp, item):
        return (self.tracker.owns(tp, item.token)
                and tp in self.consumer.assignment()
                and self.tracker.owns(tp, item.token))

    def _discard_revoked(self):
        for tp, item in list(self.pending.items()):
            if not self._owned(tp, item):
                item.cancelled.set()
                del self.pending[tp]
                logger.info("S303 revoked work discarded: %s offset=%s", tp, item.message.offset)

    def _rewind_ambiguous(self, tp, token):
        # A poll can straddle a rebalance. Don't guess whether the returned
        # record belongs to the old or new assignment. Re-read from Kafka's
        # committed position (earliest only if no committed position exists).
        if not self.tracker.owns(tp, token) or tp not in self.consumer.assignment():
            return
        offset = self.consumer.committed(tp, timeout_ms=5000)
        if not self.tracker.owns(tp, token) or tp not in self.consumer.assignment():
            return
        try:
            if offset is None:
                self.consumer.seek_to_beginning(tp)
            else:
                self.consumer.seek(tp, offset)
        except (AssertionError, ValueError) as exc:
            raise InfrastructureUnavailable("Assignment changed while rewinding") from exc

    def _poll(self):
        before = self.tracker.snapshot()
        records = self.consumer.poll(timeout_ms=self.poll_ms, max_records=1)
        after = self.tracker.snapshot()
        self._discard_revoked()
        for tp, batch in records.items():
            if not batch:
                continue
            token = after.get(tp)
            if token is None or tp not in self.consumer.assignment():
                continue  # revoked: new owner reads from committed offset
            if before.get(tp) != token:
                self._rewind_ambiguous(tp, token)
                continue
            if not self.tracker.owns(tp, token):
                continue
            if len(batch) != 1 or tp in self.pending:
                # No skipping on a surprising client result. Rejoin safely.
                raise InfrastructureUnavailable("Partition backpressure invariant violated")
            item = Pending(batch[0], token)
            self.pending[tp] = item
            notify_counter(self.observer, "messages_read", item.message.topic)
            try:
                self.consumer.pause(tp)
            except (AssertionError, ValueError) as exc:
                raise InfrastructureUnavailable("Assignment changed while pausing") from exc

    def _complete(self):
        if self.active is None:
            return
        tp, item, future = self.active
        if not future.done():
            return
        self.active = None
        if self.pending.get(tp) is not item or not self._owned(tp, item):
            # Consume the result (including an exception) without committing.
            # A stale transaction may have completed; DB idempotence covers replay.
            try:
                future.result()
            except Exception as exc:
                logger.info("S303 stale work ended: %s", safe_failure_description(exc))
            return
        try:
            future.result()
        except ProcessingStopped:
            if self.shutdown.is_requested() or not self._owned(tp, item):
                return
            raise
        except InfrastructureUnavailable as exc:
            item.failures += 1
            item.retry_at = self.clock() + self.delay(item.failures, self.settings)
            logger.warning("S303 partition pending: %s offset=%s failure=%s cause=%s",
                           tp, item.message.offset, item.failures,
                           safe_failure_description(exc.__cause__ or exc))
            return
        if self.shutdown.is_requested() or not self._owned(tp, item):
            return
        # Only this exact durable record is committed; no implicit/batch commit.
        self.commit(self.consumer, item.message)
        self.on_progress()
        del self.pending[tp]
        if self._owned(tp, item):
            try:
                self.consumer.resume(tp)
            except (AssertionError, ValueError) as exc:
                raise InfrastructureUnavailable("Assignment changed while resuming") from exc

    def _dispatch(self):
        if self.active is not None or self.shutdown.is_requested():
            return
        for tp, item in self.pending.items():
            if self._owned(tp, item) and self.clock() >= item.retry_at:
                future = self.executor.submit(self.work, item.message, item.cancelled)
                if item.failures:
                    notify_counter(self.observer, "infrastructure_retries", item.message.topic)
                self.active = (tp, item, future)
                return

    def step(self):
        # Poll before using completions to observe pending rebalance callbacks.
        self._discard_revoked()
        self._poll()
        self._complete()
        self._discard_revoked()
        self._dispatch()

    def run(self):
        try:
            while not self.shutdown.is_requested():
                self.step()
        finally:
            self.cancel()

    def cancel(self):
        for item in self.pending.values():
            item.cancelled.set()
        if self.active is not None:
            self.active[1].cancelled.set()
