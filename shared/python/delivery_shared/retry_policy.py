"""S3.02: pure retry policy; no Kafka offset or DB access here."""

from dataclasses import dataclass
import math
import logging
import random

logger = logging.getLogger(__name__)


class PermanentEventError(Exception):
    """A message cannot be processed, regardless of retries."""

    def __init__(self, error_code: str, error_message: str):
        super().__init__(error_message)
        self.error_code = error_code
        self.error_message = error_message


class InfrastructureUnavailable(Exception):
    """Do not advance the source offset. Retry only after backpressure."""


class ProcessingStopped(Exception):
    """Cooperative shutdown while waiting; leave source offset pending."""


@dataclass(frozen=True)
class Rejection:
    error_code: str
    error_message: str
    attempts: int


@dataclass(frozen=True)
class RetrySettings:
    # 1 initial attempt + 3 retries, approved for S3.02.
    event_delays: tuple[float, ...] = (1.0, 2.0, 4.0)
    jitter_ratio: float = 0.2
    infrastructure_initial: float = 1.0
    infrastructure_cap: float = 60.0

    def __post_init__(self):
        if not self.event_delays or any(
            not math.isfinite(v) or v <= 0 for v in self.event_delays
        ):
            raise ValueError("Event retry delays must be finite and positive")
        if not math.isfinite(self.jitter_ratio) or not 0 <= self.jitter_ratio <= 1:
            raise ValueError("Jitter ratio must be between 0 and 1")
        if not (math.isfinite(self.infrastructure_initial) and
                math.isfinite(self.infrastructure_cap) and
                0 < self.infrastructure_initial <= self.infrastructure_cap <= 60):
            raise ValueError("Infrastructure backoff cap must be in (0, 60] seconds")


def jittered(delay, settings, random_value=random.random):
    return delay * (1 + settings.jitter_ratio * random_value())


def infrastructure_delay(failures, settings=RetrySettings(), *, random_value=random.random):
    if type(failures) is not int or failures < 1:
        raise ValueError("Failure count must be a positive integer")
    # A long outage cannot overflow the exponent or exceed the base cap.
    base = min(settings.infrastructure_initial * 2 ** min(failures - 1, 60),
               settings.infrastructure_cap)
    return jittered(base, settings, random_value)


def is_infrastructure_error(exc):
    """Connection/availability failures; unknown errors are retried first."""
    if isinstance(exc, InfrastructureUnavailable):
        return True
    sqlstate = getattr(exc, "pgcode", None) or getattr(exc, "sqlstate", None)
    if isinstance(sqlstate, str):
        return (sqlstate.startswith(("08", "53", "58")) or
                sqlstate in {"57P01", "57P02", "57P03"})
    names = {cls.__name__ for cls in type(exc).__mro__}
    # psycopg2 connection errors may have no SQLSTATE.
    return bool(names & {"OperationalError", "InterfaceError"}) or isinstance(
        exc, (ConnectionError,)
    )


def safe_failure_description(exc):
    # Don't expose DSNs, credentials, SQL bodies or arbitrary exception text.
    state = getattr(exc, "pgcode", None) or getattr(exc, "sqlstate", None)
    if isinstance(state, str) and len(state) == 5 and state.isalnum():
        return f"{type(exc).__name__} (SQLSTATE {state})"
    return type(exc).__name__


def process_with_retry(operation, *, rollback, dependencies_healthy, wait,
                       settings=RetrySettings(), random_value=random.random):
    """None means success; Rejection means terminal data/event failure.

    Every failed attempt rolls back before further decisions. A failed
    rollback or health check is infrastructure failure. No commit or DLQ
    publication is performed here. wait(seconds) returns True on shutdown.
    """
    for attempt in range(1, len(settings.event_delays) + 2):
        try:
            operation()
            return None
        except ProcessingStopped:
            raise
        except Exception as exc:
            try:
                rollback()
            except Exception as rollback_error:
                raise InfrastructureUnavailable("Rollback failed") from rollback_error

            if isinstance(exc, PermanentEventError):
                return Rejection(exc.error_code, exc.error_message, attempt)
            if is_infrastructure_error(exc):
                raise InfrastructureUnavailable(safe_failure_description(exc)) from exc

            if attempt <= len(settings.event_delays):
                delay = settings.event_delays[attempt - 1]
                logger.warning("Event retry %s/%s after %s", attempt, len(settings.event_delays),
                               safe_failure_description(exc))
                if wait(jittered(delay, settings, random_value)):
                    raise ProcessingStopped("Shutdown during retry") from exc
                continue

            try:
                healthy = dependencies_healthy()
            except Exception as health_error:
                raise InfrastructureUnavailable("Dependency health check failed") from health_error
            if not healthy:
                raise InfrastructureUnavailable("Dependencies unhealthy after retries") from exc
            return Rejection("RETRY_EXHAUSTED", safe_failure_description(exc), attempt)

    raise AssertionError("Unreachable retry state")
