"""Cooperative shutdown for long-running services."""

import signal
import time


class ShutdownController:
    """Handle shutdown requests without interrupting business operations."""

    def __init__(self) -> None:
        self._stop_requested = False

    def install(self) -> None:
        """Register handlers for Docker stop and Ctrl+C."""
        signal.signal(signal.SIGTERM, self._handle_signal)
        signal.signal(signal.SIGINT, self._handle_signal)

    def _handle_signal(self, signum, frame) -> None:
        """Record the shutdown request without acquiring a lock."""
        self.request_stop()

    def request_stop(self) -> None:
        """Request a cooperative shutdown."""
        self._stop_requested = True

    def is_requested(self) -> bool:
        """Return whether shutdown has been requested."""
        return self._stop_requested

    def wait(self, timeout: float) -> bool:
        """Wait until shutdown is requested or the timeout expires."""
        deadline = time.monotonic() + timeout

        while not self.is_requested():
            remaining = deadline - time.monotonic()

            if remaining <= 0:
                break

            time.sleep(min(remaining, 0.1))

        return self.is_requested()
