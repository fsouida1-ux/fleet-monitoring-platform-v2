import signal

import pytest

from delivery_shared.shutdown import ShutdownController


def test_shutdown_is_not_requested_initially():
    shutdown = ShutdownController()

    assert shutdown.is_requested() is False


def test_request_stop_sets_shutdown_flag():
    shutdown = ShutdownController()

    shutdown.request_stop()

    assert shutdown.is_requested() is True


def test_repeated_shutdown_requests_are_safe():
    shutdown = ShutdownController()

    shutdown.request_stop()
    shutdown.request_stop()

    assert shutdown.is_requested() is True


def test_shutdown_instances_are_independent():
    first = ShutdownController()
    second = ShutdownController()

    first.request_stop()

    assert first.is_requested() is True
    assert second.is_requested() is False


def test_wait_returns_false_without_shutdown():
    shutdown = ShutdownController()

    assert shutdown.wait(timeout=0) is False


def test_wait_returns_true_after_shutdown():
    shutdown = ShutdownController()

    shutdown.request_stop()

    assert shutdown.wait(timeout=0) is True


def test_install_registers_signal_handlers(monkeypatch):
    handlers = {}

    def fake_signal(signum, handler):
        handlers[signum] = handler

    monkeypatch.setattr(signal, "signal", fake_signal)

    shutdown = ShutdownController()
    shutdown.install()

    assert set(handlers) == {
        signal.SIGTERM,
        signal.SIGINT,
    }

    assert callable(handlers[signal.SIGTERM])
    assert callable(handlers[signal.SIGINT])


@pytest.mark.parametrize(
    "signum",
    [signal.SIGTERM, signal.SIGINT],
)
def test_signal_requests_shutdown(monkeypatch, signum):
    handlers = {}

    def fake_signal(registered_signal, handler):
        handlers[registered_signal] = handler

    monkeypatch.setattr(signal, "signal", fake_signal)

    shutdown = ShutdownController()
    shutdown.install()

    handlers[signum](signum, None)

    assert shutdown.is_requested() is True
def test_shutdown_during_wait(monkeypatch):
    shutdown = ShutdownController()
    sleep_calls = []

    def fake_sleep(seconds):
        sleep_calls.append(seconds)
        shutdown.request_stop()

    monkeypatch.setattr("time.sleep", fake_sleep)

    assert shutdown.wait(timeout=30) is True
    assert len(sleep_calls) == 1
    assert 0 < sleep_calls[0] <= 0.1
