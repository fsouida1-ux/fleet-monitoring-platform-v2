"""Test-only deterministic crash barriers. Never imported by the normal consumer."""
import json
import os
from threading import Event

MODES = ("before_write", "after_write", "observe")


def install_probe(core, mode, event_id, emit, block, *, topic="gps-events", partition=0):
    if mode not in MODES or not event_id or topic not in ("gps-events", "orders-events") or partition not in (0, 1, 2):
        raise ValueError("Invalid crash probe configuration")
    original_work = core.RecordWorker.__call__
    original_commit = core.commit_record

    def matches(message):
        if message.topic != topic or message.partition != partition:
            return False
        return json.loads(message.value)["event_id"] == event_id

    def marker(label, message):
        emit(f"{label} mode={mode} event_id={event_id} offset={message.offset}")

    def work(worker, message, cancelled):
        if matches(message):
            if mode == "before_write":
                marker("S306_BARRIER", message)
                block()
            elif mode == "observe":
                marker("S306_REPLAY", message)
        return original_work(worker, message, cancelled)

    def commit(consumer, message):
        if mode == "after_write" and matches(message):
            marker("S306_BARRIER", message)
            block()
        return original_commit(consumer, message)

    core.RecordWorker.__call__ = work
    core.commit_record = commit


def main():
    if ((os.environ.get("POSTGRES_DB") != "fleet_s306"
             and not (os.environ.get("POSTGRES_DB") == "fleet_s505"
                      and os.environ.get("S505_ISOLATED") == "1"))
            or os.environ.get("KAFKA_BOOTSTRAP_SERVERS") != "kafka:19092"
            or os.environ.get("S306_ISOLATED") != "1"):
        raise RuntimeError("Crash probe requires isolated test project")
    import consumer as core

    def blocked():
        Event().wait()  # Docker SIGKILL is the only intended exit.

    install_probe(core, os.environ["S306_MODE"], os.environ["S306_EVENT_ID"],
                  lambda line: print(line, flush=True), blocked,
                  topic=os.environ.get("S306_TOPIC", "gps-events"),
                  partition=int(os.environ.get("S306_PARTITION", "0")))
    core.main()


if __name__ == "__main__":
    main()
