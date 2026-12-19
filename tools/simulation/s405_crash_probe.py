"""Test-only barriers around the real analytics batch worker."""
import json
import os
from threading import Event


def install_probe(core, mode, event_id, emit, block):
    if mode not in ("before_write", "after_write", "observe") or not event_id:
        raise ValueError("Invalid crash probe configuration")
    original = core.BatchWorker.__call__

    def work(worker, batch, cancelled):
        targets = [r.source for r in batch.records
                   if json.loads(r.source.value)["event_id"] == event_id]
        if not targets:
            return original(worker, batch, cancelled)
        if len(targets) != 1:
            raise RuntimeError("Ambiguous crash target")
        source = targets[0]
        detail = f"event_id={event_id} offset={source.offset}"
        if mode == "before_write":
            emit(f"S405_BARRIER mode={mode} {detail}")
            block()
        elif mode == "observe":
            emit(f"S405_REPLAY {detail}")
        result = original(worker, batch, cancelled)
        if result.rejected or result.written != len(batch.records):
            raise RuntimeError("Crash target was not durably inserted")
        if mode == "after_write":
            # The future cannot complete while blocked, so the poll thread
            # cannot call commit_batch for this source partition.
            emit(f"S405_BARRIER mode={mode} {detail}")
            block()
        elif mode == "observe":
            emit(f"S405_REPLAY_WRITTEN {detail}")
        return result

    core.BatchWorker.__call__ = work


def main():
    if (os.getenv("S405_ISOLATED") != "1"
            or (os.getenv("POSTGRES_DB") != "fleet_s405"
                and not (os.getenv("POSTGRES_DB") == "fleet_s505"
                         and os.getenv("S505_ISOLATED") == "1"))
            or os.getenv("CLICKHOUSE_HOST") != "clickhouse"
            or os.getenv("KAFKA_BOOTSTRAP_SERVERS") != "kafka:19092"):
        raise RuntimeError("Isolated project required")
    import analytics_consumer as core
    install_probe(core, os.environ["S405_MODE"], os.environ["S405_EVENT_ID"],
                  lambda line: print(line, flush=True), lambda: Event().wait())
    core.main()


if __name__ == "__main__":
    main()
