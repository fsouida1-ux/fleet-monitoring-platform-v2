"""No Docker required: validate test fixture and the precise probe boundaries."""
import importlib.util
from pathlib import Path
from types import SimpleNamespace
import unittest
from uuid import UUID

ROOT = Path(__file__).resolve().parents[2]


def load(name, relative):
    spec = importlib.util.spec_from_file_location(name, ROOT / relative)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


probe = load("s306_crash_probe", "tools/simulation/crash_probe.py")
data = load("s306_crash_data", "tools/simulation/crash_dataset.py")


class BarrierReached(Exception):
    pass


class CrashProbeTests(unittest.TestCase):
    def setup_probe(self, mode, **kwargs):
        calls = []

        class Worker:
            def __call__(self, message, cancelled):
                calls.append("write")

        def commit(consumer, message):
            calls.append("commit")

        def block():
            raise BarrierReached()

        def emit(line):
            calls.append(line.split()[0])

        core = SimpleNamespace(RecordWorker=Worker, commit_record=commit)
        probe.install_probe(core, mode, data.event_id(0), emit, block, **kwargs)
        return core, calls

    def message(self, index=0, partition=0, topic="gps-events"):
        return SimpleNamespace(topic=topic, partition=partition, offset=index,
                               value=data.value(index))

    def test_before_write(self):
        core, calls = self.setup_probe("before_write")
        with self.assertRaises(BarrierReached):
            core.RecordWorker()(self.message(), None)
        self.assertEqual(calls, ["S306_BARRIER"])

    def test_after_write(self):
        core, calls = self.setup_probe("after_write")
        core.RecordWorker()(self.message(), None)
        with self.assertRaises(BarrierReached):
            core.commit_record(None, self.message())
        self.assertEqual(calls, ["write", "S306_BARRIER"])

    def test_replay_passes_through(self):
        core, calls = self.setup_probe("observe")
        core.RecordWorker()(self.message(), None)
        core.commit_record(None, self.message())
        self.assertEqual(calls, ["S306_REPLAY", "write", "commit"])

    def test_non_target_is_untouched(self):
        for mode in probe.MODES:
            for message in (self.message(1), self.message(partition=1),
                            self.message(topic="orders-events")):
                with self.subTest(mode=mode, message=message):
                    core, calls = self.setup_probe(mode)
                    core.RecordWorker()(message, None)
                    core.commit_record(None, message)
                    self.assertEqual(calls, ["write", "commit"])

    def test_order_partition_barrier(self):
        core, calls = self.setup_probe("before_write", topic="orders-events", partition=2)
        core.RecordWorker()(self.message(topic="orders-events", partition=0), None)
        with self.assertRaises(BarrierReached):
            core.RecordWorker()(self.message(topic="orders-events", partition=2), None)
        self.assertEqual(calls, ["write", "S306_BARRIER"])

    def test_dataset(self):
        ids = [data.event_id(i) for i in range(data.TOTAL)]
        self.assertEqual(len(set(ids)), 1000)
        self.assertTrue(all(str(UUID(eid)) == eid for eid in ids))
        self.assertEqual(data.value(10), data.value(10))
        self.assertLess(data.event(0)["event_time"], data.event(999)["event_time"])
        with self.assertRaises(ValueError):
            data.event(1000)


if __name__ == "__main__":
    unittest.main()
