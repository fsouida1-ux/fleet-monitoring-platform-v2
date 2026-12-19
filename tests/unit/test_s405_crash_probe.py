"""Validate barriers without Kafka, PostgreSQL or ClickHouse."""
import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace
import unittest

path = Path(__file__).resolve().parents[2] / "tools/simulation/s405_crash_probe.py"
spec = importlib.util.spec_from_file_location("s405_crash_probe", path)
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)


class Barrier(Exception):
    pass


class CrashProbeTests(unittest.TestCase):
    def run_probe(self, mode, eid="target", rejected=0):
        calls = []

        class Worker:
            def __call__(self, batch, cancelled):
                calls.append("write")
                return SimpleNamespace(written=1-rejected, rejected=rejected)

        def block():
            raise Barrier()

        core = SimpleNamespace(BatchWorker=Worker)
        probe.install_probe(core, mode, "target", lambda line: calls.append(line.split()[0]), block)
        record = SimpleNamespace(source=SimpleNamespace(value=json.dumps({"event_id": eid}).encode(), offset=4))
        batch = SimpleNamespace(records=[record])
        return lambda: core.BatchWorker()(batch, None), calls

    def test_before_write(self):
        work, calls = self.run_probe("before_write")
        with self.assertRaises(Barrier):
            work()
        self.assertEqual(calls, ["S405_BARRIER"])

    def test_after_write(self):
        work, calls = self.run_probe("after_write")
        with self.assertRaises(Barrier):
            work()
        self.assertEqual(calls, ["write", "S405_BARRIER"])

    def test_replay_returns_real_outcome(self):
        work, calls = self.run_probe("observe")
        self.assertEqual(work().written, 1)
        self.assertEqual(calls, ["S405_REPLAY", "write", "S405_REPLAY_WRITTEN"])

    def test_non_target_unchanged(self):
        work, calls = self.run_probe("before_write", eid="other")
        self.assertEqual(work().written, 1)
        self.assertEqual(calls, ["write"])

    def test_rejection_cannot_be_durable_marker(self):
        work, calls = self.run_probe("after_write", rejected=1)
        with self.assertRaises(RuntimeError):
            work()
        self.assertEqual(calls, ["write"])


if __name__ == "__main__":
    unittest.main()
