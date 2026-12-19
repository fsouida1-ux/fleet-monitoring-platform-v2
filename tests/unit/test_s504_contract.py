import json
from pathlib import Path
from types import SimpleNamespace
import sys
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tools/simulation"))
from s504_contract import classify_records, require_publishers, copies


class TestCutoverContract(unittest.TestCase):
    def setUp(self):
        self.payload = {"event_id": "e1", "event_type": "ORDER_CREATED", "event_seq": 1}
        self.expected = {"e1": (b"1", "ORDER_CREATED", self.payload)}

    def record(self, cdc=False, **overrides):
        data = {"key": b"1", "partition": 0, "value": json.dumps(self.payload).encode(),
                "headers": [("id", b"e1"), ("type", b"ORDER_CREATED")] if cdc else []}
        data.update(overrides)
        return SimpleNamespace(**data)

    def test_real_overlap_accepts_identical_copies(self):
        counts = classify_records([self.record(), self.record(cdc=True)], self.expected)
        require_publishers(counts, self.expected, legacy=True, cdc=True)
        self.assertEqual(copies(counts), 2)

    def test_overlap_requires_cdc_proof(self):
        counts = classify_records([self.record(), self.record()], self.expected)
        with self.assertRaises(RuntimeError):
            require_publishers(counts, self.expected, legacy=True, cdc=True)

    def test_cdc_only_excludes_legacy(self):
        counts = classify_records([self.record(cdc=True)], self.expected)
        require_publishers(counts, self.expected, legacy=False, cdc=True)
        with self.assertRaises(RuntimeError):
            require_publishers(counts, self.expected, legacy=True)

    def test_partial_header_not_classified_as_legacy(self):
        with self.assertRaises(RuntimeError):
            classify_records([self.record(headers=[("id", b"e1")])], self.expected)

    def test_conflicting_duplicate_fails(self):
        with self.assertRaises(RuntimeError):
            classify_records([self.record(), self.record(cdc=True, key=b"2")], self.expected)

    def test_missing_identity_fails(self):
        with self.assertRaises(RuntimeError):
            classify_records([], self.expected)
        self.assertEqual(classify_records([], self.expected, complete=False), {})

    def test_partition_inconsistency_fails(self):
        with self.assertRaises(RuntimeError):
            classify_records([self.record(), self.record(cdc=True, partition=1)], self.expected)

    def test_production_configuration_is_independent(self):
        test = json.loads((ROOT / "infrastructure/cdc/orders-test-connector.json").read_text())
        prod = json.loads((ROOT / "infrastructure/cdc/orders-prod-connector.json").read_text())
        self.assertEqual(prod["slot.name"], "fleet_outbox")
        self.assertNotEqual(prod["name"], test["name"])
        self.assertNotEqual(prod["topic.prefix"], test["topic.prefix"])
        self.assertNotEqual(prod["slot.name"], test["slot.name"])
        self.assertEqual(prod["transforms.outbox.route.topic.replacement"], "orders-events")
        import re
        self.assertTrue(re.fullmatch(prod["predicates.isOutbox.pattern"],
                                     "fleet-orders-cdc-prod.public.outbox_events"))
        self.assertFalse(re.fullmatch(prod["predicates.isOutbox.pattern"],
                                      "fleet-orders-cdc-prod.technical.cdc_heartbeat"))
        self.assertEqual(prod["database.password"], test["database.password"])
        self.assertEqual(prod["snapshot.mode"], "no_data")
        self.assertEqual(prod["slot.drop.on.stop"], "false")
