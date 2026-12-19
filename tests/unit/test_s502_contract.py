import importlib.util
import json
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
import unittest

path = Path(__file__).resolve().parents[2] / "tools/simulation/s502_contract.py"
spec = importlib.util.spec_from_file_location("s502_contract", path)
contract = importlib.util.module_from_spec(spec)
spec.loader.exec_module(contract)


class CdcContractTests(unittest.TestCase):
    def setUp(self):
        self.expected = {
            "e1": (b"7", "ORDER_CREATED", {
                "event_id": "e1", "event_seq": 1, "amount": Decimal("20.10"), "driver_id": None,
                "legacy_order": False,
            })
        }

    def record(self, **overrides):
        fields = dict(
            key=b"7", value=b'{"event_id":"e1","event_seq":1,"amount":20.1,"driver_id":null,"legacy_order":false}',
            headers=[("id", b"e1"), ("type", b"ORDER_CREATED")], timestamp=10, partition=0, offset=0,
        )
        fields.update(overrides)
        return SimpleNamespace(**fields)

    def test_canonical_object_and_headers(self):
        self.assertEqual(contract.check_records([self.record()], self.expected, cdc=True), {"e1": 1})

    def test_double_escaped_json(self):
        with self.assertRaises(RuntimeError):
            contract.parse_payload(json.dumps('{"event_id":"e1"}').encode())

    def test_null_must_not_be_omitted(self):
        self.assertFalse(contract.same_json({"x": None}, {}))

    def test_boolean_not_integer(self):
        self.assertFalse(contract.same_json(False, 0))

    def test_number_not_string(self):
        self.assertFalse(contract.same_json(Decimal("20.1"), "20.1"))

    def test_key_mismatch(self):
        with self.assertRaises(RuntimeError):
            contract.check_records([self.record(key=b"8")], self.expected, cdc=True)

    def test_missing_header(self):
        with self.assertRaises(RuntimeError):
            contract.check_records([self.record(headers=[])], self.expected, cdc=True)

    def test_duplicate_record(self):
        with self.assertRaises(RuntimeError):
            contract.check_records([self.record(), self.record(offset=1)], self.expected, cdc=True)

    def test_same_key_partition_and_sequence(self):
        second = dict(self.expected["e1"][2], event_id="e2", event_seq=2)
        expected = {**self.expected, "e2": (b"7", "ORDER_STATUS_CHANGED", second)}
        next_record = self.record(
            value=b'{"event_id":"e2","event_seq":2,"amount":20.1,"driver_id":null,"legacy_order":false}',
            headers=[("id", b"e2"), ("type", b"ORDER_STATUS_CHANGED")], offset=1,
        )
        self.assertEqual(len(contract.check_records([next_record, self.record()], expected, cdc=True)), 2)
        next_record.offset = -1
        with self.assertRaises(RuntimeError):
            contract.check_records([next_record, self.record()], expected, cdc=True)
