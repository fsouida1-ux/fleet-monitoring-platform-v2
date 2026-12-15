"""S3.01: verify shared settings, GPS serializers and probe reconciliation."""

import importlib.util
from pathlib import Path
import sys
from types import ModuleType
import unittest
from unittest.mock import MagicMock, patch

from delivery_shared.kafka_producer import idempotent_producer_options

ROOT = Path(__file__).resolve().parents[2]


def load_module(name, relative_path):
    spec = importlib.util.spec_from_file_location(name, ROOT / relative_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class TestKafkaProducerOptions(unittest.TestCase):
    def test_exact_qualified_options_are_independent(self):
        expected = {
            "acks": "all",
            "enable_idempotence": True,
            "retries": 3,
            "retry_backoff_ms": 100,
            "max_in_flight_requests_per_connection": 5,
            "max_block_ms": 10000,
            "request_timeout_ms": 10000,
        }
        options = idempotent_producer_options()
        self.assertEqual(options, expected)
        options["acks"] = 1
        self.assertEqual(idempotent_producer_options(), expected)

    def test_gps_builder_enables_idempotence_and_preserves_strict_json(self):
        publisher = load_module("s301_gps_publisher", "services/gps-simulator/src/publisher.py")
        kafka = ModuleType("kafka")
        kafka.KafkaProducer = MagicMock()
        with patch.dict(sys.modules, {"kafka": kafka}):
            with patch.dict("os.environ", {"KAFKA_BOOTSTRAP_SERVERS": "test-broker:9092"}):
                self.assertIs(publisher.build_kafka_producer(), kafka.KafkaProducer.return_value)
        options = kafka.KafkaProducer.call_args.kwargs
        self.assertEqual(options["bootstrap_servers"], "test-broker:9092")
        self.assertEqual({k: options[k] for k in idempotent_producer_options()},
                         idempotent_producer_options())
        self.assertEqual(options["key_serializer"](42), b"42")
        self.assertEqual(options["value_serializer"]({"event_id": "same"}), b'{"event_id": "same"}')
        with self.assertRaises(ValueError):
            options["value_serializer"]({"speed_kmh": float("nan")})

    def test_no_silent_fallback_when_idempotence_rejected(self):
        publisher = load_module("s301_gps_fail", "services/gps-simulator/src/publisher.py")
        kafka = ModuleType("kafka")
        kafka.KafkaProducer = MagicMock(side_effect=ValueError("idempotence rejected"))
        with patch.dict(sys.modules, {"kafka": kafka}):
            with patch.dict("os.environ", {"KAFKA_BOOTSTRAP_SERVERS": "test-broker:9092"}):
                with self.assertRaisesRegex(ValueError, "idempotence rejected"):
                    publisher.build_kafka_producer()
        kafka.KafkaProducer.assert_called_once()

    def test_probe_accepts_replay_and_rejects_wrong_order_or_count(self):
        probe = load_module("s301_probe", "tools/simulation/kafka_qualification.py")
        expected = {b"k": [b"a", b"b", b"b"]}
        probe.check_records(expected, {b"k": [(1, 0, b"a"), (1, 1, b"b"), (1, 2, b"b")]})
        for observed in (
            {b"k": [(1, 0, b"a"), (1, 1, b"b")]},
            {b"k": [(1, 0, b"a"), (2, 1, b"b"), (1, 2, b"b")]},
            {b"k": [(1, 1, b"a"), (1, 0, b"b"), (1, 2, b"b")]},
            {b"k": [(1, 0, b"b"), (1, 1, b"a"), (1, 2, b"b")]},
        ):
            with self.subTest(observed=observed), self.assertRaises(RuntimeError):
                probe.check_records(expected, observed)
