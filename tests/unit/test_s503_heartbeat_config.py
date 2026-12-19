"""Keep heartbeat technical traffic separate from business routing."""
import json
from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parents[2]
CONFIG = json.loads((ROOT / "infrastructure/cdc/orders-test-connector.json").read_text())


class TestHeartbeatConfig(unittest.TestCase):
    def test_capture_scope_and_interval(self):
        self.assertEqual(set(CONFIG["table.include.list"].split(",")),
                         {"public.outbox_events", "technical.cdc_heartbeat"})
        self.assertEqual(CONFIG["publication.autocreate.mode"], "disabled")
        self.assertEqual(CONFIG["snapshot.mode"], "no_data")
        self.assertEqual(CONFIG["slot.drop.on.stop"], "false")
        self.assertEqual(CONFIG["heartbeat.interval.ms"], "5000")
        self.assertEqual(CONFIG["message.prefix.exclude.list"], ".*")

    def test_only_technical_table_modified_by_action(self):
        self.assertEqual(CONFIG["heartbeat.action.query"],
                         "WITH cleared AS (DELETE FROM technical.cdc_heartbeat) "
                         "INSERT INTO technical.cdc_heartbeat(beat_at) VALUES (clock_timestamp())")

    def test_business_predicate_excludes_both_technical_topics(self):
        predicate = CONFIG["predicates.isOutbox.pattern"]
        self.assertIsNotNone(re.fullmatch(predicate, "fleet-orders-cdc-test.public.outbox_events"))
        for topic in ("__debezium-heartbeat.fleet-orders-cdc-test",
                      "fleet-orders-cdc-test.technical.cdc_heartbeat"):
            self.assertIsNone(re.fullmatch(predicate, topic))
        self.assertEqual(CONFIG["transforms.outbox.route.topic.replacement"], "orders-events-cdc-test")
