"""Publication sequencing and failed staging guard without external services."""
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock

from delivery_shared.publish_marts import ALERTS, DELIVERIES, MartValidationError, rebuild_mart


class MartTests(TestCase):
    def client(self, summary=(3, 3, 0)):
        ch = Mock()
        ch.query.return_value = SimpleNamespace(result_rows=[summary])
        return ch

    def test_deliveries_prefers_sequence_and_deduplicates_raw(self):
        self.assertIn("FROM raw.order_events FINAL", DELIVERIES.select_sql)
        self.assertIn("ORDER BY isNotNull(event_seq) DESC, event_seq DESC", DELIVERIES.select_sql)
        self.assertIn("EVENT_TIME_FALLBACK", DELIVERIES.select_sql)
        self.assertIn("PARTITION BY order_id", DELIVERIES.select_sql)

    def test_alerts_use_episode_group_and_nullable_end(self):
        self.assertIn("GROUP BY alert_id", ALERTS.select_sql)
        self.assertIn("FROM raw.alert_events FINAL", ALERTS.select_sql)
        self.assertIn("isNull(started_at)", ALERTS.invalid)

    def test_success_validates_before_exchange(self):
        ch = self.client()
        self.assertEqual(rebuild_mart(ch, DELIVERIES), 3)
        operations = [c.args[0] for c in ch.mock_calls]
        self.assertTrue(operations[0].startswith("TRUNCATE TABLE marts_staging."))
        self.assertTrue(operations[1].startswith("INSERT INTO marts_staging."))
        self.assertIn("uniqExact(order_id)", operations[2])
        self.assertEqual(operations[3], "EXCHANGE TABLES marts.fact_deliveries AND marts_staging.fact_deliveries")

    def test_failure_guard_for_invalid_or_duplicate(self):
        for summary in ((3, 2, 0), (3, 3, 1)):
            with self.subTest(summary=summary):
                ch = self.client(summary)
                with self.assertRaises(MartValidationError):
                    rebuild_mart(ch, ALERTS)
                self.assertEqual(ch.command.call_count, 2)
                self.assertFalse(any("EXCHANGE" in c.args[0] for c in ch.command.call_args_list))

    def test_failed_build_does_not_exchange(self):
        ch = self.client()
        ch.command.side_effect = [None, RuntimeError("insert failed")]
        with self.assertRaises(RuntimeError):
            rebuild_mart(ch, DELIVERIES)
        ch.query.assert_not_called()

    def test_no_blind_exchange_retry(self):
        ch = self.client()
        ch.command.side_effect = [None, None, TimeoutError("ambiguous ACK")]
        with self.assertRaises(TimeoutError):
            rebuild_mart(ch, ALERTS)
        self.assertEqual(ch.command.call_count, 3)

    def test_empty_source_is_a_valid_empty_generation(self):
        ch = self.client((0, 0, 0))
        self.assertEqual(rebuild_mart(ch, ALERTS), 0)
        self.assertIn("EXCHANGE TABLES", ch.command.call_args.args[0])
