"""Tests of overlap, keyset pagination, mapping and failure recovery."""
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock
from uuid import UUID

from delivery_shared.sync_raw import ALERTS, METRICS, SyncSettings, SyncResult, sync_stream

NOW = datetime(2026, 12, 18, 12, tzinfo=timezone.utc)


def metric(identity, at=NOW, value=None):
    return (identity, "consumer_lag", at, value, {"consumer_group": "analytics"}, "INFO")


class SyncTests(TestCase):
    def cursor(self, pages):
        cur = Mock()
        cur.fetchone.return_value = (NOW,)
        cur.fetchall.side_effect = pages
        return cur

    def client(self, at=None, version=0):
        cli = Mock()
        cli.query.return_value = SimpleNamespace(result_rows=[(at, version)])
        return cli

    def test_defaults_and_bounds(self):
        self.assertEqual(SyncSettings.from_env({}), SyncSettings(5, 1000))
        self.assertEqual(SyncSettings.from_env({"SYNC_OVERLAP_MINUTES": "7",
                                               "SYNC_BATCH_MAX_ROWS": "1"}),
                         SyncSettings(7, 1))
        for overlap, batch in [(0, 1), (True, 1), (5, 0), (5, 100001), (5, True)]:
            with self.subTest(overlap=overlap, batch=batch), self.assertRaises(ValueError):
                SyncSettings(overlap, batch)

    def test_initial_full_load_and_empty(self):
        cur, cli = self.cursor([[]]), self.client()
        self.assertEqual(sync_stream(cur, cli, METRICS), SyncResult(0, 0))
        sql, args = cur.execute.call_args.args
        self.assertNotIn("measured_at >= %s", sql)
        self.assertEqual(args, (NOW, 1000))
        cli.insert.assert_not_called()

    def test_overlap_uses_timestamp_not_max_id(self):
        cur, cli = self.cursor([[metric(100)]]), self.client(NOW.replace(tzinfo=None), 101)
        self.assertEqual(sync_stream(cur, cli, METRICS), SyncResult(1, 1))
        sql, args = cur.execute.call_args.args
        self.assertIn("measured_at >= %s", sql)
        self.assertNotIn("metric_id >", sql)
        self.assertEqual(args, (NOW, NOW - timedelta(minutes=5), 1000))
        row = cli.insert.call_args.args[1][0]
        self.assertEqual(row[:4], (100, "consumer_lag", NOW, None))
        self.assertEqual(row[4], '{"consumer_group":"analytics"}')
        self.assertGreater(row[-1], 101)
        self.assertEqual(cli.insert.call_args.kwargs["settings"], {"async_insert": 0})

    def test_ties_and_microseconds_and_strict_versions(self):
        at = NOW - timedelta(microseconds=123)
        a, b, c = metric(1, at), metric(2, at), metric(3, at)
        cur, cli = self.cursor([[a, b], [c]]), self.client(NOW, 2**63)
        self.assertEqual(sync_stream(cur, cli, METRICS, SyncSettings(5, 2)), SyncResult(3, 2))
        sql, args = cur.execute.call_args.args
        self.assertIn("(measured_at,metric_id) > (%s,%s)", sql)
        self.assertEqual(args[-3:], (at, 2, 2))
        stamps = [r[-1] for call in cli.insert.call_args_list for r in call.args[1]]
        self.assertEqual(stamps, [2**63 + 1, 2**63 + 2, 2**63 + 3])

    def test_alert_mapping_join_and_nullable_order(self):
        uid = "00000000-0000-4000-8000-000000000001"
        row = (uid, 123, "ANOMALOUS_SPEED", 1, None, "ACTIVE", NOW, "test")
        cur, cli = self.cursor([[row]]), self.client()
        sync_stream(cur, cli, ALERTS)
        sql, _ = cur.execute.call_args.args
        self.assertIn("JOIN alerts a USING(alert_id)", sql)
        self.assertEqual(cli.insert.call_args.args[1][0][:-1], (UUID(uid), *row[1:]))

    def test_failed_insert_stops_pagination(self):
        cur, cli = self.cursor([[metric(1)], [metric(2)]]), self.client()
        cli.insert.side_effect = OSError("unavailable")
        with self.assertRaises(OSError):
            sync_stream(cur, cli, METRICS, SyncSettings(5, 1))
        self.assertEqual(cur.fetchall.call_count, 1)
        # Retrying asks ClickHouse for its current durable cursor again.
        cli.insert.side_effect = None
        cur = self.cursor([[metric(1)]])
        self.assertEqual(sync_stream(cur, cli, METRICS), SyncResult(1, 1))
        self.assertEqual(cli.query.call_count, 2)

    def test_naive_source_timestamp_fails_closed(self):
        cur, cli = self.cursor([[metric(1, NOW.replace(tzinfo=None))]]), self.client()
        with self.assertRaises(ValueError):
            sync_stream(cur, cli, METRICS)
        cli.insert.assert_not_called()
