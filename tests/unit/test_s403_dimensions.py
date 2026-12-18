"""Pure dimension planning and calendar generation tests."""
from datetime import date
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock

from delivery_shared.sync_dimensions import (
    DRIVER, MERCHANT, ZONE, date_rows, plan_dimension, reload_dimension, reload_dates,
)


class DimensionTests(TestCase):
    def test_full_snapshot_unknown_and_nullable_attributes(self):
        self.assertEqual(plan_dimension(DRIVER, [(1, "Fahd", "AVAILABLE", None)], [], 10),
                         [(0, "UNKNOWN_DRIVER", None, None, 0, 10),
                          (1, "Fahd", "AVAILABLE", None, 0, 10)])

    def test_each_dimension_has_reserved_unknown_key(self):
        for spec, name in ((DRIVER, "UNKNOWN_DRIVER"), (MERCHANT, "UNKNOWN_MERCHANT"),
                           (ZONE, "UNKNOWN_ZONE")):
            with self.subTest(table=spec.table):
                row, = plan_dimension(spec, [], [], 5)
                self.assertEqual(row[:2], (0, name))
                self.assertEqual(row[-2:], (0, 5))

    def test_tombstone_keeps_old_attributes_and_does_not_repeat(self):
        before = [(1, "Old A", 0, 10), (2, "Old B", 0, 10), (3, "Gone", 1, 10)]
        self.assertEqual(plan_dimension(MERCHANT, [(1, "New A")], before, 11),
                         [(0, "UNKNOWN_MERCHANT", 0, 11), (1, "New A", 0, 11),
                          (2, "Old B", 1, 11)])

    def test_reappearance_restores_live_version(self):
        rows = plan_dimension(ZONE, [(3, "Centre")], [(3, "Old", 1, 8)], 9)
        self.assertEqual(rows[-1], (3, "Centre", 0, 9))

    def test_reject_duplicate_or_reserved_identity(self):
        for rows in [[(0, "x")], [(-1, "x")], [(1, "x"), (1, "y")]]:
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                plan_dimension(ZONE, rows, [], 1)

    def test_reload_reads_FINAL_uses_version_above_previous(self):
        cur, ch = Mock(), Mock()
        cur.fetchall.return_value = [(4, "Updated")]
        ch.query.return_value = SimpleNamespace(result_rows=[(4, "Old", 0, 2**63)])
        self.assertEqual(reload_dimension(cur, ch, MERCHANT), 2)
        self.assertIn("FINAL", ch.query.call_args.args[0])
        self.assertEqual(ch.insert.call_args.args[1][-1], (4, "Updated", 0, 2**63 + 1))

    def test_failed_source_does_not_publish_tombstones(self):
        cur, ch = Mock(), Mock()
        cur.fetchall.side_effect = OSError("source unavailable")
        with self.assertRaises(OSError):
            reload_dimension(cur, ch, ZONE)
        ch.insert.assert_not_called()

    def test_date_leap_year_and_existing_day(self):
        start, end = date(2024, 2, 28), date(2024, 3, 1)
        rows = list(date_rows(start, end, {start}))
        self.assertEqual(rows, [(date(2024, 2, 29), 2024, 2, 29, 4),
                                (date(2024, 3, 1), 2024, 3, 1, 5)])

    def test_calendar_extends_to_old_data_and_second_run_is_noop(self):
        ch = Mock()
        old = date(2024, 12, 31)
        responses = [
            SimpleNamespace(result_rows=[(old, old) + (None, None)*4]),
            SimpleNamespace(result_rows=[(None, None)]),
            SimpleNamespace(result_rows=[(None, None)]),
            SimpleNamespace(result_rows=[]),
        ]
        ch.query.side_effect = responses
        count = reload_dates(ch, date(2025, 5, 1))
        rows = [row for call in ch.insert.call_args_list for row in call.args[1]]
        self.assertEqual(rows[0][0], old)
        self.assertEqual(rows[-1][0], date(2026, 12, 31))
        self.assertEqual(count, len(set(r[0] for r in rows)))
        ch.reset_mock()
        ch.query.side_effect = responses[:3] + [SimpleNamespace(result_rows=[(r[0],) for r in rows])]
        self.assertEqual(reload_dates(ch, date(2025, 5, 1)), 0)
        ch.insert.assert_not_called()
