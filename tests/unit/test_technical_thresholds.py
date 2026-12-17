from datetime import datetime, timedelta, timezone
import unittest
from unittest.mock import MagicMock
import json

from delivery_shared.technical_thresholds import Thresholds, sustained, alert

NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)


def row(i, seconds, value, status="OK"):
    return i, NOW + timedelta(seconds=seconds), value, {"status": status}


class TestThresholds(unittest.TestCase):
    def test_lag_requires_full_five_minutes(self):
        samples = [row(i, -300 + i * 60, 1001) for i in range(6)]
        self.assertIsNone(sustained(samples[1:], NOW, 300, 120, lambda v: v > 1000))
        self.assertEqual(sustained(samples, NOW, 300, 120, lambda v: v > 1000),
                         (samples[-1], 300))

    def test_normal_or_unavailable_breaks_duration(self):
        for value, status in ((None, "UNAVAILABLE"), (1000, "OK"), (2000, "UNAVAILABLE")):
            samples = [row(i, -300 + i * 60, 2000) for i in range(6)]
            samples[2] = row(2, -180, value, status)
            self.assertIsNone(sustained(samples, NOW, 300, 120, lambda v: v > 1000))

    def test_missing_and_stale_samples_are_not_evidence(self):
        samples = [row(1, -420, 2000), row(2, -300, 2000), row(3, 0, 2000)]
        self.assertIsNone(sustained(samples, NOW, 300, 120, lambda v: v > 1000))
        stale = [row(i, -480+i*60, 2000) for i in range(6)]
        self.assertIsNone(sustained(stale, NOW, 300, 120, lambda v: v > 1000))

    def test_cdc_down_and_profile_absent(self):
        samples = [row(i, -120+i*60, 0) for i in range(3)]
        self.assertEqual(sustained(samples, NOW, 120, 120, lambda v: v == 0)[1], 120)
        samples[-1] = row(2, 0, None, "UNAVAILABLE")
        self.assertIsNone(sustained(samples, NOW, 120, 120, lambda v: v == 0))

    def test_alert_idempotent_for_same_source(self):
        cur = MagicMock()
        cur.fetchone.return_value = (1,)
        alert(cur, "JOB_FAILED_TWICE", "example", row(1, 0, 1), 2, NOW, observed=2)
        cur.execute.assert_called_once()
        cur.fetchone.return_value = None
        with self.assertLogs("delivery_shared.technical_thresholds", "ERROR"):
            alert(cur, "JOB_FAILED_TWICE", "example", row(1, 0, 1), 2, NOW, observed=2)
        params = cur.execute.call_args.args[1]
        self.assertEqual(params[0:2], ("technical_alert", 2))
        self.assertEqual(params[3], "ALERT")
        self.assertEqual(json.loads(params[2])["source_metric_id"], 1)

    def test_validation(self):
        for bad in (0, -1, True, 1.5):
            with self.assertRaises(ValueError):
                Thresholds(lag_limit=bad)
