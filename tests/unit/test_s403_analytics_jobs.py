import unittest
from unittest.mock import MagicMock, patch

from delivery_shared.analytics_jobs import ANALYTICS_JOBS, AnalyticsIntervals, build_jobs
from delivery_shared.monitoring_jobs import ANALYTICS_GROUP
from delivery_shared.sync_raw import ALERTS, METRICS, SyncSettings
from delivery_shared.sync_dimensions import DIMENSIONS
from delivery_shared.publish_marts import DELIVERIES
from delivery_shared.technical_thresholds import Thresholds


class TestAnalyticsJobs(unittest.TestCase):
    def setUp(self):
        self.factory = MagicMock()
        self.client = self.factory.return_value
        self.cur = MagicMock()
        self.settings = SyncSettings(7, 5)
        self.thresholds = Thresholds(lag_interval=10)
        self.jobs = build_jobs(self.factory, "broker:19092", AnalyticsIntervals(2, 3, 4),
                               self.settings, self.thresholds, 12)

    def test_intervals(self):
        self.assertEqual(AnalyticsIntervals.from_env({}), AnalyticsIntervals())
        self.assertEqual(AnalyticsIntervals.from_env({"ANALYTICS_MARTS_INTERVAL_SECONDS": "80"}).marts, 80)
        with self.assertRaises(ValueError):
            AnalyticsIntervals.from_env({"ANALYTICS_SYNC_INTERVAL_SECONDS": "0"})
        self.assertEqual(tuple(j.name for j in self.jobs), ANALYTICS_JOBS)
        self.assertEqual([j.interval_seconds for j in self.jobs], [2, 2, 3, 4, 4, 10, 12, 4, 86400, 900])

    @patch("delivery_shared.analytics_jobs.sync_stream")
    def test_raw_independent(self, sync):
        self.jobs[0].action(self.cur)
        self.jobs[1].action(self.cur)
        self.assertEqual([c.args for c in sync.call_args_list],
                         [(self.cur, self.client, ALERTS, self.settings),
                          (self.cur, self.client, METRICS, self.settings)])
        self.assertEqual(self.factory.call_count, 2)
        self.assertEqual(self.client.close.call_count, 2)

    @patch("delivery_shared.analytics_jobs.check_quality")
    @patch("delivery_shared.analytics_jobs.reload_dates")
    @patch("delivery_shared.analytics_jobs.reload_dimension")
    def test_dimensions(self, reload, dates, quality):
        self.jobs[2].action(self.cur)
        self.assertEqual([c.args for c in reload.call_args_list],
                         [(self.cur, self.client, spec) for spec in DIMENSIONS])
        dates.assert_called_once_with(self.client)
        self.assertEqual(quality.call_args.kwargs["scope"], "date")
        self.client.close.assert_called_once()

    @patch("delivery_shared.analytics_jobs.rebuild_mart")
    def test_failed_mart_closes_client_and_propagates(self, rebuild):
        rebuild.side_effect = RuntimeError("test")
        with self.assertRaises(RuntimeError):
            self.jobs[3].action(self.cur)
        rebuild.assert_called_once_with(self.client, DELIVERIES)
        self.client.close.assert_called_once()

    @patch("delivery_shared.analytics_jobs.collect_lag")
    @patch("delivery_shared.analytics_jobs.evaluate_lag")
    @patch("delivery_shared.analytics_jobs.evaluate_job_failures")
    def test_analytics_only_monitoring(self, failures, evaluate, lag):
        self.jobs[5].action(self.cur)
        self.jobs[6].action(self.cur)
        lag.assert_called_once_with(self.cur, "broker:19092", ANALYTICS_GROUP)
        self.assertEqual(evaluate.call_args.args[3], ANALYTICS_GROUP)
        self.assertEqual(failures.call_args.args[2], ANALYTICS_JOBS)
        self.factory.assert_not_called()
