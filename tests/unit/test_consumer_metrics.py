import json
import unittest
from threading import Event, Thread
from unittest.mock import MagicMock

from delivery_shared.consumer_metrics import ConsumerMetrics, notify_counter


class TestConsumerMetrics(unittest.TestCase):
    def setUp(self):
        self.conn = MagicMock()
        self.cur = self.conn.cursor.return_value.__enter__.return_value
        self.connect = MagicMock(return_value=self.conn)
        self.metrics = ConsumerMetrics(self.connect, "ops", 30)

    def test_empty_flush_avoids_connection(self):
        self.assertTrue(self.metrics.flush())
        self.connect.assert_not_called()

    def test_delta_batch_and_no_double_flush(self):
        for _ in range(3):
            self.metrics.observe("messages_read", "gps-events")
        self.metrics.observe("messages_written", "gps-events")
        self.assertTrue(self.metrics.flush())
        calls = [c.args[1] for c in self.cur.execute.call_args_list]
        self.assertEqual([(p[0], p[1]) for p in calls],
                         [("messages_read", 3), ("messages_written", 1)])
        tags = json.loads(calls[0][2])
        self.assertEqual((tags["kind"], tags["consumer_group"], tags["topic"]),
                         ("delta", "ops", "gps-events"))
        self.assertIn("window_start", tags)
        self.conn.commit.assert_called_once_with()
        self.assertTrue(self.metrics.flush())
        self.connect.assert_called_once_with()

    def test_failed_batch_dropped_next_batch_recovers(self):
        self.conn.commit.side_effect = [RuntimeError("ambiguous commit"), None]
        self.metrics.observe("messages_written", "gps-events")
        with self.assertLogs("delivery_shared.consumer_metrics", "ERROR"):
            self.assertFalse(self.metrics.flush())
        self.conn.rollback.assert_called_once_with()
        self.metrics.observe("messages_written", "gps-events")
        self.assertTrue(self.metrics.flush())
        self.assertEqual(self.cur.execute.call_args.args[1][1], 1)
        self.assertEqual(self.conn.close.call_count, 2)

    def test_connection_failure_isolated(self):
        self.connect.side_effect = ConnectionError()
        self.metrics.observe("messages_read", "gps-events")
        with self.assertLogs("delivery_shared.consumer_metrics", "ERROR"):
            self.assertFalse(self.metrics.flush())
        self.assertTrue(self.metrics.flush())

    def test_io_does_not_hold_counter_lock(self):
        entered, release, counted = Event(), Event(), Event()

        def connect():
            entered.set()
            if not release.wait(5):
                raise TimeoutError()
            return self.conn

        self.metrics.connect = connect
        self.metrics.observe("messages_read", "gps-events")
        writer = Thread(target=self.metrics.flush)
        writer.start()
        producer = None
        try:
            self.assertTrue(entered.wait(2))
            def observe():
                self.metrics.observe("messages_read", "gps-events")
                counted.set()
            producer = Thread(target=observe)
            producer.start()
            self.assertTrue(counted.wait(2))
        finally:
            release.set()
            writer.join(5)
            if producer:
                producer.join(5)
        self.assertTrue(self.metrics.flush())
        self.assertEqual([c.args[1][1] for c in self.cur.execute.call_args_list], [1, 1])

    def test_observer_failure_does_not_propagate(self):
        observer = MagicMock(side_effect=RuntimeError())
        with self.assertLogs("delivery_shared.consumer_metrics", "WARNING"):
            notify_counter(observer, "messages_written", "gps-events")

    def test_close_flushes_remaining_delta(self):
        self.metrics.start()
        self.metrics.observe("messages_read", "gps-events")
        self.metrics.close()
        self.conn.commit.assert_called_once_with()


if __name__ == "__main__":
    unittest.main()
