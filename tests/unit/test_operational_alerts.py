import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock
from uuid import UUID

from delivery_shared.alerts import (
    apply_gps_alerts, episode_id, inactivity_reference, scan_driver_alerts,
)

NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)


class TestOperationalAlerts(unittest.TestCase):
    def test_stable_identity(self):
        identity = episode_id('ANOMALOUS_SPEED', 42, 'evt-1')
        self.assertEqual(UUID(identity).version, 5)
        self.assertEqual(identity, episode_id('ANOMALOUS_SPEED', 42, 'evt-1'))
        self.assertNotEqual(identity, episode_id('ANOMALOUS_SPEED', 42, 'evt-2'))
        self.assertNotEqual(identity, episode_id('DRIVER_INACTIVE', 42, 'evt-1'))

    def test_reference(self):
        assigned = NOW - timedelta(minutes=3)
        self.assertEqual(inactivity_reference(assigned, None), assigned)
        self.assertEqual(inactivity_reference(assigned, NOW), NOW)
        self.assertEqual(inactivity_reference(assigned, NOW-timedelta(minutes=8)), assigned)
        self.assertIsNone(inactivity_reference(None, NOW))

    def test_high_speed_opens_episode_and_state(self):
        cur = MagicMock()
        cur.fetchone.side_effect = [None, None, ('episode',)]
        apply_gps_alerts(cur, 42, 'evt-1', 160, NOW)
        statements = [call.args[0] for call in cur.execute.call_args_list]
        self.assertTrue(any('INSERT INTO alerts(' in sql for sql in statements))
        self.assertTrue(any('INSERT INTO alert_state_changes' in sql for sql in statements))

    def test_existing_speed_episode_updates_not_opens(self):
        cur = MagicMock()
        cur.fetchone.side_effect = [None, ('episode', NOW)]
        apply_gps_alerts(cur, 42, 'evt-2', 160, NOW)
        statements = [call.args[0] for call in cur.execute.call_args_list]
        self.assertTrue(any('evidence_count=evidence_count+1' in sql for sql in statements))
        self.assertFalse(any('INSERT INTO' in sql for sql in statements))

    def test_two_normal_positions_resolve(self):
        cur = MagicMock()
        cur.fetchone.side_effect = [None, ('episode', NOW), (2,), (NOW,)]
        apply_gps_alerts(cur, 42, 'evt-2', 130, NOW)
        self.assertEqual(cur.execute.call_args.args[1],
                         ('episode', 'RESOLVED', NOW, 'TWO_NORMAL_POSITIONS'))

    def test_inactivity_strict_boundary(self):
        cur = MagicMock()
        cur.fetchall.return_value = [(42,)]
        cur.fetchone.side_effect = [(NOW-timedelta(minutes=5),), None, None, None]
        scan_driver_alerts(cur, NOW)
        self.assertFalse(any('INSERT INTO' in call.args[0] for call in cur.execute.call_args_list))
