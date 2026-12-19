import json
import unittest
from unittest.mock import MagicMock, patch
from urllib.error import HTTPError, URLError

from delivery_shared.cdc_monitoring import CdcSettings, sample_connector, sample_slot, collect_cdc


class TestCdcMonitoring(unittest.TestCase):
    def setUp(self):
        self.settings = CdcSettings(enabled=True)
        self.opener = MagicMock()
        self.cur = MagicMock()

    def response(self, state, tasks):
        self.opener.return_value.__enter__.return_value.read.return_value = json.dumps({
            "connector": {"state": state}, "tasks": [{"state": t} for t in tasks]
        }).encode()

    def test_connector_and_task_running(self):
        self.response("RUNNING", ["RUNNING"])
        self.assertEqual(sample_connector(self.settings, self.opener)[0], 1)
        self.opener.assert_called_once_with(
            "http://kafka-connect:8083/connectors/fleet-orders-cdc-test/status", timeout=5)

    def test_failed_or_missing_task(self):
        for tasks in (["FAILED"], [], ["PAUSED"]):
            self.response("RUNNING", tasks)
            self.assertEqual(sample_connector(self.settings, self.opener)[0], 0)

    def test_api_unreachable(self):
        self.opener.side_effect = URLError("private details")
        value, tags = sample_connector(self.settings, self.opener)
        self.assertEqual(value, 0)
        self.assertEqual(tags["reason"], "CONNECT_API_UNREACHABLE")
        self.assertNotIn("private", str(tags))

    def test_http_status(self):
        for code, expected in ((404, 0), (503, 0), (401, None)):
            self.opener.side_effect = HTTPError("http://localhost", code, "secret", {}, None)
            self.assertEqual(sample_connector(self.settings, self.opener)[0], expected)

    def test_invalid_payload(self):
        for raw in (b"null", b"{}", b"{", b'{"connector":{"state":"UNKNOWN"},"tasks":[]}'):
            self.opener.return_value.__enter__.return_value.read.return_value = raw
            self.assertIsNone(sample_connector(self.settings, self.opener)[0])

    def test_slot_position_and_activity(self):
        self.cur.fetchone.return_value = (False, "0/10", "0/08", "0/20", 16, 24)
        values, tags = sample_slot(self.cur, "test")
        self.assertEqual(values, (0, 16, 24))
        self.assertEqual(tags["restart_lsn"], "0/08")
        self.assertEqual(self.cur.execute.call_args.args[1], ("test",))

    def test_slot_missing_or_uninitialized(self):
        self.cur.fetchone.return_value = None
        self.assertEqual(sample_slot(self.cur, "test")[0], (None, None, None))
        self.cur.fetchone.return_value = (True, None, None, "0/20", None, -1)
        self.assertEqual(sample_slot(self.cur, "test")[0], (1, None, None))

    def test_disabled_skips_external_calls(self):
        collect_cdc(self.cur, CdcSettings(), self.opener)
        self.opener.assert_not_called()
        self.assertEqual(self.cur.execute.call_count, 4)
        for call in self.cur.execute.call_args_list:
            self.assertIsNone(call.args[1][1])
            self.assertEqual(json.loads(call.args[1][2])["status"], "UNAVAILABLE")

    def test_slot_sample_independent_of_connect_failure(self):
        self.opener.side_effect = URLError("offline")
        self.cur.fetchone.return_value = (False, "0/10", "0/08", "0/20", 16, 24)
        with patch("delivery_shared.cdc_monitoring.emit_metric") as emit:
            collect_cdc(self.cur, self.settings, self.opener)
        self.assertEqual([c.args[2] for c in emit.call_args_list], [0, 0, 16, 24])

    def test_strict_enabled_and_no_url_credentials(self):
        with patch.dict("os.environ", {"CDC_MONITORING_ENABLED": "typo"}):
            with self.assertRaises(ValueError):
                CdcSettings.from_env()
        with self.assertRaises(ValueError):
            CdcSettings(url="http://user:secret@kafka-connect:8083")
