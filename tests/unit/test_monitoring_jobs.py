import json
from collections import namedtuple
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock

from delivery_shared.monitoring_jobs import (
    partition_lag, sample_lag, record_lag, collect_cdc_unavailable, OPS_GROUP,
)

TP = namedtuple("TP","topic partition")


class TestMonitoringJobs(unittest.TestCase):
    def test_bounds(self):
        for args,expected in [
            ((0,10,3),(7,"OK")),
            ((5,10,None),(5,"UNCOMMITTED_EARLIEST")),
            ((5,10,-1),(5,"UNCOMMITTED_EARLIEST")),
            ((5,10,2),(5,"OFFSET_EXPIRED")),
            ((10,10,10),(0,"OK")),
            ((0,10,11),(None,"UNAVAILABLE")),
            ((None,10,3),(None,"UNAVAILABLE")),
        ]:
            with self.subTest(args=args):
                self.assertEqual(partition_lag(*args),expected)

    def test_admin_uses_all_partitions_including_uncommitted(self):
        admin = MagicMock()
        admin.describe_topics.return_value = [
            {"name":"gps-events","partitions":[{"partition_index":0},{"partition_index":1}]},
            {"name":"orders-events","partitions":[{"partition_index":0}]},
        ]
        gps0,gps1,orders = TP("gps-events",0),TP("gps-events",1),TP("orders-events",0)
        partitions = [gps0,gps1,orders]
        admin.list_group_offsets.return_value = {OPS_GROUP:{gps0:SimpleNamespace(offset=7)}}
        admin.list_partition_offsets.side_effect = [
            {p:SimpleNamespace(offset=2) for p in partitions},
            {p:SimpleNamespace(offset=10) for p in partitions},
        ]
        rows = sample_lag(admin,TP)
        self.assertEqual([value for value,_ in rows],[3,8,8])
        admin.list_group_offsets.assert_called_once_with({OPS_GROUP:partitions})
        self.assertEqual(admin.list_partition_offsets.call_args_list[0].args[0],dict.fromkeys(partitions,-2))
        self.assertEqual(admin.list_partition_offsets.call_args_list[1].args[0],dict.fromkeys(partitions,-1))
        self.assertEqual(rows[1][1]["status"],"UNCOMMITTED_EARLIEST")

    def test_metadata_missing_topic_does_not_return_false_zero(self):
        admin = MagicMock()
        admin.describe_topics.return_value = [{"name":"gps-events","partitions":[{"partition_index":0}]}]
        with self.assertRaises(RuntimeError):
            sample_lag(admin,TP)
        admin.list_group_offsets.assert_not_called()

    def test_aggregate_unavailable_if_partition_missing(self):
        cur = MagicMock()
        record_lag(cur,[(2,{"status":"OK"}),(None,{"status":"UNAVAILABLE"})])
        args = cur.execute.call_args.args[1]
        self.assertEqual(args[0],"consumer_lag")
        self.assertIsNone(args[1])
        self.assertEqual(json.loads(args[2])["status"],"UNAVAILABLE")

    def test_aggregate_counts_provisional_offsets(self):
        cur = MagicMock()
        record_lag(cur,[(2,{"status":"OK"}),(3,{"status":"UNCOMMITTED_EARLIEST"})])
        args = cur.execute.call_args.args[1]
        self.assertEqual(args[1],5)
        self.assertEqual(json.loads(args[2])["uncommitted_partitions"],1)

    def test_cdc_not_deployed(self):
        cur = MagicMock()
        collect_cdc_unavailable(cur)
        self.assertEqual(cur.execute.call_count,3)
        for call in cur.execute.call_args_list:
            args = call.args[1]
            self.assertIsNone(args[1])
            self.assertEqual(json.loads(args[2])["status"],"UNAVAILABLE")
