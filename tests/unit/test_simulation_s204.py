from datetime import datetime, timedelta, timezone
import importlib.util
from pathlib import Path
import sys
from unittest.mock import MagicMock
import json

import pytest

ROOT = Path(__file__).resolve().parents[2]
for folder in ('tools/simulation','services/gps-simulator/src','services/order-simulator/src'):
    sys.path.insert(0,str(ROOT/folder))
from historical import plan_orders, gps_batches, parse_utc
from fault_injector import Record, replay_plan, publish_replay, read_snapshot
from validation import validate_gps_event
from gps_quality import is_impossible_jump
from cleaning import clean_gps_event

START = datetime(2026,1,1,tzinfo=timezone.utc)
END = START + timedelta(days=2)


def test_order_plans_reproducible_and_varied():
    args = (START,END,300,[1,2,3],[1,2,3],[5,6,7])
    plans = list(plan_orders('42',*args))
    assert plans == list(plan_orders('42',*args))
    assert plans != list(plan_orders('43',*args))
    allowed = {'CREATED':{'ASSIGNED','CANCELLED'},'ASSIGNED':{'PICKED_UP','CANCELLED'},
               'PICKED_UP':{'IN_TRANSIT','CANCELLED'},'IN_TRANSIT':{'DELIVERED','CANCELLED'}}
    categories = set()
    for plan in plans:
        status,at = 'CREATED',plan.created
        assert START <= at < END and plan.amount >= 0 and plan.promised <= END
        for new,when in plan.transitions:
            assert new in allowed[status] and at < when <= END
            status,at = new,when
        if status == 'CANCELLED':
            assert plan.reason
            categories.add('cancelled')
        else:
            assert status == 'DELIVERED' and plan.reason is None
            categories.add('late' if at > plan.promised else 'on_time')
    assert categories == {'cancelled','late','on_time'}


@pytest.mark.parametrize('count,period', [(0,2), (1,0), (1,1)])
def test_invalid_period_or_count(count,period):
    with pytest.raises(ValueError):
        list(plan_orders('42',START,START+timedelta(hours=period),count,[1],[1],[5]))


def test_gps_history_reproducible_plausible_and_bounded():
    args = ('42',START,END,3600,0,[5,6,7])
    batches = list(gps_batches(*args))
    assert batches == list(gps_batches(*args))
    assert len(batches) == 48 and all(len(b) == 3 for b in batches)
    previous = {}
    ids = set()
    for batch in batches:
        for raw in batch:
            assert raw['event_id'] not in ids
            ids.add(raw['event_id'])
            assert START <= parse_utc(raw['event_time']) < END
            clean = clean_gps_event(dict(raw,produced_at=(END+timedelta(seconds=1)).isoformat()))
            assert validate_gps_event(dict(raw,produced_at=(END+timedelta(seconds=1)).isoformat()))[0]
            driver = raw['driver_id']
            assert not is_impossible_jump(clean,previous.get(driver))
            previous[driver] = (clean['latitude'],clean['longitude'],clean['recorded_at'],clean['gps_accuracy_m'])


@pytest.mark.parametrize('mode,expected',[('duplicate',[1,1,2,2,3,3]),('delay',[2,3,1]),('reorder',[3,2,1])])
def test_replay_bytes_key_ack_and_order(mode,expected):
    records = [Record(b'10',json.dumps({'event_id':str(i),'event_seq':i}).encode(),2,i) for i in (1,2,3)]
    planned = replay_plan(records,mode)
    assert [r.offset for r in planned] == expected
    producer,sleep = MagicMock(),MagicMock()
    producer.send.return_value.get.return_value.offset = 99
    assert publish_replay(producer,records,mode,2,sleep) == [99]*len(expected)
    for call,r in zip(producer.send.call_args_list,planned):
        assert call.args == ('orders-events',)
        assert call.kwargs == {'key':r.key,'value':r.value,'partition':2}
    assert producer.send.return_value.get.call_count == len(expected)
    assert sleep.call_count == int(mode == 'delay')


def test_replay_ack_failure_stops():
    records = [Record(b'10',b'{}',0,i) for i in (1,2)]
    producer = MagicMock()
    producer.send.return_value.get.side_effect = TimeoutError('no ack')
    with pytest.raises(TimeoutError):
        publish_replay(producer,records,'duplicate')
    assert producer.send.call_count == 1


def test_snapshot_ignores_appended_records_and_deduplicates():
    from types import SimpleNamespace
    p = 'partition'
    consumer = MagicMock()
    consumer.end_offsets.return_value = {p:4}
    consumer.beginning_offsets.return_value = {p:0}
    consumer.position.side_effect = [0,5]
    def record(offset,seq):
        return SimpleNamespace(offset=offset,partition=0,key=b'10',value=json.dumps(
            dict(order_id=10,schema_version=2,event_id=str(seq),event_seq=seq)).encode())
    consumer.poll.return_value = {p:[record(0,1),record(1,2),record(2,1),record(3,3),record(4,4)]}
    assert [r.offset for r in read_snapshot(consumer,[p],10,5)] == [0,1,3]
    consumer.commit.assert_not_called()


def test_wait_for_observation_prevents_future_publication():
    spec = importlib.util.spec_from_file_location('s204_gps_main',ROOT/'services/gps-simulator/src/main.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    shutdown = MagicMock()
    shutdown.is_requested.return_value = False
    shutdown.wait.return_value = False
    now = MagicMock(side_effect=[START-timedelta(milliseconds=10),START])
    assert module.wait_for_observation({'event_time':START.isoformat()},shutdown,now)
    shutdown.wait.assert_called_once_with(.01)


def test_fault_injector_cli_uses_supported_consumer_options(monkeypatch):
    from types import ModuleType
    import fault_injector

    consumer, producer = MagicMock(), MagicMock()
    consumer.partitions_for_topic.return_value = {0}
    records = [Record(b'10', json.dumps({'event_id': str(i)}).encode(), 0, i)
               for i in (1, 2)]
    scan = MagicMock(return_value=records)
    monkeypatch.setattr(fault_injector, 'read_snapshot', scan)
    monkeypatch.setenv('KAFKA_BOOTSTRAP_SERVERS', 'test-broker:9092')

    # Match the consumer options proven by the acceptance baseline.
    # A strict signature catches accidental unsupported kwargs at CLI startup.
    def create_consumer(*, bootstrap_servers, group_id, enable_auto_commit):
        assert bootstrap_servers == 'test-broker:9092'
        assert group_id is None and enable_auto_commit is False
        return consumer

    kafka = ModuleType('kafka')
    kafka.KafkaConsumer = create_consumer
    kafka.KafkaProducer = MagicMock(return_value=producer)
    kafka.TopicPartition = lambda topic, partition: (topic, partition)
    monkeypatch.setitem(sys.modules, 'kafka', kafka)
    producer.send.return_value.get.return_value.offset = 99

    fault_injector.main(['--apply', '--order-id', '10', '--mode', 'duplicate'])

    scan.assert_called_once_with(consumer, [('orders-events', 0)], 10, 5)
    consumer.commit.assert_not_called()
    consumer.close.assert_called_once_with()
    from delivery_shared.kafka_producer import idempotent_producer_options
    kafka.KafkaProducer.assert_called_once_with(
        bootstrap_servers="test-broker:9092", **idempotent_producer_options()
    )
    assert producer.send.call_count == 4
    assert producer.send.return_value.get.call_count == 4
    producer.close.assert_called_once_with(timeout=10)
