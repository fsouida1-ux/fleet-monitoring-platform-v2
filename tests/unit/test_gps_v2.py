from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock
from uuid import uuid4, UUID
import sys

import pytest
from validation import validate_gps_event
from cleaning import clean_gps_event
from gps_quality import is_impossible_jump

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'services/gps-simulator/src'))
from generator import GPSGenerator
from publisher import publish_event

START = datetime(2026, 1, 1, tzinfo=timezone.utc)


def event(**changes):
    result = dict(event_id=str(uuid4()), event_type='GPS_UPDATE', schema_version=2,
                  driver_id=1, latitude=33.5, longitude=-7.5, speed_kmh=130,
                  gps_accuracy_m=8, event_time=START.isoformat(),
                  produced_at=(START + timedelta(seconds=2)).isoformat())
    result.update(changes)
    return result


def test_contract_and_cleaning():
    raw = event()
    assert validate_gps_event(raw) == (True, None)
    clean = clean_gps_event(raw)
    assert clean['recorded_at'] == START and clean['speed'] == 130.0
    assert clean['gps_accuracy_m'] == 8.0 and clean['schema_version'] == 2
    assert 'received_at' not in raw


@pytest.mark.parametrize('key,value', [
    ('schema_version', True), ('schema_version', 3), ('schema_version', 1),
    ('event_id', 'old-id'), ('event_type', 'OTHER'), ('driver_id', True),
    ('latitude', 91), ('longitude', -181), ('speed_kmh', -1), ('speed_kmh', 251),
    ('speed_kmh', float('nan')), ('speed_kmh', float('inf')), ('gps_accuracy_m', -1),
    ('gps_accuracy_m', float('inf')), ('gps_accuracy_m', True), ('gps_accuracy_m', 10**400),
    ('event_time', '2026-01-01T00:00:00'), ('produced_at', '2025-01-01T00:00:00Z'),
    ('received_at', None), ('timestamp', START.isoformat()),
])
def test_invalid_v2(key, value):
    assert not validate_gps_event(event(**{key: value}))[0]


@pytest.mark.parametrize('key', ['schema_version', 'event_id', 'event_type', 'driver_id',
                                'latitude', 'longitude', 'speed_kmh', 'gps_accuracy_m',
                                'event_time', 'produced_at'])
def test_missing_fields(key):
    raw = event()
    del raw[key]
    assert not validate_gps_event(raw)[0]


def test_generator_deterministic_and_faults():
    a = GPSGenerator('42', START, 1, 1)
    b = GPSGenerator('42', START, 1, 1)
    events = []
    seen = set()
    faults = set()
    for tick in range(60):
        batch = a.next_batch()
        assert batch == b.next_batch()
        for row in batch:
            assert UUID(row['event_id']).version == 5
            if row['event_id'] in seen:
                faults.add('duplicate')
            seen.add(row['event_id'])
            if datetime.fromisoformat(row['event_time']) < START + timedelta(seconds=tick):
                faults.add('late')
            if 33.9 < row['latitude'] <= 90:
                faults.add('jump')
            if row['speed_kmh'] > 130:
                faults.add('speed')
            if row['speed_kmh'] < 0:
                faults.add('invalid')
            if row['latitude'] > 90:
                faults.add('coordinates')
            if row['driver_id'] > 2_000_000_000:
                faults.add('unknown_driver')
            if row['schema_version'] == 999:
                faults.add('unknown_schema')
            events.append(row)
    assert faults == {'duplicate','late','jump','speed','invalid','coordinates','unknown_driver','unknown_schema'}
    assert len(events) > 100
    assert GPSGenerator('42', START + timedelta(seconds=1)).next_batch()[0]['event_id'] != events[0]['event_id']


def test_plausibility_accuracy_and_late():
    previous = (33.5, -7.5, START, 8)
    assert not is_impossible_jump(clean_gps_event(event()), previous)
    assert is_impossible_jump(clean_gps_event(event(latitude=34.0)), previous)
    late = clean_gps_event(event(event_time=(START-timedelta(seconds=2)).isoformat(), latitude=33.5001))
    assert not is_impossible_jump(late, previous)
    # Same timestamp, approximately 11m displacement: tolerated by 16m combined accuracy.
    assert not is_impossible_jump(clean_gps_event(event(latitude=33.5001)), previous)
    assert is_impossible_jump(clean_gps_event(event(latitude=33.5001, gps_accuracy_m=0)), (33.5, -7.5, START, 0))


def test_publisher_retries_same_payload_and_waits_ack():
    producer = MagicMock()
    producer.send.return_value.get.side_effect = [TimeoutError(), None, None]
    sleep = MagicMock()
    raw = GPSGenerator('42', START).next_batch()[0]
    result = publish_event(producer, raw, sleep=sleep)
    assert producer.send.call_count == 2
    assert producer.send.call_args_list[0] == producer.send.call_args_list[1]
    assert producer.send.call_args.kwargs['key'] == raw['driver_id']
    assert result['event_id'] == raw['event_id'] and 'produced_at' in result
    assert 'produced_at' not in raw
    sleep.assert_called_once_with(1)
    assert publish_event(producer, result, attempts=1, sleep=sleep) == result


def test_publisher_terminal_failure_is_not_swallowed():
    producer = MagicMock()
    producer.send.return_value.get.side_effect = TimeoutError('no ack')
    sleep = MagicMock()
    with pytest.raises(TimeoutError, match='no ack'):
        publish_event(producer, GPSGenerator('42', START).next_batch()[0], sleep=sleep)
    assert producer.send.call_count == 3
    assert [c.args[0] for c in sleep.call_args_list] == [1, 2]
