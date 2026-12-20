"""Local tests for GPS job selection and failure guards (no ClickHouse)."""
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import Mock
import pytest

from delivery_shared.gps_marts import rebuild_recent, rebuild_late_days, rebuild_all

NOW = datetime(2026, 12, 20, 15, 30, tzinfo=timezone.utc)


def client_with(*rows):
    client = Mock()
    client.query.side_effect = [SimpleNamespace(result_rows=x) for x in rows]
    return client


def test_rolling_only_publishes_recent_and_uses_history_before_filter():
    client = client_with([(100,)], [(2, 2, 0)], [(date(2026, 12, 20),)], [(2,)])
    assert rebuild_recent(client, NOW).rows_written == 2
    sql = client.command.call_args_list[1].args[0]
    assert "raw.gps_events FINAL" in sql
    assert "lagInFrame" in sql and "previous_max_time" in sql
    assert "2026-12-19 15:30:00.000" in sql
    assert "WHERE h.event_time >=" in sql
    assert client.command.call_args_list[-1].args[0].startswith("INSERT INTO marts.fact_gps")


def test_daily_without_dirty_days_does_not_publish():
    client = client_with([(0,)], [(3, 3, 0)], [])
    result = rebuild_late_days(client, NOW)
    assert result.rows_written == 0 and result.days == ()
    assert client.command.call_count == 2


def test_daily_rewrites_complete_days_and_checks_source_and_flags():
    days = [(date(2026, 12, 16),), (date(2026, 12, 17),)]
    client = client_with([(2,)], [(8, 8, 0)], days, [(5,)])
    result = rebuild_late_days(client, NOW)
    assert result.rows_written == 5 and result.days == tuple(x[0] for x in days)
    dirty = client.query.call_args_list[2].args[0]
    assert "source_ingest_version !=" in dirty and "dq_flag !=" in dirty
    publish = client.command.call_args_list[-1].args[0]
    assert "toDate('2026-12-16')" in publish and "toDate('2026-12-17')" in publish


@pytest.mark.parametrize("summary", [(2, 1, 0), (2, 2, 1)])
def test_invalid_stage_never_published(summary):
    client = client_with([(0,)], [summary])
    with pytest.raises(RuntimeError):
        rebuild_all(client, NOW)
    assert client.command.call_count == 2


def test_full_rebuild_timezone_and_cutoff():
    client = client_with([(0,)], [(0, 0, 0)], [], [(0,)])
    local = NOW.astimezone(timezone(timedelta(hours=1)))
    assert rebuild_all(client, local).rows_written == 0
    sql = client.command.call_args_list[1].args[0]
    assert "2026-12-20 15:30:00.000" in sql
    assert "WHERE h.event_time >=" not in sql
    with pytest.raises(ValueError):
        rebuild_all(client, NOW.replace(tzinfo=None))
