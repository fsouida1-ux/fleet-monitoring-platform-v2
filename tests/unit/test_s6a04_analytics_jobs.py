from datetime import datetime, timezone
from threading import Event, Thread
from unittest.mock import MagicMock, patch

import pytest

from delivery_shared.analytics_jobs import (AnalyticsIntervals, build_jobs, full_gps_job,
                                           GPS_WRITER_LOCK)
from delivery_shared.analytics_quality import CHECKS, COVERAGE, _in_scope
from delivery_shared.gps_marts import GPSResult
from delivery_shared.scheduler import LOCK_NAMESPACE
from delivery_shared.sync_raw import SyncSettings
from delivery_shared.technical_thresholds import Thresholds

MOD = "delivery_shared.analytics_jobs"


def jobs(factory):
    return {job.name: job for job in build_jobs(factory, "broker:19092",
            AnalyticsIntervals(), SyncSettings(7,5), Thresholds(), 60)}


def test_intervals_default_and_override():
    interval = AnalyticsIntervals.from_env({})
    assert (interval.marts, interval.gps_late, interval.reconciliation) == (300,86400,900)
    env = {"ANALYTICS_GPS_LATE_INTERVAL_SECONDS":"8", "ANALYTICS_RECONCILIATION_INTERVAL_SECONDS":"9"}
    assert AnalyticsIntervals.from_env(env).gps_late == 8
    assert AnalyticsIntervals.from_env(env).reconciliation == 9
    with pytest.raises(ValueError):
        AnalyticsIntervals.from_env({"ANALYTICS_GPS_LATE_INTERVAL_SECONDS":"0"})


def test_quality_scope_partitions_all_existing_checks():
    for name in (*CHECKS,*COVERAGE):
        assert sum(_in_scope(name, scope) for scope in ("delivery","alert","gps","date")) == 1
        assert _in_scope(name, None)
    with pytest.raises(ValueError):
        _in_scope("gps_invalid","wrong")


@patch(MOD+".measure_freshness")
@patch(MOD+".check_quality")
@patch(MOD+".rebuild_mart")
def test_mart_quality_after_success(rebuild, quality, freshness):
    factory = MagicMock()
    cur = MagicMock()
    steps = MagicMock()
    steps.attach_mock(rebuild,"rebuild")
    steps.attach_mock(quality,"quality")
    steps.attach_mock(freshness,"freshness")
    jobs(factory)["analytics_deliveries_mart"].action(cur)
    assert [c[0] for c in steps.mock_calls][:3] == ["rebuild","quality","freshness"]
    assert quality.call_args.kwargs == {"scope":"delivery"}
    assert freshness.call_args.kwargs == {"streams":("orders",)}
    factory.return_value.close.assert_called_once()
    rebuild.side_effect = RuntimeError("destination down")
    quality.reset_mock()
    with pytest.raises(RuntimeError):
        jobs(factory)["analytics_deliveries_mart"].action(cur)
    quality.assert_not_called()


@patch(MOD+".measure_freshness")
@patch(MOD+".check_quality")
@patch(MOD+".rebuild_all")
@patch(MOD+".rebuild_late_days")
@patch(MOD+".rebuild_recent")
def test_all_gps_modes_share_pg_writer_key(recent,daily,full,quality,freshness):
    factory = MagicMock()
    cur = MagicMock()
    for mock, mode in ((recent,"rolling"),(daily,"daily"),(full,"full")):
        mock.return_value = GPSResult(1,(),mode)
    specs = jobs(factory)
    for job in (specs["analytics_gps_mart"], specs["analytics_gps_late_days"], full_gps_job(factory)):
        cur.reset_mock()
        job.action(cur)
        cur.execute.assert_called_once_with("SELECT pg_advisory_xact_lock(%s,%s)",
                                            (LOCK_NAMESPACE,GPS_WRITER_LOCK))
    assert quality.call_count == freshness.call_count == 3
    assert factory.return_value.close.call_count == 3


@patch(MOD+".gps_publication")
def test_rolling_and_daily_serialized_within_scheduler(publication):
    entered, release, second_attempt, second_entered = Event(),Event(),Event(),Event()
    factory = MagicMock()
    cur1,cur2 = MagicMock(),MagicMock()
    def run(cur, client, rebuild):
        if cur is cur1:
            entered.set()
            assert release.wait(3)
        else:
            second_entered.set()
    publication.side_effect = run
    specs = jobs(factory)
    def daily():
        second_attempt.set()
        specs["analytics_gps_late_days"].action(cur2)
    a=Thread(target=specs["analytics_gps_mart"].action,args=(cur1,))
    b=Thread(target=daily)
    a.start()
    try:
        assert entered.wait(2)
        b.start()
        assert second_attempt.wait(2)
        assert not second_entered.wait(0.1)
    finally:
        release.set()
        a.join(3)
        b.join(3)
    assert second_entered.is_set()


@patch(MOD+".reconcile")
def test_reconciliation_interval_and_watermark(reconcile):
    factory = MagicMock()
    cur = MagicMock()
    job = jobs(factory)["analytics_reconciliation"]
    assert job.interval_seconds == 900
    job.action(cur)
    reconcile.assert_called_once_with(cur,factory.return_value,mart_interval=300)
    factory.return_value.close.assert_called_once()
