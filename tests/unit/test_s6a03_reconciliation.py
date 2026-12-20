from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from delivery_shared.reconciliation import gps_diff, order_diff, watermark, utc_ms


NOW = datetime(2026, 12, 20, 15, 0, 0, 123456, tzinfo=timezone.utc)


def test_watermark_floor_and_shared_cutoff():
    result = watermark(NOW, {"orders":NOW-timedelta(seconds=10),"gps":NOW})
    assert result.seconds == 900
    assert result.cutoff == utc_ms(NOW)-timedelta(seconds=900)
    assert result.unavailable == ()


def test_watermark_observed_delay_duration_and_unavailable():
    result = watermark(NOW, {"orders":NOW-timedelta(seconds=1000),"gps":None},
                       mart_interval=300, job_duration=5.1)
    assert result.seconds == 1306
    assert result.unavailable == ("gps",)
    with pytest.raises(ValueError):
        watermark(NOW.replace(tzinfo=None), {})
    with pytest.raises(ValueError):
        watermark(NOW, {}, job_duration=-1)


def test_orders_exact_amount_status_and_identity():
    pg = [(1, 1, "CREATED", Decimal("10.01"), "MAD"),
          (2, 2, "CANCELLED", Decimal("20.09"), "MAD")]
    result = order_diff(pg, pg)
    assert result["pg_gross"] == Decimal("30.10")
    assert result["pg_net"] == Decimal("10.01")
    assert result["missing"] == result["extra"] == result["different"] == 0
    # Equal count and totals, but one identity silently replaced.
    ch = [pg[0], (3, *pg[1][1:])]
    result = order_diff(pg, ch)
    assert result["pg_gross"] == result["ch_gross"]
    assert result["missing"] == result["extra"] == 1
    assert order_diff(pg, [pg[0], (2, 3, *pg[1][2:])])["different"] == 1
    assert order_diff(pg, pg+[pg[0]])["duplicates"] == 1


def test_gps_stable_identity_and_legacy():
    result = gps_diff(["ok","jump",None], ["jump","ok"])
    assert result == {"pg_count":2,"ch_count":2,"missing":0,"extra":0,
                      "duplicates":0,"pg_legacy_without_id":1}
    result = gps_diff(["ok","jump","ok"], ["ok","extra"])
    assert result["missing"] == result["extra"] == result["duplicates"] == 1
