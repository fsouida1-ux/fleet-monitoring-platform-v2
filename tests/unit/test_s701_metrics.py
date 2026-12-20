from pathlib import Path
import sys

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools/simulation"))
from s701_metrics import latency_summary, lag_summary, throughput


def test_nearest_rank_latency():
    result = latency_summary(list(range(1, 101)))
    assert result == {"count": 100, "p50_ms": 50, "p95_ms": 95, "p99_ms": 99, "max_ms": 100}


@pytest.mark.parametrize("data", [[], [None], [-1], [float("nan")]])
def test_invalid_latency_rejected(data):
    with pytest.raises(ValueError):
        latency_summary(data)


def test_throughput_uses_logical_count():
    assert throughput(2000, 25) == 80
    with pytest.raises(ValueError):
        throughput(1, 0)


def test_lag_counts_and_unknown_not_zero():
    rows = [(3, {"status": "OK", "topic": "orders-events", "end_offset": 10}),
            (0, {"status": "OK", "topic": "gps-events", "end_offset": 10})]
    assert lag_summary(rows) == {"lag": 3, "ends": {"orders-events": 10, "gps-events": 10}}
    assert lag_summary([(None, {"status": "UNAVAILABLE"})]) is None
    assert lag_summary([(0, {"status": "OFFSET_EXPIRED"})]) is None
