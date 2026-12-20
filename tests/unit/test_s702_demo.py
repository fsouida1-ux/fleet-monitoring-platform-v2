from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
for path in ("services/superset/src", "tools/simulation", "services/gps-simulator/src"):
    sys.path.insert(0, str(ROOT / path))
from dashboard_contract import CHARTS, DASHBOARDS, layout
from dataset_contract import DATASETS
from demo_dashboard_contract import DEMO_CHARTS, DEMO_DASHBOARDS
from generator import GPSGenerator
from s702_demo_plan import historical_positions, recent_positions, daily_order_counts

START = datetime(2026, 12, 1, tzinfo=timezone.utc)


def test_demo_extension_preserves_base_version():
    assert len(CHARTS) == 8
    assert len(DEMO_CHARTS) == 11
    assert DEMO_CHARTS[:8] == CHARTS
    assert [d.slug for d in DEMO_DASHBOARDS] == [d.slug for d in DASHBOARDS]
    assert all(d.rows[:len(base.rows)] == base.rows for d, base in zip(DEMO_DASHBOARDS, DASHBOARDS))
    datasets = {d.name: d for d in DATASETS}
    ids = {}
    for i, chart in enumerate(DEMO_CHARTS, 1):
        d = datasets[chart.dataset]
        assert set(chart.metrics) <= {m.name for m in d.metrics}
        assert set(chart.columns) <= set(d.required_columns)
        assert chart.query_context(1)["form_data"] == chart.form_data(1)
        ids[chart.key] = (i, str(i), chart.title)
    assert len(ids) == 11
    assert set(ids) == {key for dash in DEMO_DASHBOARDS for key in dash.keys}
    for dash in DEMO_DASHBOARDS:
        assert layout(dash, ids)["GRID_ID"]["children"]
        assert all(sum(width for _, width, _ in row) == 12 for row in dash.rows)


def test_historical_seven_days_and_determinism():
    drivers = [11, 12]
    events = list(historical_positions(GPSGenerator, "42", START, drivers))
    assert events == list(historical_positions(GPSGenerator, "42", START, drivers))
    assert len(events) == 7 * 24 * len(drivers)
    assert len({event["event_id"] for event in events}) == len(events)
    assert {event["driver_id"] for event in events} == set(drivers)
    times = [datetime.fromisoformat(x["event_time"]) for x in events]
    assert min(times) == START and max(times) == START + timedelta(days=7, hours=-1)
    assert all(33.45 < e["latitude"] < 33.70 and -7.72 < e["longitude"] < -7.45 for e in events)


def test_recent_fault_contract():
    positions = [(11, 33.5, -7.5)]
    events = list(recent_positions(START, positions, faults=True))
    assert len(events) == 5 and len({e["event_id"] for e in events}) == 5
    assert events[1]["speed_kmh"] == 160
    assert events[2]["event_time"] < events[1]["event_time"]
    assert events[3]["latitude"] == 34
    assert events[-1]["latitude"] == 33.5
    assert len(list(recent_positions(START, positions))) == 2


def test_daily_demand_exact_and_variable():
    for total in (7, 500, 2000, 3000):
        counts = daily_order_counts(total, START)
        assert len(counts) == 7 and min(counts) > 0 and sum(counts) == total
    assert max(daily_order_counts(2000, START)) > 1.5 * min(daily_order_counts(2000, START))


def test_demo_gps_lookup_uses_bound_like_parameter():
    # Compile only the pure orchestration function; no live Kafka/PG clients needed.
    import ast
    tree = ast.parse((ROOT / "tools/simulation/s702_demo.py").read_text(encoding="utf-8"))
    fn = next(node for node in tree.body if isinstance(node, ast.FunctionDef)
              and node.name == "current_positions")
    rows = [(i, 33.5, -7.5) for i in range(1, 13)]
    def query(conn, sql, args):
        assert "LIKE %s" in sql
        assert args == ("SIM-S702-%",)
        return rows
    def require(condition, message):
        assert condition, message
    env = {"query": query, "require": require}
    exec(compile(ast.Module(body=[fn], type_ignores=[]), "s702_demo.py", "exec"), env)
    assert env["current_positions"](None) == rows
