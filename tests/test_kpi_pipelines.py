"""Integration tests: the four aggregation pipelines on a real MongoDB, with hand-checked values."""
from datetime import datetime, timedelta, timezone

import pytest

import common as c
import node3_queries as q

pytestmark = pytest.mark.integration
ALL_KPIS = [q.pipeline_avg_wind, q.pipeline_efficiency, q.pipeline_daily_energy, q.pipeline_total_exported]


def at(day, hour, minute=0):
    return datetime(2027, 1, day, hour, minute, tzinfo=timezone.utc)


def reading(turbine, ts, wind, power, energy):
    return {"turbine_id": turbine, "ts": ts, "wind_speed": wind, "power_kw": power, "energy_kwh": energy}


@pytest.fixture
def data(col):
    col.insert_many([
        reading("T101", at(1, 0), 4.0, 100.0, 25.0),
        reading("T101", at(1, 0), 6.0, 300.0, 75.0),
        reading("T101", at(1, 1), None, None, None),    # missing data
        reading("T101", at(2, 0), 0.0, 0.0, 0.0),       # calm: no division by zero
        reading("T101", at(2, 0), 8.0, -10.0, 0.0),     # negative power anomaly
        reading("T102", at(1, 0), 10.0, 1000.0, 250.0),
        reading("T102", at(1, 0), None, 500.0, None),
    ])
    c.ensure_indexes(col)
    return col


def rows(col, pipeline):
    return list(col.aggregate(pipeline))


def test_kpi1_average_wind_per_hour_ignores_null(data):
    result = {(d["_id"]["turbine"], d["_id"]["period"]): d["avg_wind"]
              for d in rows(data, q.pipeline_avg_wind("hour"))}
    assert result == {
        ("T101", "2027-01-01 00:00"): 5.0,
        ("T101", "2027-01-01 01:00"): None,
        ("T101", "2027-01-02 00:00"): 4.0,     # zero is a real value
        ("T102", "2027-01-01 00:00"): 10.0,
    }


def test_kpi1_average_wind_per_day(data):
    result = rows(data, q.pipeline_avg_wind("day", turbine="T101"))
    assert [(d["_id"]["period"], d["avg_wind"], d["readings"]) for d in result] == [
        ("2027-01-01", 5.0, 3), ("2027-01-02", 4.0, 2)]


def test_kpi2_efficiency_only_counts_real_production(data):
    result = {d["_id"]: (d["efficiency"], d["readings"]) for d in rows(data, q.pipeline_efficiency())}
    assert result == {"T101": (37.5, 2), "T102": (100.0, 1)}     # (100/4 + 300/6) / 2


def test_kpi1_sorts_by_turbine_then_period_and_splits_at_the_hour(col):
    col.insert_many([
        reading("T102", at(1, 0), 1.0, 0.0, 0.0),
        reading("T101", at(1, 10), 2.0, 0.0, 0.0),
        reading("T101", at(1, 9, 59), 3.0, 0.0, 0.0),
        reading("T101", at(1, 9), 5.0, 0.0, 0.0),
    ])
    assert [(d["_id"]["turbine"], d["_id"]["period"], d["avg_wind"]) for d in rows(col, q.pipeline_avg_wind())] == [
        ("T101", "2027-01-01 09:00", 4.0), ("T101", "2027-01-01 10:00", 2.0), ("T102", "2027-01-01 00:00", 1.0)]


@pytest.mark.parametrize("wind, power", [(None, 100.0), (5.0, None), (0.0, 100.0), (-1.0, 100.0),
                                         (5.0, 0.0), (5.0, -10.0)])
def test_kpi2_leaves_out_a_turbine_without_usable_production(col, wind, power):
    col.insert_many([reading("T101", at(1, 0), wind, power, 0.0), reading("T102", at(1, 0), 4.0, 100.0, 25.0)])
    assert rows(col, q.pipeline_efficiency()) == [{"_id": "T102", "efficiency": 25.0, "readings": 1}]


def test_kpi3_day_changes_at_midnight_utc(col):
    col.insert_many([reading("T101", at(1, 23, 45), 5.0, 40.0, 10.0), reading("T101", at(2, 0), 5.0, 80.0, 20.0)])
    assert [(d["_id"]["day"], d["energy_kwh"]) for d in rows(col, q.pipeline_daily_energy())] == [
        ("2027-01-01", 10.0), ("2027-01-02", 20.0)]


def test_kpi3_day_without_any_known_energy(col):
    col.insert_many([reading("T101", at(1, 0), 5.0, None, None),
                     {"turbine_id": "T101", "ts": at(1, 1)}])          # fields absent, not just null
    assert rows(col, q.pipeline_daily_energy()) == [{
        "_id": {"turbine": "T101", "day": "2027-01-01"},
        "energy_kwh": 0, "average": None, "known": 0, "readings": 2, "estimated_kwh": 0}]
    assert "0%" in q.report(col)


def test_report_coverage_counts_the_readings_that_never_arrived(col):
    col.insert_many([reading("T101", at(1, 0) + timedelta(minutes=15 * i), 5.0, 400.0, 100.0) for i in range(48)])
    row = next(line for line in q.report(col).splitlines() if line.startswith("T101     2027-01-01  "))
    assert row.split()[-3:] == ["50%", "48", "20%"]          # coverage, readings, capacity factor


def test_kpi4_estimates_day_by_day(col):
    col.insert_many([
        reading("T101", at(1, 0), 5.0, 400.0, 100.0),
        reading("T101", at(1, 1), 5.0, None, None),           # estimated at 100, this day's average
        reading("T101", at(2, 0), 5.0, 40.0, 10.0),
        reading("T101", at(2, 1), 5.0, 80.0, 20.0),
    ])
    # an average over the whole period would give 4 x 43.3 = 173.3
    assert rows(col, q.pipeline_total_exported()) == [{"_id": "T101", "energy_kwh": 130.0, "estimated_kwh": 230.0}]


@pytest.mark.parametrize("pipeline", ALL_KPIS)
def test_every_kpi_handles_no_data(col, pipeline):
    assert rows(col, pipeline()) == []


@pytest.mark.parametrize("filters", [{"turbine": "T103"}, {"since": at(3, 0)}, {"until": at(1, 0)},
                                     {"since": at(2, 0), "until": at(1, 0)}])
@pytest.mark.parametrize("pipeline", ALL_KPIS)
def test_every_kpi_handles_a_filter_that_matches_nothing(data, pipeline, filters):
    assert rows(data, pipeline(**filters)) == []


@pytest.mark.parametrize("pipeline", ALL_KPIS)
def test_every_kpi_applies_the_turbine_filter(data, pipeline):
    groups = [d["_id"] for d in rows(data, pipeline(turbine="T102"))]
    assert groups and {g["turbine"] if isinstance(g, dict) else g for g in groups} == {"T102"}


def test_kpi3_daily_energy(data):
    result = {(d["_id"]["turbine"], d["_id"]["day"]): d["energy_kwh"]
              for d in rows(data, q.pipeline_daily_energy())}
    assert result == {("T101", "2027-01-01"): 100.0, ("T101", "2027-01-02"): 0.0,
                      ("T102", "2027-01-01"): 250.0}


def test_missing_power_is_estimated_from_the_day_average(data):
    days = {(d["_id"]["turbine"], d["_id"]["day"]): d for d in rows(data, q.pipeline_daily_energy())}
    first = days[("T101", "2027-01-01")]                     # 25, 75, unknown
    assert (first["energy_kwh"], first["estimated_kwh"], first["known"], first["readings"]) == (100.0, 150.0, 2, 3)
    totals = {d["_id"]: d["estimated_kwh"] for d in rows(data, q.pipeline_total_exported())}
    assert totals == {"T101": 150.0, "T102": 500.0}


def test_ttl_index_is_created_and_updated(col):
    c.ensure_indexes(col, retention_days=30)
    c.ensure_indexes(col, retention_days=7)
    assert col.index_information()["received_at_1"]["expireAfterSeconds"] == 7 * 86400


def test_retention_zero_removes_an_existing_ttl_index(col):
    c.ensure_indexes(col, retention_days=90)
    c.ensure_indexes(col, retention_days=0)                  # keep forever: nothing may expire any more
    assert set(col.index_information()) == {"_id_", "turbine_id_1_ts_-1"}
    c.ensure_indexes(col, retention_days=0)                  # also fine when there is nothing to remove


def test_kpi4_total_exported(data):
    result = {d["_id"]: d["energy_kwh"] for d in rows(data, q.pipeline_total_exported())}
    assert result == {"T101": 100.0, "T102": 250.0}


def test_date_filter_is_inclusive_then_exclusive(data):
    result = rows(data, q.pipeline_total_exported(since=at(1, 0), until=at(1, 1)))
    assert {d["_id"]: d["energy_kwh"] for d in result} == {"T101": 100.0, "T102": 250.0}


@pytest.mark.parametrize("pipeline", ALL_KPIS)
def test_filtered_kpis_use_the_compound_index(data, pipeline):
    stages = pipeline(turbine="T101", since=at(1, 0))
    plan = str(data.database.command("explain", {"aggregate": data.name, "pipeline": stages, "cursor": {}}))
    assert "turbine_id_1_ts_-1" in plan and "COLLSCAN" not in plan


def test_report_on_empty_collection(col):
    assert "no result" in q.report(col)


def test_report_and_quality_text(data):
    assert "FARM TOTAL: 350.00 kWh measured" in q.report(data)
    assert "missing wind speed (null): 2" in q.quality_report(data)


def run_cli(monkeypatch, col, *arguments):
    monkeypatch.setattr(c, "connect_mongo", lambda: col)
    monkeypatch.setattr("sys.argv", ["node3_queries.py", *arguments])
    q.main()


def test_command_line_filters(data, monkeypatch, capsys):
    run_cli(monkeypatch, data, "--unit", "day", "--turbine", "T101", "--until", "2027-01-02", "--last", "1")
    output = capsys.readouterr().out
    assert "wind speed (m/s) per turbine per day" in output
    assert "FARM TOTAL: 100.00 kWh measured, 150.00 kWh estimated" in output
    assert output.count("'turbine_id': 'T10") == 2                # --last: one reading for each turbine


@pytest.mark.parametrize("text, expected", [("2027-01-01", at(1, 0)), ("2027-01-01T06:00", at(1, 6)),
                                            ("2027-01-01T06:00:00Z", at(1, 6)),
                                            ("2027-01-01T07:00:00+01:00", at(1, 6))])
def test_command_line_dates(text, expected):
    assert q.date_argument(text) == expected


@pytest.mark.parametrize("text", ["2027-13-45", "yesterday", "2027", ""])
def test_command_line_rejects_a_mistyped_date(monkeypatch, capsys, text):
    with pytest.raises(SystemExit):
        run_cli(monkeypatch, None, "--since", text)
    assert "is not a date" in capsys.readouterr().err
