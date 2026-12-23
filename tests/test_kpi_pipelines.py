"""Integration tests: the four aggregation pipelines on a real MongoDB, with hand-checked values."""
from datetime import datetime, timezone

import pytest

import common as c
import node3_queries as q

pytestmark = pytest.mark.integration


def at(day, hour):
    return datetime(2027, 1, day, hour, tzinfo=timezone.utc)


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


def test_kpi4_total_exported(data):
    result = {d["_id"]: d["energy_kwh"] for d in rows(data, q.pipeline_total_exported())}
    assert result == {"T101": 100.0, "T102": 250.0}


def test_date_filter_is_inclusive_then_exclusive(data):
    result = rows(data, q.pipeline_total_exported(since=at(1, 0), until=at(1, 1)))
    assert {d["_id"]: d["energy_kwh"] for d in result} == {"T101": 100.0, "T102": 250.0}


@pytest.mark.parametrize("pipeline", [q.pipeline_avg_wind, q.pipeline_efficiency,
                                      q.pipeline_daily_energy, q.pipeline_total_exported])
def test_filtered_kpis_use_the_compound_index(data, pipeline):
    stages = pipeline(turbine="T101", since=at(1, 0))
    plan = str(data.database.command("explain", {"aggregate": data.name, "pipeline": stages, "cursor": {}}))
    assert "turbine_id_1_ts_-1" in plan and "COLLSCAN" not in plan


def test_report_on_empty_collection(col):
    assert "no result" in q.report(col)


def test_report_and_quality_text(data):
    assert "FARM TOTAL: 350.00 kWh measured" in q.report(data)
    assert "missing wind speed (null): 2" in q.quality_report(data)
