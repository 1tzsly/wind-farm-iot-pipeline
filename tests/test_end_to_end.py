"""Integration test: MQTT payloads through nodes 1, 2 and 3. This is the worked example of the README."""
import pytest

import common as c
import node1_ingest
import node2_store
import node3_queries as q
from helpers import message

pytestmark = pytest.mark.integration

GAP = message("T101", "2026-06-01 00:30:00.000", wind=None, power=None, energy=0.0)
MESSAGES = [
    ("T101", message("T101", "2026-06-01 00:00:00.000", wind=5.0, power=200.0, energy=50.0)),
    ("T101", message("T101", "2026-06-01 00:15:00.000", wind=10.0, power=1000.0, energy=250.0)),
    ("T101", GAP),                                                                            # sensor gap
    ("T101", message("T101", "2026-06-01 01:00:00.000", wind=4.0, power=-8.0, energy=0.0)),   # idle turbine
    ("T101", message("T101", "2026-06-02 00:00:00.000", wind=6.0, power=240.0, energy=60.0)),
    ("T102", message("T102", "2026-06-01 00:00:00.000", wind=8.0, power=720.0, energy=180.0)),
    ("T101", GAP),                                                                            # delivered twice
    ("T102", message("T102")[:80]),                                                           # cut off
    ("T999", message("T999")),                                                                # unknown turbine
]


@pytest.fixture
def stored(r, col):
    for turbine, payload in MESSAGES:
        node1_ingest.process(r, c.TOPIC_PREFIX + turbine, payload.encode())
    assert node2_store.run_cycle(col, r, False, block_ms=100, retry_delay=0) is True
    return col


def test_only_usable_messages_are_stored_once(stored, r):
    assert node1_ingest.STATS == {"ok": 7, "invalid": 2, "nulls": 6}
    assert node2_store.STATS == {"stored": 6, "duplicates": 1, "rejected": 0}
    assert not r.exists(c.stream_name("T999"))
    gap = stored.find_one({"_id": "T101|2026-06-01T00:30:00+00:00"})
    assert gap["wind_speed"] is gap["power_kw"] is gap["energy_kwh"] is None


def test_kpis(stored):
    def rows(pipeline, *fields):
        return [(*(d["_id"].values() if isinstance(d["_id"], dict) else [d["_id"]]), *(d[f] for f in fields))
                for d in stored.aggregate(pipeline)]

    assert rows(q.pipeline_avg_wind("hour"), "avg_wind", "readings") == [
        ("T101", "2026-06-01 00:00", 7.5, 3),
        ("T101", "2026-06-01 01:00", 4.0, 1),
        ("T101", "2026-06-02 00:00", 6.0, 1),
        ("T102", "2026-06-01 00:00", 8.0, 1),
    ]
    assert rows(q.pipeline_efficiency(), "efficiency", "readings") == [("T101", 60.0, 3), ("T102", 90.0, 1)]
    assert rows(q.pipeline_daily_energy(), "energy_kwh", "average", "known", "readings", "estimated_kwh") == [
        ("T101", "2026-06-01", 300.0, 100.0, 3, 4, 400.0),
        ("T101", "2026-06-02", 60.0, 60.0, 1, 1, 60.0),
        ("T102", "2026-06-01", 180.0, 180.0, 1, 1, 180.0),
    ]
    assert rows(q.pipeline_total_exported(), "energy_kwh", "estimated_kwh") == [
        ("T101", 360.0, 460.0), ("T102", 180.0, 180.0)]
    assert "FARM TOTAL: 540.00 kWh measured, 640.00 kWh estimated" in q.report(stored)
