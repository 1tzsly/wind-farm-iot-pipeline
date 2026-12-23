"""Unit tests: flattening, missing values, timestamps. No service needed."""
import json
import random
from datetime import datetime, timezone

import pytest

import common as c
import node1_ingest
from generator import Turbine
from helpers import message


class FakeRedis:
    def __init__(self):
        self.entries = []

    def xadd(self, stream, fields, **kwargs):
        self.entries.append((stream, json.loads(fields["payload"])))
        return f"{len(self.entries)}-0"


def test_normalize_flattens_and_renames():
    flat = c.normalize(json.loads(message(wind=5.5, power=49.2, energy=12.3, row=7)))
    assert flat == {"turbine_id": "T101", "row": 7, "timestamp": "2027-01-01 00:00:00.000",
                    "wind_speed": 5.5, "power_kw": 49.2, "energy_kwh": 12.3}


@pytest.mark.parametrize("raw", [{}, {"data": None}, {"data": "oops"}, {"data": {}}])
def test_normalize_absent_fields_become_none(raw):
    assert set(c.normalize(raw).values()) == {None}


@pytest.mark.parametrize("value", [None, float("nan"), float("inf"), "", "  ", "NaN", "null", "N/A"])
def test_missing_values_become_null(value):
    assert c.clean_message({"wind_speed": value}) == {"wind_speed": None}


@pytest.mark.parametrize("value, expected", [(0, 0.0), (0.0, 0.0), (-12.5, -12.5), ("5.1", 5.1),
                                             ("abc", None), (True, None), ([1], None), ("inf", None)])
def test_measurements_are_numbers_or_null(value, expected):
    assert c.clean_message({"power_kw": value})["power_kw"] == expected


@pytest.mark.parametrize("value", ["2027-01-01 12:30:00", "2027-01-01T12:30:00Z",
                                   "2027-01-01T13:30:00+01:00", 1798806600, 1798806600000, "1798806600"])
def test_parse_ts_formats(value):
    assert c.parse_ts(value) == datetime(2027, 1, 1, 12, 30, tzinfo=timezone.utc)


@pytest.mark.parametrize("value", [None, "not a date", float("nan"), float("inf")])
def test_parse_ts_falls_back(value):
    default = datetime(2000, 1, 1, tzinfo=timezone.utc)
    assert c.parse_ts(value, default=default) == default


def test_ingest_writes_to_the_turbine_stream():
    r = FakeRedis()
    node1_ingest.handle_message(r, "wind/turbine/data/T102", message("T102", wind=None, power="NaN"))
    stream, doc = r.entries[0]
    assert stream == "wind:T102"
    assert doc["wind_speed"] is None and doc["power_kw"] is None
    assert doc["energy_kwh"] is None and "received_at" in doc      # unknown, not 0


def test_ingest_topic_wins_over_payload_turbine():
    r = FakeRedis()
    node1_ingest.handle_message(r, "wind/turbine/data/T103", message("T101"))
    assert r.entries[0][1]["turbine_id"] == "T103"


@pytest.mark.parametrize("topic, payload", [
    ("wind/turbine/data/T101", b"not json"),
    ("wind/turbine/data/T101", b"[1, 2]"),
    ("wind/turbine/data/T101", b"\xff\xfe\x00"),
    ("wind/turbine/data/T999", message().encode()),
])
def test_ingest_rejects_bad_messages(topic, payload):
    r = FakeRedis()
    assert node1_ingest.handle_message(r, topic, payload) is None
    assert r.entries == [] and node1_ingest.STATS["invalid"] == 1


def test_generator_output_survives_the_pipeline():
    turbine = Turbine("T101", random.Random(42), null_rate=0.2)
    for _ in range(200):
        data = turbine.step(datetime(2027, 1, 1))
        cleaned = c.clean_message(c.normalize(data))
        assert cleaned["turbine_id"] == "T101"
        if cleaned["power_kw"] is not None and cleaned["power_kw"] <= 0:
            assert cleaned["energy_kwh"] == 0
