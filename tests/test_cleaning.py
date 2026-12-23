"""Unit tests: malformed messages, missing fields, cleaning, timestamps, MQTT acks. No service needed."""
import json
import random
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

import common as c
import node1_ingest
from generator import Turbine, power_curve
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
    pytest.param("wind/turbine/data/T101", b"not json", id="text"),
    pytest.param("wind/turbine/data/T101", b"", id="empty"),
    pytest.param("wind/turbine/data/T101", message().encode()[:60], id="truncated"),
    pytest.param("wind/turbine/data/T101", message().encode() * 2, id="two objects"),
    pytest.param("wind/turbine/data/T101", b"{'turbine_id': 'T101'}", id="single quotes"),
    pytest.param("wind/turbine/data/T101", b'{"turbine_id": "T101",}', id="trailing comma"),
    pytest.param("wind/turbine/data/T101", b"[1, 2]", id="array"),
    pytest.param("wind/turbine/data/T101", b"null", id="null"),
    pytest.param("wind/turbine/data/T101", b'"T101"', id="string"),
    pytest.param("wind/turbine/data/T101", b"42", id="number"),
    pytest.param("wind/turbine/data/T101", b"\xff\xfe\x00", id="not text"),
    pytest.param("wind/turbine/data/T101", b'{"# row": ' + b"9" * 5000 + b"}", id="5000-digit number"),
    pytest.param("wind/turbine/data/T101", b"[" * 200_000, id="nested 200,000 deep"),
    pytest.param("wind/turbine/data/T999", message().encode(), id="unknown turbine"),
    pytest.param("wind/turbine/data/", message().encode(), id="no turbine in the topic"),
])
def test_ingest_rejects_bad_messages(topic, payload):
    r = FakeRedis()
    assert node1_ingest.handle_message(r, topic, payload) is None
    assert r.entries == [] and node1_ingest.STATS["invalid"] == 1


def test_a_bad_message_does_not_affect_the_next_one():
    r = FakeRedis()
    for payload in (b"{broken", message(wind=7.0)):
        node1_ingest.process(r, "wind/turbine/data/T101", payload)
    assert [doc["wind_speed"] for _, doc in r.entries] == [7.0]
    assert node1_ingest.STATS["ok"] == node1_ingest.STATS["invalid"] == 1


CLEAN = {"turbine_id": "T101", "row": 7, "timestamp": "2027-01-01 00:00:00.000",
         "wind_speed": 8.0, "power_kw": 400.0, "energy_kwh": 100.0}


@pytest.mark.parametrize("field, expected", [
    ("turbine_id", {}),                                        # the topic already says which turbine
    ("# row", {"row": None}),
    ("# Date and time", {"timestamp": None}),
    ("Wind speed (m/s)", {"wind_speed": None}),
    ("Energy Export (kWh)", {"energy_kwh": None}),
    ("Power (kW)", {"power_kw": None, "energy_kwh": None}),    # energy is derived from power
    ("data", {"timestamp": None, "wind_speed": None, "power_kw": None, "energy_kwh": None}),
])
def test_ingest_keeps_a_reading_with_a_missing_field(field, expected):
    raw = json.loads(message(row=7))
    raw.pop(field, None)
    if "data" in raw:
        raw["data"].pop(field, None)
    r = FakeRedis()
    node1_ingest.handle_message(r, "wind/turbine/data/T101", json.dumps(raw))
    stream, doc = r.entries[0]
    assert doc.pop("received_at")
    assert stream == "wind:T101" and doc == CLEAN | expected
    assert node1_ingest.STATS == {"ok": 1, "invalid": 0, "nulls": len(expected)}


def test_ingest_accepts_a_flat_message_and_drops_unknown_fields():
    raw = json.loads(message(row=7))
    flat = {**raw.pop("data"), **raw, "Rotor speed (rpm)": 14}
    r = FakeRedis()
    node1_ingest.handle_message(r, "wind/turbine/data/T101", json.dumps(flat))
    assert {k: v for k, v in r.entries[0][1].items() if k != "received_at"} == CLEAN


def test_ingest_keeps_a_real_zero():
    r = FakeRedis()
    node1_ingest.handle_message(r, "wind/turbine/data/T101", message(wind=0, power=0, energy=0))
    doc = r.entries[0][1]
    assert (doc["wind_speed"], doc["power_kw"], doc["energy_kwh"]) == (0, 0, 0)


class FakeMqtt:
    """Records what node 1 asks of the broker; `loop_forever` plays one connection and its messages."""
    def __init__(self, messages):
        self.messages, self.calls = messages, []

    def subscribe(self, topic, qos):
        self.calls.append(("subscribe", topic, qos))

    def ack(self, mid, qos):
        self.calls.append(("ack", mid, qos))

    def loop_forever(self):
        self.on_connect(self, None, {}, 0)
        for mid, payload in enumerate(self.messages, start=1):
            self.on_message(self, None, SimpleNamespace(topic="wind/turbine/data/T101", payload=payload,
                                                        mid=mid, qos=1))


def test_node1_acknowledges_only_after_redis_has_the_message(monkeypatch):
    broker, options = FakeMqtt([message().encode(), b"{broken", message().encode()]), {}

    class OrderedRedis(FakeRedis):
        def xadd(self, *args, **kwargs):
            broker.calls.append(("xadd",))
            return super().xadd(*args, **kwargs)

    monkeypatch.setattr(c, "connect_redis", OrderedRedis)
    monkeypatch.setattr(c, "connect_mqtt", lambda client: None)
    monkeypatch.setattr(c, "make_mqtt_client", lambda client_id, **kw: options.update(kw, id=client_id) or broker)
    node1_ingest.main()
    # a persistent session needs a fixed client id; manual_ack makes the order below possible
    assert options == {"id": "node1-ingest", "clean_session": False, "manual_ack": True}
    assert broker.calls == [
        ("subscribe", "wind/turbine/data/#", 1),
        ("xadd",), ("ack", 1, 1),
        ("ack", 2, 1),                             # unusable: acknowledged, or the broker would resend it
        ("xadd",), ("ack", 3, 1),
    ]


def test_unexpected_error_drops_the_message_instead_of_stopping_node1(monkeypatch):
    def broken(*args):
        raise RuntimeError("bug")
    monkeypatch.setattr(node1_ingest, "handle_message", broken)
    node1_ingest.process(None, "wind/turbine/data/T101", b"{}")      # returns, so the caller acknowledges


@pytest.mark.parametrize("wind, power", [(0, 0), (2.99, 0), (3.0, 0), (7.5, 250.0), (12.0, 2000.0),
                                         (24.99, 2000.0), (25.0, 0)])
def test_generator_power_curve(wind, power):
    assert power_curve(wind) == power


def test_generator_output_survives_the_pipeline():
    turbine = Turbine("T101", random.Random(42), null_rate=0.2)
    for _ in range(200):
        data = turbine.step(datetime(2027, 1, 1))
        cleaned = c.clean_message(c.normalize(data))
        assert cleaned["turbine_id"] == "T101"
        if cleaned["power_kw"] is not None and cleaned["power_kw"] <= 0:
            assert cleaned["energy_kwh"] == 0
