"""Integration tests: MQTT payload -> Redis Streams -> consumer group -> MongoDB."""
import json
from datetime import datetime

import pytest
import redis
from pymongo.errors import OperationFailure, ServerSelectionTimeoutError

import common as c
import node1_ingest
import node2_store as store
from helpers import message

pytestmark = pytest.mark.integration


def publish(r, turbine="T101", **values):
    return node1_ingest.handle_message(r, c.TOPIC_PREFIX + turbine, message(turbine, **values))


def publish_many(r, count, turbine="T101"):
    for i in range(count):
        publish(r, turbine, when=f"2027-01-01 {i // 60:02}:{i % 60:02}:00", row=i)


def pending(r, turbine="T101"):
    return r.xpending(c.stream_name(turbine), c.GROUP)["pending"]


def cycle(col, r, ready=False):
    return store.run_cycle(col, r, ready, block_ms=100, retry_delay=0)


class FailingCollection:
    """A MongoDB that stores `after` documents, then fails every write with `error`."""
    def __init__(self, error, col=None, after=0):
        self.error, self.col, self.after = error, col, after

    def index_information(self):
        return {}

    def create_index(self, *args, **kwargs):
        pass

    def insert_one(self, doc):
        if self.after == 0:
            raise self.error
        self.after -= 1
        self.col.insert_one(doc)


DOWN = ServerSelectionTimeoutError("mongo is down")


def test_groups_are_created_with_their_streams(r):
    store.ensure_groups(r)
    store.ensure_groups(r)                       # running twice is harmless
    for turbine in c.TURBINES:
        assert r.xinfo_groups(c.stream_name(turbine))[0]["name"] == c.GROUP


def test_end_to_end_store_and_ack(r, col):
    publish(r, "T101", wind=None)
    publish(r, "T102", power="NaN")
    store.ensure_groups(r)
    assert store.consume_once(col, r, block_ms=100) == 2
    assert col.find_one({"turbine_id": "T101"})["wind_speed"] is None
    assert col.find_one({"turbine_id": "T102"})["power_kw"] is None
    assert col.find_one({"turbine_id": "T101"})["ts"].year == 2027
    assert pending(r, "T101") == pending(r, "T102") == 0


def test_replayed_message_is_not_duplicated(r, col):
    publish(r)
    store.ensure_groups(r)
    store.consume_once(col, r, block_ms=100)
    r.xgroup_setid(c.stream_name("T101"), c.GROUP, "0")
    store.consume_once(col, r, block_ms=100)
    assert col.count_documents({}) == 1 and store.STATS["duplicates"] == 1 and pending(r) == 0


def test_mongo_outage_keeps_message_pending_then_recovers(r, col):
    publish(r)
    assert store.run_cycle(FailingCollection(DOWN), r, False, block_ms=100, retry_delay=0) is False
    assert pending(r) == 1                       # not acknowledged, so not lost
    assert store.run_cycle(col, r, False, block_ms=100, retry_delay=0) is True
    assert col.count_documents({}) == 1 and pending(r) == 0


def test_mongo_outage_in_the_middle_of_a_batch(r, col):
    publish_many(r, 5)
    assert cycle(FailingCollection(DOWN, col, after=2), r) is False
    assert col.count_documents({}) == 2 and pending(r) == 3      # only what was written is acknowledged
    assert cycle(col, r) is True
    assert sorted(col.distinct("row")) == [0, 1, 2, 3, 4]
    assert store.STATS["duplicates"] == 0 and pending(r) == 0


def test_crash_between_the_write_and_the_ack(r, col, monkeypatch):
    def lost_connection(*args):
        raise redis.exceptions.ConnectionError("redis is down")

    publish(r)
    with monkeypatch.context() as patch:
        patch.setattr(r, "xack", lost_connection)
        assert cycle(col, r) is False
    assert col.count_documents({}) == 1 and pending(r) == 1      # stored, but the group does not know
    assert cycle(col, r) is True
    assert col.count_documents({}) == 1 and pending(r) == 0
    assert store.STATS == {"stored": 1, "duplicates": 1, "rejected": 0}


@pytest.mark.parametrize("code", [13, 14031])                    # Unauthorized, OutOfDiskSpace
def test_refusal_that_is_not_about_the_entry_keeps_it_pending(r, col, code):
    publish(r)
    assert cycle(FailingCollection(OperationFailure("refused", code)), r) is False
    assert store.STATS["rejected"] == 0 and pending(r) == 1
    assert cycle(col, r) is True
    assert col.count_documents({}) == 1 and pending(r) == 0


def test_group_lost_while_the_stream_remains_replays_without_duplicates(r, col):
    publish_many(r, 3)
    assert cycle(col, r) is True
    r.xgroup_destroy(c.stream_name("T101"), c.GROUP)
    assert cycle(col, r, ready=True) is False                    # NOGROUP: recovery needed
    publish(r, when="2027-01-02 00:00:00")
    assert cycle(col, r) is True                                 # the new group starts from the beginning
    assert col.count_documents({}) == 4 and pending(r) == 0
    assert store.STATS == {"stored": 4, "duplicates": 3, "rejected": 0}


def test_other_redis_errors_are_not_hidden(r, col):
    r.set(c.stream_name("T101"), "not a stream")
    with pytest.raises(redis.exceptions.ResponseError, match="WRONGTYPE"):
        cycle(col, r)


def test_deleted_group_is_recreated(r, col):
    store.ensure_groups(r)
    r.delete(c.stream_name("T101"))
    assert store.run_cycle(col, r, True, block_ms=100, retry_delay=0) is False
    publish(r)
    assert store.run_cycle(col, r, False, block_ms=100, retry_delay=0) is True
    assert col.count_documents({}) == 1


def test_messages_of_a_dead_consumer_are_claimed(r, col):
    publish(r)
    store.ensure_groups(r)
    r.xreadgroup(c.GROUP, "crashed", {c.stream_name("T101"): ">"})      # read, never acked
    store.claim_stale(r, "node2", min_idle_ms=0)
    store.drain_pending(col, r, "node2")
    assert col.count_documents({}) == 1 and pending(r) == 0


def test_messages_of_a_live_consumer_are_not_claimed(r):
    publish(r)
    store.ensure_groups(r)
    r.xreadgroup(c.GROUP, "busy", {c.stream_name("T101"): ">"})
    store.claim_stale(r, "node2", min_idle_ms=60_000)
    assert [entry["consumer"] for entry in r.xpending_range(c.stream_name("T101"), c.GROUP, "-", "+", 10)] == ["busy"]


def test_large_backlog_of_a_dead_consumer_is_recovered(r, col):
    publish_many(r, 250)                                         # XAUTOCLAIM and XREADGROUP work by pages of 100
    store.ensure_groups(r)
    r.xreadgroup(c.GROUP, "crashed", {c.stream_name("T101"): ">"})
    assert pending(r) == 250
    store.claim_stale(r, "node2", min_idle_ms=0)
    store.drain_pending(col, r, "node2")
    assert col.count_documents({}) == 250 and pending(r) == 0


def test_trimmed_pending_entry_does_not_crash(r, col):
    msg_id = publish(r)
    store.ensure_groups(r)
    r.xreadgroup(c.GROUP, store.CONSUMER, {c.stream_name("T101"): ">"})
    r.xdel(c.stream_name("T101"), msg_id)
    store.drain_pending(col, r)
    assert col.count_documents({}) == 0 and pending(r) == 0


def nested(depth):
    return '{"a": ' * depth + "1" + "}" * depth


@pytest.mark.parametrize("fields", [
    pytest.param({"payload": "not json"}, id="not json"),
    pytest.param({"payload": json.dumps([1])}, id="not an object"),
    pytest.param({"other": "field"}, id="no payload"),
    pytest.param({"payload": json.dumps({"row": 10**30})}, id="integer over 8 bytes"),
    pytest.param({"payload": json.dumps({"row": "\ud800"})}, id="invalid unicode"),
    pytest.param({"payload": '{"row": %s}' % nested(190)}, id="refused by MongoDB on write"),
    pytest.param({"payload": '{"row": %s}' % nested(1000)}, id="refused by MongoDB on parsing"),
])
def test_unusable_entry_does_not_block_the_stream(r, col, fields):
    r.xadd(c.stream_name("T101"), fields)
    publish(r)
    assert cycle(col, r) is True
    assert col.count_documents({}) == 1 and pending(r) == 0
    assert store.STATS == {"stored": 1, "duplicates": 0, "rejected": 1}


def test_entry_without_turbine_or_time_uses_the_stream_and_reception_time(r, col):
    msg_id = r.xadd(c.stream_name("T102"), {"payload": '{"received_at": "2027-01-01T06:00:00+00:00"}'})
    assert cycle(col, r) is True
    doc = col.find_one()
    assert doc["turbine_id"] == "T102" and doc["ts"] == doc["received_at"] == datetime(2027, 1, 1, 6)
    assert doc["_id"] == f"{c.stream_name('T102')}:{msg_id}"


def test_same_reading_published_twice_is_stored_once(r, col):
    publish(r, wind=5.0)
    publish(r, wind=5.0)                          # MQTT redelivery: a new Redis entry
    store.ensure_groups(r)
    store.consume_once(col, r, block_ms=100)
    assert col.count_documents({}) == 1 and store.STATS["duplicates"] == 1 and pending(r) == 0


def test_readings_without_source_time_are_all_kept(r, col):
    publish(r, when=None)
    publish(r, when=None)
    store.ensure_groups(r)
    store.consume_once(col, r, block_ms=100)
    assert col.count_documents({}) == 2


def test_node1_waits_for_redis_before_acknowledging(r, monkeypatch):
    real_xadd, calls = r.xadd, []

    def flaky(*args, **kwargs):
        calls.append(1)
        if len(calls) < 3:
            raise redis.exceptions.ConnectionError("down")
        return real_xadd(*args, **kwargs)

    monkeypatch.setattr(r, "xadd", flaky)
    node1_ingest.process(r, c.TOPIC_PREFIX + "T101", message(), retry_delay=0)
    assert len(calls) == 3 and r.xlen(c.stream_name("T101")) == 1
