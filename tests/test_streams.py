"""Integration tests: MQTT payload -> Redis Streams -> consumer group -> MongoDB."""
import json

import pytest
from pymongo.errors import ServerSelectionTimeoutError

import common as c
import node1_ingest
import node2_store as store
from helpers import message

pytestmark = pytest.mark.integration


def publish(r, turbine="T101", **values):
    return node1_ingest.handle_message(r, c.TOPIC_PREFIX + turbine, message(turbine, **values))


def pending(r, turbine="T101"):
    return r.xpending(c.stream_name(turbine), c.GROUP)["pending"]


class DownCollection:
    """A MongoDB that is unreachable."""
    def index_information(self):
        return {}

    def create_index(self, *args, **kwargs):
        pass

    def insert_one(self, doc):
        raise ServerSelectionTimeoutError("mongo is down")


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
    assert store.run_cycle(DownCollection(), r, False, block_ms=100, retry_delay=0) is False
    assert pending(r) == 1                       # not acknowledged, so not lost
    assert store.run_cycle(col, r, False, block_ms=100, retry_delay=0) is True
    assert col.count_documents({}) == 1 and pending(r) == 0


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


def test_trimmed_pending_entry_does_not_crash(r, col):
    msg_id = publish(r)
    store.ensure_groups(r)
    r.xreadgroup(c.GROUP, store.CONSUMER, {c.stream_name("T101"): ">"})
    r.xdel(c.stream_name("T101"), msg_id)
    store.drain_pending(col, r)
    assert col.count_documents({}) == 0 and pending(r) == 0


@pytest.mark.parametrize("payload", ["not json", json.dumps([1]), json.dumps({"row": 10**30})])
def test_unusable_entry_is_acknowledged(r, col, payload):
    r.xadd(c.stream_name("T101"), {"payload": payload})
    store.ensure_groups(r)
    store.consume_once(col, r, block_ms=100)
    assert col.count_documents({}) == 0 and store.STATS["rejected"] == 1 and pending(r) == 0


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
    import redis
    real_xadd, calls = r.xadd, []

    def flaky(*args, **kwargs):
        calls.append(1)
        if len(calls) < 3:
            raise redis.exceptions.ConnectionError("down")
        return real_xadd(*args, **kwargs)

    monkeypatch.setattr(r, "xadd", flaky)
    node1_ingest.process(r, c.TOPIC_PREFIX + "T101", message(), retry_delay=0)
    assert len(calls) == 3 and r.xlen(c.stream_name("T101")) == 1
