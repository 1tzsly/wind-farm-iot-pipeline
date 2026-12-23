import os
import uuid

import pytest

import common as c
import node1_ingest
import node2_store

# Integration tests use their own database, Redis db 15 and their own stream prefix.
REDIS_URL = os.getenv("TEST_REDIS_URL", "redis://localhost:6379/15")
MONGO_URI = os.getenv("TEST_MONGO_URI", "mongodb://localhost:27017")


def unavailable(service, error):
    message = f"{service} not reachable: {error}"
    if os.getenv("REQUIRE_SERVICES"):
        pytest.fail(message)
    pytest.skip(message)


@pytest.fixture(autouse=True)
def reset_stats():
    for stats in (node1_ingest.STATS, node2_store.STATS):
        stats.update(dict.fromkeys(stats, 0))


# Session scope: a service that is down is waited for once, not once per test.
@pytest.fixture(scope="session")
def redis_server():
    import redis
    client = redis.Redis.from_url(REDIS_URL, decode_responses=True, socket_connect_timeout=2)
    try:
        client.ping()
    except redis.exceptions.RedisError as error:
        unavailable("Redis", error)
    yield client
    client.close()


@pytest.fixture(scope="session")
def mongo_server():
    from pymongo import MongoClient
    from pymongo.errors import PyMongoError
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=2000)
    try:
        client.admin.command("ping")
    except PyMongoError as error:
        unavailable("MongoDB", error)
    yield client
    client.close()


@pytest.fixture
def r(redis_server, monkeypatch):
    prefix = f"test-{uuid.uuid4().hex[:8]}:"
    monkeypatch.setattr(c, "STREAM_PREFIX", prefix)
    yield redis_server
    for key in redis_server.scan_iter(prefix + "*"):
        redis_server.delete(key)


@pytest.fixture
def col(mongo_server):
    name = f"wind_farm_test_{uuid.uuid4().hex[:8]}"
    yield mongo_server[name]["readings"]
    mongo_server.drop_database(name)
