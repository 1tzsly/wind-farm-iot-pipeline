"""Unit tests: connection options, startup retries, logged addresses. No service needed."""
from types import SimpleNamespace
from unittest.mock import MagicMock

import pymongo
import pytest
import redis
from pymongo.errors import ServerSelectionTimeoutError

import common as c


class Flaky:
    """Fails `failures` times with `error`, then succeeds."""
    def __init__(self, error, failures):
        self.error, self.failures, self.calls = error, failures, 0

    def __call__(self, *args, **kwargs):
        self.calls += 1
        if self.calls <= self.failures:
            raise self.error


def use_redis(monkeypatch, attempt):
    monkeypatch.setattr(c, "redis_client", lambda: SimpleNamespace(ping=attempt))
    return c.connect_redis


def use_mongo(monkeypatch, attempt):
    class Client(dict):
        admin = SimpleNamespace(command=attempt)

    client = Client({c.MONGO_DB: {c.MONGO_COLLECTION: "readings"}})
    monkeypatch.setattr(pymongo, "MongoClient", lambda *args, **kwargs: client)
    return c.connect_mongo


def use_mqtt(monkeypatch, attempt):
    return lambda **options: c.connect_mqtt(SimpleNamespace(connect=attempt), **options)


SERVICES = [
    pytest.param(use_redis, redis.exceptions.ConnectionError("down"), id="redis"),
    pytest.param(use_mongo, ServerSelectionTimeoutError("down"), id="mongo"),
    pytest.param(use_mqtt, ConnectionRefusedError("down"), id="mqtt"),
]


@pytest.mark.parametrize("use, error", SERVICES)
def test_startup_waits_for_a_service_that_is_not_ready(monkeypatch, use, error):
    attempt = Flaky(error, failures=2)
    use(monkeypatch, attempt)(retries=5, delay=0)
    assert attempt.calls == 3


@pytest.mark.parametrize("use, error", SERVICES)
def test_startup_gives_up_with_a_clear_message(monkeypatch, use, error):
    attempt = Flaky(error, failures=99)
    with pytest.raises(SystemExit, match="unreachable"):
        use(monkeypatch, attempt)(retries=3, delay=0)
    assert attempt.calls == 3


def test_sentinel_list_is_parsed(monkeypatch):
    monkeypatch.setattr(c, "REDIS_SENTINELS", "sentinel1:26379, sentinel2:26380")
    pool = c.redis_client().connection_pool
    nodes = [node.connection_pool.connection_kwargs for node in pool.sentinel_manager.sentinels]
    assert [(node["host"], node["port"]) for node in nodes] == [("sentinel1", 26379), ("sentinel2", 26380)]
    assert pool.service_name == c.REDIS_SENTINEL_MASTER and pool.is_master


@pytest.mark.parametrize("username, password", [(None, None), ("turbine", "secret")])
def test_mqtt_login_is_optional(monkeypatch, username, password):
    monkeypatch.setattr(c, "MQTT_USERNAME", username)
    monkeypatch.setattr(c, "MQTT_PASSWORD", password)
    client = c.make_mqtt_client("test")
    assert client.username == username and client.password == password


@pytest.mark.parametrize("uri, logged", [
    ("mongodb://mongo:27017", "mongodb://mongo:27017"),
    ("mongodb://user:secret@host:27017", "mongodb://host:27017"),
    ("mongodb://user:secret@mongo:27017,mongo2:27017/?replicaSet=rs0", "mongodb://mongo:27017,mongo2:27017/"),
    ("mongodb+srv://user:secret@cluster.example.com/farm", "mongodb+srv://cluster.example.com/farm"),
    ("mongodb://user:p%40secret#1@host/farm", "mongodb://host/farm"),
    ("mongodb://user:secret@host/?tlsCertificateKeyFilePassword=secret@/2", "mongodb://host/"),
    ("mongodb://host?tlsCertificateKeyFile=/key.pem&tlsCertificateKeyFilePassword=secret", "mongodb://host"),
])
def test_mongo_credentials_are_not_logged(monkeypatch, capsys, uri, logged):
    client = MagicMock()
    monkeypatch.setattr(pymongo, "MongoClient", client)
    monkeypatch.setattr(c, "MONGO_URI", uri)
    c.connect_mongo()
    assert client.call_args.args == (uri,)        # the connection itself keeps the credentials
    assert capsys.readouterr().out == f"[mongo] connected to {logged} -> {c.MONGO_DB}.{c.MONGO_COLLECTION}\n"
