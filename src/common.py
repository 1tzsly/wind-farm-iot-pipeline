"""Shared configuration, message cleaning and connection helpers."""
import math
import os
import re
import time
from datetime import datetime, timezone

# ---------------------------------------------------------------------------
# Connections (environment variables; defaults target the local machine)
# ---------------------------------------------------------------------------
MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
TOPIC_PREFIX = "wind/turbine/data/"          # + T101, T102, T103
MQTT_TOPIC = os.getenv("MQTT_TOPIC", TOPIC_PREFIX + "#")
MQTT_USERNAME = os.getenv("MQTT_USERNAME")
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD")

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
# "host:port,host:port": when set, the current Redis primary is found through Sentinel
REDIS_SENTINELS = os.getenv("REDIS_SENTINELS", "")
REDIS_SENTINEL_MASTER = os.getenv("REDIS_SENTINEL_MASTER", "wind")

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "wind_farm")
MONGO_COLLECTION = os.getenv("MONGO_COLLECTION", "readings")
RETENTION_DAYS = int(os.getenv("RETENTION_DAYS", "90"))     # 0 = keep readings forever

# 2,000 kW rated power x 0.25 h: the most one 15-minute reading can produce
MAX_KWH_PER_READING = 500
READINGS_PER_DAY = 96          # one reading every 15 minutes

# ---------------------------------------------------------------------------
# Data distribution: ONE Redis stream per turbine (partition key = turbine_id)
# ---------------------------------------------------------------------------
TURBINES = [t.strip() for t in os.getenv("TURBINES", "T101,T102,T103").split(",")]
STREAM_PREFIX = "wind:"
GROUP = "storage"                             # consumer group used by node 2
STREAM_MAXLEN = int(os.getenv("STREAM_MAXLEN", "100000"))   # Redis is a buffer, not an archive


def stream_name(turbine):
    return f"{STREAM_PREFIX}{turbine}"


# ---------------------------------------------------------------------------
# Turbine message format -> flat document
#
# Received:
#   {"turbine_id": "T101", "# row": 7,
#    "data": {"# Date and time": "2026-11-28 14:03:22.123", "Wind speed (m/s)": 5.1,
#             "Energy Export (kWh)": 12.3, "Power (kW)": 49.2}}
#
# The original names contain spaces, brackets and "#", which are painful to query,
# so node 1 renames them and flattens "data". A new field needs one line here.
# ---------------------------------------------------------------------------
FIELD_MAP = {                          # name in the message -> clean name
    "turbine_id": "turbine_id",
    "# row": "row",
    "# Date and time": "timestamp",
    "Wind speed (m/s)": "wind_speed",
    "Power (kW)": "power_kw",
    "Energy Export (kWh)": "energy_kwh",
}

# Clean names used by nodes 2 and 3
FIELDS = {
    "turbine": "turbine_id",
    "row": "row",
    "timestamp": "timestamp",
    "wind": "wind_speed",              # m/s
    "power": "power_kw",               # kW (can be negative, see README)
    "energy": "energy_kwh",            # kWh produced during one reading (power x 0.25 h)
}
NUMERIC_FIELDS = (FIELDS["wind"], FIELDS["power"], FIELDS["energy"])


def normalize(raw):
    """Flatten the nested message and rename its fields. Absent fields become None."""
    inner = raw.get("data")
    sources = [raw, inner] if isinstance(inner, dict) else [raw]
    flat = {}
    for source_name, clean_name in FIELD_MAP.items():
        flat[clean_name] = None
        for source in sources:
            if source_name in source:
                flat[clean_name] = source[source_name]
                break
    return flat


# ---------------------------------------------------------------------------
# Cleaning
# ---------------------------------------------------------------------------
_MISSING_STRINGS = {"", "nan", "none", "null", "na", "n/a"}


def is_missing(value):
    """True for None, NaN, +/-Infinity, or text such as '', 'NaN', 'null'."""
    if value is None:
        return True
    if isinstance(value, float) and not math.isfinite(value):
        return True
    if isinstance(value, str) and value.strip().lower() in _MISSING_STRINGS:
        return True
    return False


def to_number(value):
    """Float for a usable measurement, None otherwise (missing, boolean or unreadable)."""
    if is_missing(value) or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if math.isfinite(number) else None


def clean_message(data):
    """Missing values become None (`null` in MongoDB) and measurements become numbers.
    Legitimate values, including 0, are kept."""
    cleaned = {key: (None if is_missing(value) else value) for key, value in data.items()}
    for key in NUMERIC_FIELDS:
        if key in cleaned:
            cleaned[key] = to_number(cleaned[key])
    return cleaned


def parse_ts(value, default=None):
    """Convert a timestamp (ISO 8601, epoch seconds or milliseconds, datetime) to UTC.
    Returns `default` (or the current time) when absent or unreadable."""
    fallback = default if default is not None else datetime.now(timezone.utc)
    try:
        if value is None:
            return fallback
        if isinstance(value, datetime):
            dt = value
        elif isinstance(value, (int, float)) and not isinstance(value, bool):
            if math.isnan(value):
                return fallback
            seconds = value / 1000 if abs(value) > 1e11 else value
            return datetime.fromtimestamp(seconds, tz=timezone.utc)
        else:
            text = str(value).strip()
            try:                                   # epoch written as text
                return parse_ts(float(text), default=fallback)
            except ValueError:
                pass
            dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if dt.tzinfo is None:                      # no timezone => assume UTC
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except (ValueError, OverflowError, OSError):
        return fallback


# ---------------------------------------------------------------------------
# Connections with retry (lazy imports: unit tests need no running service)
# ---------------------------------------------------------------------------
def log(message):
    print(message, flush=True)


def redis_client():
    import redis
    from redis.backoff import ExponentialBackoff
    from redis.retry import Retry
    options = dict(
        decode_responses=True, socket_connect_timeout=2,
        socket_timeout=10,                      # longer than the 5 s blocking read
        # ONE quick retry per command: the node loops retry after that. More retries here
        # multiply with the connect retries and delay a Sentinel failover by minutes.
        retry=Retry(ExponentialBackoff(cap=1, base=0.1), 1),
        retry_on_error=[redis.exceptions.ConnectionError, redis.exceptions.TimeoutError],
    )
    if REDIS_SENTINELS:
        from redis.sentinel import Sentinel
        nodes = [(host, int(port)) for host, port in
                 (item.strip().rsplit(":", 1) for item in REDIS_SENTINELS.split(","))]
        return Sentinel(nodes, socket_timeout=3).master_for(REDIS_SENTINEL_MASTER, **options)
    return redis.Redis(host=REDIS_HOST, port=REDIS_PORT, **options)


def connect_redis(retries=30, delay=2.0):
    import redis
    client = redis_client()
    target = f"sentinel {REDIS_SENTINELS}" if REDIS_SENTINELS else f"{REDIS_HOST}:{REDIS_PORT}"
    for attempt in range(1, retries + 1):
        try:
            client.ping()
            log(f"[redis] connected to {target}")
            return client
        except redis.exceptions.RedisError:     # includes "no primary known yet"
            log(f"[redis] unreachable (attempt {attempt}/{retries})...")
            time.sleep(delay)
    raise SystemExit("Redis unreachable: check that the service is running.")


def without_credentials(uri):
    """MongoDB URI that is safe to log: every host and the database, without the user and
    password. The options after "?" go too, since they can hold secrets as well
    (tlsCertificateKeyFilePassword, AWS_SESSION_TOKEN)."""
    # Not urlsplit: it ends the host part at "#", which pymongo accepts inside a password.
    return re.sub(r"(?<=//)[^/@]*@", "", uri, count=1).partition("?")[0]


def connect_mongo(retries=30, delay=2.0):
    """Return the readings collection (database MONGO_DB, collection MONGO_COLLECTION)."""
    from pymongo import MongoClient
    from pymongo.errors import PyMongoError
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=2000)
    for attempt in range(1, retries + 1):
        try:
            client.admin.command("ping")
            log(f"[mongo] connected to {without_credentials(MONGO_URI)} -> {MONGO_DB}.{MONGO_COLLECTION}")
            return client[MONGO_DB][MONGO_COLLECTION]
        except PyMongoError:
            log(f"[mongo] unreachable (attempt {attempt}/{retries})...")
            time.sleep(delay)
    raise SystemExit("MongoDB unreachable: check that the service is running.")


def ensure_indexes(col, retention_days=None):
    """Compound index for per-turbine and date-range queries, plus an optional TTL index
    that deletes readings `retention_days` after they were received (idempotent).
    0 days removes a TTL index left by an earlier setting, otherwise data would still expire."""
    col.create_index([(FIELDS["turbine"], 1), ("ts", -1)])
    days = RETENTION_DAYS if retention_days is None else retention_days
    seconds = days * 86400 if days > 0 else None
    existing = col.index_information().get("received_at_1")
    if existing and existing.get("expireAfterSeconds") != seconds:
        col.drop_index("received_at_1")
    if seconds:
        col.create_index("received_at", expireAfterSeconds=seconds)


def make_mqtt_client(client_id="", **options):
    """paho-mqtt 2.x client, with credentials when MQTT_USERNAME is set."""
    import paho.mqtt.client as mqtt
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id, **options)
    if MQTT_USERNAME:
        client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)
    return client


def connect_mqtt(client, retries=30, delay=2.0):
    for attempt in range(1, retries + 1):
        try:
            client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
            return
        except OSError:
            log(f"[mqtt] broker unreachable at {MQTT_HOST}:{MQTT_PORT} (attempt {attempt}/{retries})...")
            time.sleep(delay)
    raise SystemExit("MQTT broker unreachable: check that Mosquitto is running.")
