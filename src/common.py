import math
import os
import time
from datetime import datetime, timezone

# ---------------------------------------------------------------------------
# Connexions (variables d'environnement ; valeurs par défaut = machine locale)
# ---------------------------------------------------------------------------
MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
TOPIC_PREFIX = "wind/turbine/data/"          # + T101, T102, T103
MQTT_TOPIC = os.getenv("MQTT_TOPIC", TOPIC_PREFIX + "#")

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "wind_farm")
MONGO_COLLECTION = os.getenv("MONGO_COLLECTION", "readings")

# ---------------------------------------------------------------------------
# Répartition des données : UN stream Redis par éolienne (clé de partition = turbine_id)
# ---------------------------------------------------------------------------
TURBINES = [t.strip() for t in os.getenv("TURBINES", "T101,T102,T103").split(",")]
STREAM_PREFIX = "wind:"
GROUP = "storage"                             # groupe de consommateurs du nœud 2
STREAM_MAXLEN = int(os.getenv("STREAM_MAXLEN", "100000"))   # Redis = tampon, pas archive


def stream_name(turbine):
    return f"{STREAM_PREFIX}{turbine}"


# ---------------------------------------------------------------------------
# Format des messages des éoliennes (scripts du formateur) -> format propre pour MongoDB
#
# Message reçu :
#   {"turbine_id": "T101", "# row": 7,
#    "data": {"# Date and time": "2026-11-28 14:03:22.123", "Wind speed (m/s)": 5.1,
#             "Energy Export (kWh)": 12.3, "Power (kW)": 49.2}}
#
# Les noms d'origine contiennent des espaces, des parenthèses et des « # » : pénibles à
# requêter. Le nœud 1 les renomme (normalize) et aplatit le sous-objet "data".
# >>> Si un autre message contient d'autres champs : ajoute UNE ligne dans FIELD_MAP <<<
# ---------------------------------------------------------------------------
FIELD_MAP = {                          # nom dans le message reçu -> nom propre
    "turbine_id": "turbine_id",
    "# row": "row",
    "# Date and time": "timestamp",
    "Wind speed (m/s)": "wind_speed",
    "Power (kW)": "power_kw",
    "Energy Export (kWh)": "energy_kwh",
}

# Noms propres, utilisés par les nœuds 2 et 3 (ne pas modifier)
FIELDS = {
    "turbine": "turbine_id",
    "row": "row",
    "timestamp": "timestamp",
    "wind": "wind_speed",              # m/s
    "power": "power_kw",               # kW (peut être négatif : voir README)
    "energy": "energy_kwh",            # kWh produits par mesure (= puissance x 0,25 h chez le formateur)
}


def normalize(raw):
    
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
# Nettoyage
# ---------------------------------------------------------------------------
_MISSING_STRINGS = {"", "nan", "none", "null", "na", "n/a"}


def is_missing(value):
    """True si la valeur est manquante : None, NaN (float) ou texte 'NaN', 'null', ''..."""
    if value is None:
        return True
    if isinstance(value, float) and math.isnan(value):
        return True
    if isinstance(value, str) and value.strip().lower() in _MISSING_STRINGS:
        return True
    return False


def clean_message(data):
    """Remplace chaque valeur manquante par None (qui deviendra `null` en JSON puis dans MongoDB).
    Les valeurs légitimes, y compris 0, sont conservées."""
    return {key: (None if is_missing(value) else value) for key, value in data.items()}


def parse_ts(value, default=None):
    """Convertit un horodatage (ISO 8601, epoch en secondes ou millisecondes, datetime)
    en datetime UTC. Retourne `default` (ou l'heure actuelle) si absent ou illisible."""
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
            try:                                   # "1700000000" (epoch écrit en texte)
                return parse_ts(float(text), default=fallback)
            except ValueError:
                pass
            dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if dt.tzinfo is None:                      # sans fuseau => on suppose UTC
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except (ValueError, OverflowError, OSError):
        return fallback


# ---------------------------------------------------------------------------
# Connexions avec réessais (imports différés : pas de dépendance au chargement)
# ---------------------------------------------------------------------------
def log(message):
    print(message, flush=True)


def connect_redis(retries=30, delay=2.0):
    import redis
    client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    for attempt in range(1, retries + 1):
        try:
            client.ping()
            log(f"[redis] connecté à {REDIS_HOST}:{REDIS_PORT}")
            return client
        except (redis.exceptions.ConnectionError, redis.exceptions.TimeoutError):
            log(f"[redis] injoignable (essai {attempt}/{retries})...")
            time.sleep(delay)
    raise SystemExit("Redis injoignable : vérifie que le service est démarré.")


def connect_mongo(retries=30, delay=2.0):
    """Retourne la collection MongoDB (base MONGO_DB, collection MONGO_COLLECTION)."""
    from pymongo import MongoClient
    from pymongo.errors import PyMongoError
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=2000)
    for attempt in range(1, retries + 1):
        try:
            client.admin.command("ping")
            log(f"[mongo] connecté à {MONGO_URI} -> {MONGO_DB}.{MONGO_COLLECTION}")
            return client[MONGO_DB][MONGO_COLLECTION]
        except PyMongoError:
            log(f"[mongo] injoignable (essai {attempt}/{retries})...")
            time.sleep(delay)
    raise SystemExit("MongoDB injoignable : vérifie que le service est démarré.")


def make_mqtt_client(client_id=""):
    """Compatible paho-mqtt 1.x et 2.x."""
    import paho.mqtt.client as mqtt
    if hasattr(mqtt, "CallbackAPIVersion"):                          # paho-mqtt >= 2.0
        return mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id)
    return mqtt.Client(client_id=client_id)                          # paho-mqtt 1.x


def connect_mqtt(client, retries=30, delay=2.0):
    for attempt in range(1, retries + 1):
        try:
            client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
            return
        except OSError:
            log(f"[mqtt] broker injoignable sur {MQTT_HOST}:{MQTT_PORT} (essai {attempt}/{retries})...")
            time.sleep(delay)
    raise SystemExit("Broker MQTT injoignable : vérifie que Mosquitto est « Running ».")
