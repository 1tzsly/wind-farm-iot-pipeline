
import json
from datetime import datetime, timezone

import common as c

STATS = {"ok": 0, "invalides": 0, "valeurs_nettoyees": 0}


def handle_message(r, topic, payload):
  
    try:
        data = json.loads(payload)            
        if not isinstance(data, dict):
            raise ValueError("le JSON n'est pas un objet")
    except ValueError as error:               
        STATS["invalides"] += 1
        c.log(f"[node1] message ignoré sur {topic} : {error}")
        return None

    turbine = topic.rsplit("/", 1)[-1]        
    flat = c.normalize(data)
    if c.is_missing(flat[c.FIELDS["turbine"]]):
        flat[c.FIELDS["turbine"]] = turbine

    cleaned = c.clean_message(flat)
    STATS["valeurs_nettoyees"] += sum(1 for v in cleaned.values() if v is None)
    cleaned["received_at"] = datetime.now(timezone.utc).isoformat()   
    message_id = r.xadd(c.stream_name(turbine), {"payload": json.dumps(cleaned)},
                        maxlen=c.STREAM_MAXLEN, approximate=True)
    STATS["ok"] += 1
    return message_id


def main():
    r = c.connect_redis()
    client = c.make_mqtt_client("node1-ingest")

    def on_connect(client, userdata, flags, rc, properties=None):
        c.log(f"[node1] connecté au broker ({rc}), abonnement à {c.MQTT_TOPIC}")
        client.subscribe(c.MQTT_TOPIC)

    def on_message(client, userdata, msg):
        try:
            handle_message(r, msg.topic, msg.payload)
        except Exception as error:           
            c.log(f"[node1] erreur : {error}")
        if STATS["ok"] and STATS["ok"] % 100 == 0:
            c.log(f"[node1] {STATS['ok']} messages envoyés vers Redis, "
                  f"{STATS['valeurs_nettoyees']} valeurs manquantes -> null, {STATS['invalides']} invalides")

    client.on_connect = on_connect
    client.on_message = on_message
    c.connect_mqtt(client)
    client.loop_forever()


if __name__ == "__main__":
    main()
