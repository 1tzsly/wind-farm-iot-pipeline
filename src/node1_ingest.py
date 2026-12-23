"""Node 1 - ingestion: MQTT -> flatten and clean -> one Redis Stream per turbine."""
import json
from datetime import datetime, timezone

import common as c

STATS = {"ok": 0, "invalid": 0, "nulls": 0}


def reject(topic, reason):
    STATS["invalid"] += 1
    c.log(f"[node1] message ignored on {topic}: {reason}")


def handle_message(r, topic, payload):
    """Process one MQTT message. Returns the Redis entry id, or None if rejected."""
    turbine = topic.rsplit("/", 1)[-1]
    if turbine not in c.TURBINES:          # nobody consumes a stream for an unknown turbine
        return reject(topic, "unknown turbine")
    try:
        data = json.loads(payload)
        if not isinstance(data, dict):
            raise ValueError("JSON is not an object")
    except (ValueError, RecursionError) as error:
        return reject(topic, error)

    cleaned = c.clean_message(c.normalize(data))
    cleaned[c.FIELDS["turbine"]] = turbine           # the topic is the partition key
    STATS["nulls"] += sum(1 for v in cleaned.values() if v is None)
    cleaned["received_at"] = datetime.now(timezone.utc).isoformat()
    message_id = r.xadd(c.stream_name(turbine), {"payload": json.dumps(cleaned)},
                        maxlen=c.STREAM_MAXLEN, approximate=True)
    STATS["ok"] += 1
    if STATS["ok"] % 100 == 0:
        c.log(f"[node1] {STATS['ok']} messages sent to Redis, "
              f"{STATS['nulls']} missing values -> null, {STATS['invalid']} invalid")
    return message_id


def main():
    r = c.connect_redis()
    client = c.make_mqtt_client("node1-ingest")

    def on_connect(client, userdata, flags, rc, properties=None):
        # also runs after an automatic reconnect, so the subscription is restored
        c.log(f"[node1] connected to the broker ({rc}), subscribing to {c.MQTT_TOPIC}")
        client.subscribe(c.MQTT_TOPIC)

    def on_message(client, userdata, msg):
        try:
            handle_message(r, msg.topic, msg.payload)
        except Exception as error:           # one bad message must not stop the node
            c.log(f"[node1] error: {error}")

    client.on_connect = on_connect
    client.on_message = on_message
    c.connect_mqtt(client)
    client.loop_forever()


if __name__ == "__main__":
    main()
