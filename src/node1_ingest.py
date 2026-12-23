"""Node 1 - ingestion: MQTT -> flatten and clean -> one Redis Stream per turbine."""
import json
import time
from datetime import datetime, timezone

import redis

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
    if cleaned[c.FIELDS["power"]] is None:
        cleaned[c.FIELDS["energy"]] = None           # the source sends 0: it is unknown, not zero
    STATS["nulls"] += sum(1 for v in cleaned.values() if v is None)
    cleaned["received_at"] = datetime.now(timezone.utc).isoformat()
    message_id = r.xadd(c.stream_name(turbine), {"payload": json.dumps(cleaned)},
                        maxlen=c.STREAM_MAXLEN, approximate=True)
    STATS["ok"] += 1
    if STATS["ok"] % 100 == 0:
        c.log(f"[node1] {STATS['ok']} messages sent to Redis, "
              f"{STATS['nulls']} missing values -> null, {STATS['invalid']} invalid")
    return message_id


def process(r, topic, payload, retry_delay=1.0):
    """Handle one message, waiting out a Redis outage. Returns once it is safe to acknowledge."""
    while True:
        try:
            handle_message(r, topic, payload)
            return
        except redis.exceptions.RedisError as error:
            c.log(f"[node1] Redis unavailable, message kept: {error}")
            time.sleep(retry_delay)
        except Exception as error:           # one bad message must not stop the node
            c.log(f"[node1] error: {error}")
            return


def main():
    r = c.connect_redis()
    # Fixed client id + persistent session: the broker queues QoS 1 messages while node 1 is down.
    # Manual ack: the broker is told "received" only once the message is in Redis.
    client = c.make_mqtt_client("node1-ingest", clean_session=False, manual_ack=True)

    def on_connect(client, userdata, flags, rc, properties=None):
        # also runs after an automatic reconnect, so the subscription is restored
        c.log(f"[node1] connected to the broker ({rc}), subscribing to {c.MQTT_TOPIC}")
        client.subscribe(c.MQTT_TOPIC, qos=1)

    def on_message(client, userdata, msg):
        process(r, msg.topic, msg.payload)
        client.ack(msg.mid, msg.qos)

    client.on_connect = on_connect
    client.on_message = on_message
    c.connect_mqtt(client)
    client.loop_forever()


if __name__ == "__main__":
    main()
