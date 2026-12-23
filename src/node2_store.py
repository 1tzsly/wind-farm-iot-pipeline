
import json
import os

import redis
from pymongo.errors import DuplicateKeyError

import common as c

CONSUMER = os.getenv("CONSUMER_NAME", "node2")
STATS = {"stockes": 0, "doublons": 0, "rejetes": 0}


def to_document(stream, msg_id, fields):
    """Transforme une entrée de stream en document MongoDB (avec une vraie date `ts`)."""
    doc = json.loads(fields["payload"])
    turbine = stream[len(c.STREAM_PREFIX):]
    if c.is_missing(doc.get(c.FIELDS["turbine"])):
        doc[c.FIELDS["turbine"]] = turbine
    received = c.parse_ts(doc.get("received_at"))
    doc["ts"] = c.parse_ts(doc.get(c.FIELDS["timestamp"]), default=received)
    doc["_id"] = f"{stream}:{msg_id}"
    return doc


def store_entry(col, r, stream, msg_id, fields):
    """Écrit UNE entrée dans MongoDB puis l'acquitte (XACK). Retourne True si stockée."""
    try:
        doc = to_document(stream, msg_id, fields)
    except (ValueError, KeyError) as error:          
        STATS["rejetes"] += 1
        c.log(f"[node2] entrée rejetée {stream} {msg_id} : {error}")
        r.xack(stream, c.GROUP, msg_id)
        return False
    try:
        col.insert_one(doc)
        STATS["stockes"] += 1
    except DuplicateKeyError:                        
        STATS["doublons"] += 1
    r.xack(stream, c.GROUP, msg_id)
    return True


def ensure_groups(r):
    """Crée le groupe de consommateurs sur chaque stream (id "0" = lire depuis le début)."""
    for turbine in c.TURBINES:
        try:
            r.xgroup_create(c.stream_name(turbine), c.GROUP, id="0", mkstream=True)
        except redis.exceptions.ResponseError as error:
            if "BUSYGROUP" not in str(error):        
                raise


def drain_pending(col, r, consumer=CONSUMER):
    """Reprend les messages déjà livrés à ce consommateur mais jamais acquittés (crash précédent)."""
    for turbine in c.TURBINES:
        stream = c.stream_name(turbine)
        while True:
            result = r.xreadgroup(c.GROUP, consumer, {stream: "0"}, count=100)
            entries = result[0][1] if result else []
            if not entries:
                break
            for msg_id, fields in entries:
                store_entry(col, r, stream, msg_id, fields)


def consume_once(col, r, consumer=CONSUMER, block_ms=5000):
    """Lit les NOUVEAUX messages de tous les streams et les stocke. Retourne le nombre traité."""
    streams = {c.stream_name(t): ">" for t in c.TURBINES}      
    processed = 0
    for stream, entries in r.xreadgroup(c.GROUP, consumer, streams, count=100, block=block_ms) or []:
        for msg_id, fields in entries:
            store_entry(col, r, stream, msg_id, fields)
            processed += 1
    return processed


def main():
    r = c.connect_redis()
    col = c.connect_mongo()
    col.create_index([(c.FIELDS["turbine"], 1), ("ts", -1)])   
    ensure_groups(r)
    drain_pending(col, r)
    c.log(f"[node2] prêt : consommateur « {CONSUMER} », groupe « {c.GROUP} », streams "
          + ", ".join(c.stream_name(t) for t in c.TURBINES))
    last_logged = 0
    while True:
        consume_once(col, r)
        if STATS["stockes"] - last_logged >= 100:
            last_logged = STATS["stockes"]
            c.log(f"[node2] {STATS['stockes']} mesures stockées dans MongoDB "
                  f"({STATS['doublons']} doublons évités, {STATS['rejetes']} rejetées)")


if __name__ == "__main__":
    main()
