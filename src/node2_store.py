"""Node 2 - storage: Redis consumer group -> MongoDB, acknowledged only after the write."""
import json
import os
import time
from datetime import timezone

import redis
from bson.errors import InvalidDocument
from pymongo.errors import DuplicateKeyError, OperationFailure, PyMongoError

import common as c

UNREADABLE = c.parse_ts(0).replace(year=1, tzinfo=timezone.utc)
CONSUMER = os.getenv("CONSUMER_NAME", "node2")
CLAIM_IDLE_MS = 60_000      # a message left unacknowledged this long belongs to a dead consumer
NESTED_TOO_DEEP = 15        # MongoDB error code "Overflow": this document can never be stored
STATS = {"stored": 0, "duplicates": 0, "rejected": 0}


def to_document(stream, msg_id, fields):
    """Turn a stream entry into a MongoDB document with a real `ts` date."""
    doc = json.loads(fields["payload"])
    turbine = stream[len(c.STREAM_PREFIX):]
    if c.is_missing(doc.get(c.FIELDS["turbine"])):
        doc[c.FIELDS["turbine"]] = turbine
    received = c.parse_ts(doc.get("received_at"))
    doc["received_at"] = received              # a real date, needed by the TTL index
    source_time = doc.get(c.FIELDS["timestamp"])
    doc["ts"] = c.parse_ts(source_time, default=received)
    # One reading per turbine per instant: a redelivered or re-published message is a duplicate.
    # Without a readable source time, fall back to the Redis entry id.
    if c.parse_ts(source_time, default=UNREADABLE) != UNREADABLE:
        doc["_id"] = f"{doc[c.FIELDS['turbine']]}|{doc['ts'].isoformat()}"
    else:
        doc["_id"] = f"{stream}:{msg_id}"
    return doc


def reject(r, stream, msg_id, error):
    """An entry that can never be stored is acknowledged so it does not block the stream."""
    STATS["rejected"] += 1
    c.log(f"[node2] entry rejected {stream} {msg_id}: {error!r:.300}")
    r.xack(stream, c.GROUP, msg_id)
    return False


def store_entry(col, r, stream, msg_id, fields):
    """Write ONE entry to MongoDB, then XACK it. Returns False if the entry is unusable.
    A MongoDB outage raises before the XACK, so the entry stays pending."""
    try:
        doc = to_document(stream, msg_id, fields)    # TypeError: entry trimmed from the stream
    except (ValueError, KeyError, TypeError, AttributeError) as error:
        return reject(r, stream, msg_id, error)
    try:
        col.insert_one(doc)
        STATS["stored"] += 1
    except DuplicateKeyError:
        STATS["duplicates"] += 1
    except (InvalidDocument, OverflowError, UnicodeEncodeError) as error:  # not representable in BSON
        return reject(r, stream, msg_id, error)
    except OperationFailure as error:
        if error.code != NESTED_TOO_DEEP:        # permissions, full disk...: the entry itself is fine
            raise
        return reject(r, stream, msg_id, error)
    r.xack(stream, c.GROUP, msg_id)
    return True


def ensure_groups(r):
    """Create the consumer group on every stream (MKSTREAM creates a missing stream;
    id "0" reads it from the beginning)."""
    for turbine in c.TURBINES:
        try:
            r.xgroup_create(c.stream_name(turbine), c.GROUP, id="0", mkstream=True)
        except redis.exceptions.ResponseError as error:
            if "BUSYGROUP" not in str(error):          # group already exists
                raise


def claim_stale(r, consumer=CONSUMER, min_idle_ms=CLAIM_IDLE_MS):
    """Take over messages abandoned by another consumer of the group (XAUTOCLAIM)."""
    for turbine in c.TURBINES:
        start = "0-0"
        while True:
            start = r.xautoclaim(c.stream_name(turbine), c.GROUP, consumer,
                                 min_idle_time=min_idle_ms, start_id=start, justid=False)[0]
            if start == "0-0":
                break


def drain_pending(col, r, consumer=CONSUMER):
    """Process messages already delivered to this consumer but never acknowledged."""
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
    """Read NEW messages from every stream and store them. Returns how many were handled."""
    streams = {c.stream_name(t): ">" for t in c.TURBINES}
    processed = 0
    for stream, entries in r.xreadgroup(c.GROUP, consumer, streams, count=100, block=block_ms) or []:
        for msg_id, fields in entries:
            store_entry(col, r, stream, msg_id, fields)
            processed += 1
    return processed


def run_cycle(col, r, ready, consumer=CONSUMER, block_ms=5000, retry_delay=2.0):
    """One iteration of the main loop. Returns False when recovery is needed next time."""
    try:
        if not ready:
            c.ensure_indexes(col)
            ensure_groups(r)
            claim_stale(r, consumer)
            drain_pending(col, r, consumer)
        consume_once(col, r, consumer, block_ms)
        return True
    except (redis.exceptions.ConnectionError, redis.exceptions.TimeoutError, PyMongoError) as error:
        c.log(f"[node2] service unavailable, retrying: {error}")
    except redis.exceptions.ResponseError as error:
        if "NOGROUP" not in str(error):                # stream or group deleted while running
            raise
        c.log("[node2] consumer group missing, recreating it")
    time.sleep(retry_delay)
    return False


def main():
    r = c.connect_redis()
    col = c.connect_mongo()
    c.log(f"[node2] consumer '{CONSUMER}' in group '{c.GROUP}', streams "
          + ", ".join(c.stream_name(t) for t in c.TURBINES))
    ready, last_logged = False, 0
    while True:
        ready = run_cycle(col, r, ready)
        if STATS["stored"] - last_logged >= 100:
            last_logged = STATS["stored"]
            c.log(f"[node2] {STATS['stored']} readings stored in MongoDB "
                  f"({STATS['duplicates']} duplicates skipped, {STATS['rejected']} rejected)")


if __name__ == "__main__":
    main()
