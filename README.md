# Wind Farm IoT Pipeline: MQTT → Redis Streams → MongoDB

A containerised streaming pipeline for a 3-turbine wind farm. Simulated turbines publish JSON over MQTT,
an ingestion service cleans it into **Redis Streams**, a storage service persists it to **MongoDB** through a
**consumer group**, and aggregation pipelines compute four production KPIs.

`Python` · `MQTT (Mosquitto)` · `Redis Streams` · `MongoDB` · `Docker Compose` · `pytest`

```bash
docker compose up --build
```

Academic project (NoSQL module, OFPPT/CMC). All data is synthetic.

## Highlights

- **No data loss when storage goes down:** messages wait in Redis and are acknowledged (`XACK`) only after MongoDB has the write.
- **Idempotent writes:** the Redis entry id is part of the MongoDB `_id`, so a replayed message cannot be stored twice.
- **Self-healing consumer:** recreates missing streams and groups (`MKSTREAM`), retries with backoff, and reclaims messages left by a dead consumer (`XAUTOCLAIM`).
- **Clean data:** nested JSON is flattened; `null`, `NaN`, `Infinity` and unreadable values become `null`, while `0` stays `0`.
- **Tested:** unit tests for cleaning, integration tests on real Redis and MongoDB with hand-checked KPI values.

## Architecture

```mermaid
flowchart LR
    subgraph Turbines
        T1[T101]
        T2[T102]
        T3[T103]
    end
    T1 & T2 & T3 -- "JSON / MQTT" --> B((Mosquitto))
    B --> N1["Node 1: ingestion<br/>flatten and clean"]
    N1 -- XADD --> R[("Redis Streams<br/>one per turbine")]
    R -- XREADGROUP --> N2["Node 2: storage"]
    N2 -- insert --> M[("MongoDB<br/>wind_farm.readings")]
    N2 -. "XACK after the write" .-> R
    M --> N3["Node 3: KPI queries<br/>aggregation pipelines"]
```

| Node | File | Responsibility |
|---|---|---|
| 1. Ingestion | [`src/node1_ingest.py`](src/node1_ingest.py) | Subscribe to MQTT, flatten and clean, append to the turbine's stream |
| 2. Storage | [`src/node2_store.py`](src/node2_store.py) | Consume the streams as a group, write to MongoDB, acknowledge |
| 3. Analytics | [`src/node3_queries.py`](src/node3_queries.py) | Compute the four KPIs |

The turbine id is the partition key (`wind:T101`, `wind:T102`, `wind:T103`). The three nodes share nothing but
Redis and MongoDB. This is a logical distribution on one host, not a multi-machine cluster.

## Quick start

Requirement: Docker Desktop (or Docker Engine with Compose v2).

```bash
git clone https://github.com/1tzsly/wind-farm-nosql-pipeline.git
cd wind-farm-nosql-pipeline
docker compose up --build
```

That starts the broker, both databases, nodes 1 and 2, and the turbine simulator (one simulated day every 20 s).
Then, in a second terminal:

```bash
docker compose run --rm node3-queries                              # KPI 1 per hour
docker compose run --rm node3-queries python node3_queries.py --unit day
docker compose run --rm --build tests                              # test suite
docker compose down                                                # add -v to erase the data
```

<details>
<summary><b>Troubleshooting</b></summary>

- **`port 1883 ... bind` error:** a local Mosquitto service already uses the port. Choose another host port
  (PowerShell: `$env:MQTT_HOST_PORT = "18830"`, bash: `export MQTT_HOST_PORT=18830`). `REDIS_HOST_PORT` and
  `MONGO_HOST_PORT` work the same way.
- **`invalid file request Dockerfile` on Windows:** the folder is synced by OneDrive (common for Desktop and
  Documents). Clone the project outside OneDrive, for example `C:\dev`.

</details>

## Data flow, step by step

**1. MQTT message** published on `wind/turbine/data/T101`. Names contain spaces, brackets and `#`, and the
measurements are nested:

![Raw MQTT message](docs/images/mqtt-message.svg)

**2. Redis stream entry** after node 1: flat, renamed, with missing values as `null`.

```json
{"turbine_id": "T101", "row": 1, "timestamp": "2027-01-01 00:15:00.000",
 "wind_speed": null, "power_kw": null, "energy_kwh": 0.0,
 "received_at": "2026-12-23T13:40:46.496019+00:00"}
```

**3. MongoDB document** after node 2: one document per reading, with a real date `ts` and a deterministic `_id`.

![Documents in MongoDB Compass](docs/images/mongodb-documents.png)

| Field | Meaning |
|---|---|
| `wind_speed` | m/s |
| `power_kw` | kW, can be negative (idle turbine or anomaly) |
| `energy_kwh` | energy of this 15-minute reading (power × 0.25 h), not a cumulative meter |
| `ts` | timestamp as a date; source times have no timezone and are treated as UTC |

## KPIs and aggregation pipelines

Full code: [`src/node3_queries.py`](src/node3_queries.py), also available for `mongosh` in
[`docs/queries.mongosh.js`](docs/queries.mongosh.js). `$avg` and `$sum` skip `null` values.

### KPI 1: average wind speed per turbine and hour (or day)

```js
[ { $group: { _id: { turbine: "$turbine_id",
                     period: { $dateToString: { format: "%Y-%m-%d %H:00", date: "$ts" } } },
              avg_wind: { $avg: "$wind_speed" }, readings: { $sum: 1 } } },
  { $sort: { "_id.turbine": 1, "_id.period": 1 } } ]
```

### KPI 2: production efficiency (power ÷ wind speed)

```js
[ { $match: { wind_speed: { $gt: 0 }, power_kw: { $gt: 0 } } },   // no division by zero, real production only
  { $group: { _id: "$turbine_id",
              efficiency: { $avg: { $divide: ["$power_kw", "$wind_speed"] } }, readings: { $sum: 1 } } },
  { $sort: { _id: 1 } } ]
```

### KPI 3: energy produced per turbine and day

```js
[ { $group: { _id: { turbine: "$turbine_id",
                     day: { $dateToString: { format: "%Y-%m-%d", date: "$ts" } } },
              energy_kwh: { $sum: "$energy_kwh" }, readings: { $sum: 1 } } },
  { $sort: { "_id.turbine": 1, "_id.day": 1 } } ]
```

### KPI 4: total exported energy

```js
[ { $group: { _id: "$turbine_id", energy_kwh: { $sum: "$energy_kwh" } } },
  { $sort: { _id: 1 } } ]      // the farm total is the sum of these rows
```

### Indexing

A compound index `{turbine_id: 1, ts: -1}` serves queries filtered by turbine and date range. Each KPI accepts
those filters, and the tests check with `explain` that the filtered pipelines use the index:

```bash
docker compose run --rm node3-queries python node3_queries.py --turbine T101 --since 2027-01-01 --until 2027-01-03
```

Without a filter a KPI reads the whole history, so the index does not speed it up.

![Compound index in MongoDB Compass](docs/images/mongodb-index.png)

## Results

Output from one run of the pipeline:

![KPI 1 and 2](docs/images/kpi-wind-efficiency.svg)

![KPI 3 and 4](docs/images/kpi-energy.svg)

## Fault tolerance

Stop the storage node while turbines keep publishing, then start it again:

![Stopping and restarting node 2](docs/images/fault-tolerance.svg)

The consumer group keeps track of what has been processed:

![Redis consumer group state](docs/images/redis-group.svg)

## Tests

```bash
docker compose run --rm --build tests
```

| File | Covers |
|---|---|
| [`tests/test_cleaning.py`](tests/test_cleaning.py) | Flattening, missing and invalid values, timestamp formats, rejected messages |
| [`tests/test_streams.py`](tests/test_streams.py) | Consumer groups, `XACK`, duplicates, MongoDB outage, dead consumer, unusable entries |
| [`tests/test_kpi_pipelines.py`](tests/test_kpi_pipelines.py) | The four KPIs against hand-computed values, date filters, index usage |

Integration tests use a throwaway database and their own stream prefix, so they never touch pipeline data.
Without Docker: `pip install -r requirements-dev.txt` then `pytest` (integration tests are skipped when Redis
and MongoDB are not reachable).

## Design decisions

- **Redis Streams rather than Pub/Sub.** Pub/Sub drops messages nobody is listening to. A stream keeps them and
  supports consumer groups and acknowledgements.
- **MongoDB for storage.** Readings are already JSON, the schema can evolve, and the aggregation framework covers
  all four KPIs.
- **Redis as a buffer, not an archive.** Streams are capped at about 100,000 entries each (`STREAM_MAXLEN`);
  an outage long enough to exceed that loses the oldest messages.

## Limitations and next steps

- MQTT uses QoS 0 and an anonymous broker (bound to `127.0.0.1`): messages sent while node 1 is down are lost.
  Next step: QoS 1, persistent sessions and authentication.
- Single Redis and MongoDB instances, without replication or sharding.
- The source sets energy to 0 when power is missing, so KPI 3 and 4 slightly underestimate.
- Restarting the simulator replays the same simulated dates, which adds readings to those days.
  Run `docker compose down -v` for a clean demo.
- Ideas: a MongoDB time-series collection, TTL expiry, a Grafana dashboard, CI with GitHub Actions.

## Running without Docker

Install Mosquitto, Redis (on Windows: Memurai, WSL2 or Docker) and MongoDB, then:

```bash
python -m venv .venv
.venv\Scripts\activate          # Linux/macOS: source .venv/bin/activate
pip install -r requirements.txt
cd src
python node1_ingest.py          # terminal 1
python node2_store.py           # terminal 2
python generator.py --interval 0.2 --sim-step-min 15    # terminal 3
python node3_queries.py         # terminal 4
```

## Project structure

```text
src/            common.py, generator.py, node1_ingest.py, node2_store.py, node3_queries.py
tests/          unit and integration tests
docs/           mongosh queries and README images
docker-compose.yml, Dockerfile, mosquitto.conf
```
