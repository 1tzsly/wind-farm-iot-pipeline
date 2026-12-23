# Wind Farm IoT Pipeline: MQTT → Redis Streams → MongoDB

A containerised streaming pipeline for a 3-turbine wind farm. Simulated turbines publish JSON over MQTT,
an ingestion service cleans it into **Redis Streams**, a storage service persists it to **MongoDB** through a
**consumer group**, and aggregation pipelines compute four production KPIs.

[![CI](https://github.com/1tzsly/wind-farm-nosql-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/1tzsly/wind-farm-nosql-pipeline/actions/workflows/ci.yml)

`Python` · `MQTT (Mosquitto)` · `Redis Streams + Sentinel` · `MongoDB replica set` · `Streamlit` · `Docker Compose` · `pytest`

```bash
docker compose up --build
```

Academic project (NoSQL module, OFPPT/CMC). All data is synthetic.

![Live KPI dashboard](docs/images/dashboard.png)

## Highlights

- **Survives outages:** turbines publish with MQTT QoS 1, the broker queues for node 1 (persistent session), and each hop acknowledges only after the next one has the data.
- **High availability:** an optional Redis Sentinel and MongoDB replica set stack fails over automatically.
- **No duplicates:** one document per turbine and instant, so redelivered or replayed messages are ignored.
- **Honest KPIs:** unknown values stay `null`; energy is reported as measured, plus an estimate that fills the gaps.
- **Operated like a service:** broker logins with per-topic permissions, health checks, data expiry, a live dashboard and CI.

## Architecture

```mermaid
flowchart TB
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
    M --> D["Dashboard<br/>Streamlit"]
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

That starts the broker, both databases, nodes 1 and 2, the turbine simulator (one simulated day every 20 s) and the
dashboard on <http://localhost:8501>. Then, in a second terminal:

```bash
docker compose run --rm node3-queries                              # KPI 1 per hour
docker compose run --rm node3-queries python node3_queries.py --unit day
docker compose run --rm --build tests                              # test suite
docker compose down                                                # add -v to erase the data
```

<details>
<summary><b>Configuration</b></summary>

The broker requires a login. The defaults are local demo passwords; copy [`.env.example`](.env.example) to `.env`
to change them. `MQTT_ANONYMOUS=true` accepts publishers that cannot log in (for example external course scripts),
and `RETENTION_DAYS` sets how long readings are kept (90 by default, 0 = forever).

</details>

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

![Stored document and indexes](docs/images/mongodb-document.svg)

| Field | Meaning |
|---|---|
| `wind_speed` | m/s |
| `power_kw` | kW, can be negative (idle turbine or anomaly) |
| `energy_kwh` | energy of this 15-minute reading (power × 0.25 h), not a cumulative meter; `null` when power is unknown |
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
              energy_kwh: { $sum: "$energy_kwh" },       // measured
              average: { $avg: "$energy_kwh" }, readings: { $sum: 1 } } },
  { $set: { estimated_kwh: { $multiply: [{ $ifNull: ["$average", 0] }, "$readings"] } } },
  { $sort: { "_id.turbine": 1, "_id.day": 1 } } ]
```

The source reports 0 kWh when power is missing. The pipeline stores `null` instead, then estimates each missing
reading as that turbine's average for the day. `coverage` in the output shows how much was actually measured.

### KPI 4: total exported energy

The KPI 3 daily groups, regrouped by turbine:

```js
[ /* KPI 3 $group and $set */
  { $group: { _id: "$_id.turbine", energy_kwh: { $sum: "$energy_kwh" },
              estimated_kwh: { $sum: "$estimated_kwh" } } },
  { $sort: { _id: 1 } } ]
```

### Indexing

A compound index `{turbine_id: 1, ts: -1}` serves queries filtered by turbine and date range. Each KPI accepts
those filters, and the tests check with `explain` that the filtered pipelines use the index:

```bash
docker compose run --rm node3-queries python node3_queries.py --turbine T101 --since 2027-01-01 --until 2027-01-03
```

Without a filter a KPI reads the whole history, so the index does not speed it up. A second, TTL index on
`received_at` expires old readings.

## Results

Output from one run of the pipeline:

![KPI 1 and 2](docs/images/kpi-wind-efficiency.svg)

![KPI 3 and 4](docs/images/kpi-energy.svg)

## Fault tolerance

| Failure | What protects the data |
|---|---|
| Node 1 down | The broker queues QoS 1 messages for its persistent session, on disk |
| Redis down | Node 1 holds the message and does not acknowledge it until `XADD` succeeds |
| Node 2 or MongoDB down | Entries stay in the stream until `XACK` |
| Redelivery | The `_id` (turbine + timestamp) makes the write idempotent |

A real run: 300 readings published while ingestion is down, then 150 while Redis is down.

![Outage test](docs/images/fault-tolerance.svg)

The consumer group keeps track of what has been processed:

![Redis consumer group state](docs/images/redis-group.svg)

## High availability

```bash
docker compose -f docker-compose.yml -f docker-compose.ha.yml up --build
```

This adds two MongoDB members (replica set `rs0`, majority writes), a Redis replica and three Sentinels. Killing
both primaries while the turbines publish:

![Failover test](docs/images/failover.svg)

Everything runs on one machine, so this shows failover, not protection against losing that machine.

## Tests

```bash
docker compose run --rm --build tests
```

| File | Covers |
|---|---|
| [`tests/test_cleaning.py`](tests/test_cleaning.py) | Flattening, missing and invalid values, timestamp formats, rejected messages |
| [`tests/test_streams.py`](tests/test_streams.py) | Consumer groups, `XACK`, duplicates, Redis and MongoDB outages, dead consumer, unusable entries |
| [`tests/test_kpi_pipelines.py`](tests/test_kpi_pipelines.py) | The four KPIs against hand-computed values, gap estimates, date filters, index usage, TTL |

Integration tests use a throwaway database and their own stream prefix, so they never touch pipeline data.
Without Docker: `pip install -r requirements-dev.txt` then `pytest` (integration tests are skipped when Redis
and MongoDB are not reachable). GitHub Actions runs the suite and an end-to-end smoke test on every push.

## Design decisions

- **Redis Streams rather than Pub/Sub.** Pub/Sub drops messages nobody is listening to. A stream keeps them and
  supports consumer groups and acknowledgements.
- **MongoDB for storage.** Readings are already JSON, the schema can evolve, and the aggregation framework covers
  all four KPIs.
- **A regular collection, not a time-series one.** MongoDB time-series collections do not enforce unique ids, which
  would give up duplicate protection.
- **Streamlit for the dashboard.** It reuses the KPI pipelines directly; Grafana's MongoDB data source is a paid plugin.
- **Redis as a buffer, not an archive.** Streams are capped at about 100,000 entries each (`STREAM_MAXLEN`);
  an outage long enough to exceed that loses the oldest messages.

## Scope

Built as a local demo. A production deployment would add TLS on the broker, passwords on Redis and MongoDB (their
ports are bound to `127.0.0.1` only), members spread across machines, and MongoDB sharding once the data outgrows
one server. Redis replication is asynchronous, so a primary that dies can take its last writes with it.

## Running without Docker

Install Mosquitto, Redis (on Windows: Memurai, WSL2 or Docker) and MongoDB. Set `MQTT_USERNAME` and
`MQTT_PASSWORD` if your broker requires them, then:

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
dashboard/      Streamlit app
mosquitto/      broker setup script
tests/          unit and integration tests
docs/           mongosh queries and README images
docker-compose.yml, docker-compose.ha.yml, Dockerfile
```
