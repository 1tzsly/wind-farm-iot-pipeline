# Wind Farm IoT Pipeline: MQTT → Redis Streams → MongoDB

A containerised streaming pipeline for a 3-turbine wind farm. Simulated turbines publish JSON over MQTT,
an ingestion service cleans it into **Redis Streams**, a storage service persists it to **MongoDB** through a
**consumer group**, and aggregation pipelines compute four production KPIs.

[![CI](https://github.com/1tzsly/wind-farm-iot-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/1tzsly/wind-farm-iot-pipeline/actions/workflows/ci.yml)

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
- **Honest KPIs:** unknown values stay `null`; energy is reported as measured, plus an estimate that fills in readings with no power value.
- **Operated like a service:** broker logins with per-topic permissions, health checks, data expiry, a live dashboard and CI.

## Architecture

```mermaid
flowchart TB
    T["Turbines T101, T102, T103<br/>simulator"]
    B(["Mosquitto broker<br/>logins, topic permissions, queue on disk"])
    N1["Node 1: ingestion<br/>validate, flatten, clean"]
    subgraph R["Redis Streams, one per turbine"]
        direction LR
        S1[("wind:T101")] ~~~ S2[("wind:T102")] ~~~ S3[("wind:T103")]
    end
    N2["Node 2: storage<br/>consumer group"]
    M[("MongoDB<br/>wind_farm.readings")]
    N3["Node 3: KPI queries<br/>command line"]
    D["Dashboard<br/>Streamlit"]

    T -- "JSON over MQTT, QoS 1" --> B
    B -- "wind/turbine/data/#" --> N1
    N1 -- "XADD" --> R
    R -- "XREADGROUP" --> N2
    N2 -- "insert, one _id per reading" --> M
    M -- "4 aggregation pipelines" --> N3 & D
    N1 -. "acknowledge after XADD" .-> B
    N2 -. "XACK after the insert" .-> R

    classDef device fill:#fff3d6,stroke:#c98500,color:#3d2900
    classDef service fill:#dcebff,stroke:#2f6fbf,color:#0b2545
    classDef store fill:#dff5e3,stroke:#2e8b57,color:#0d3320
    class T,B device
    class N1,N2,N3,D service
    class S1,S2,S3,M store
```

Solid arrows carry data, dashed arrows are acknowledgements: each hop confirms a message only once the next one has it.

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
git clone https://github.com/1tzsly/wind-farm-iot-pipeline.git
cd wind-farm-iot-pipeline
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

Something not working? See [Troubleshooting](#troubleshooting).

<details>
<summary><b>Configuration</b></summary>

The broker requires a login. The defaults are local demo passwords; copy [`.env.example`](.env.example) to `.env`
to change them. `MQTT_ANONYMOUS=true` accepts publishers that cannot log in (for example external course scripts),
and `RETENTION_DAYS` sets how long readings are kept (90 by default, 0 = forever).

</details>

## Sample MQTT payloads

One JSON message per turbine and 15-minute interval, published on `wind/turbine/data/<turbine id>`. Names contain
spaces, brackets and `#`, and the measurements are nested, so node 1 renames and flattens them.

A normal reading:

```json
{
  "turbine_id": "T101",
  "# row": 1,
  "data": {
    "# Date and time": "2026-06-01 00:15:00.000",
    "Wind speed (m/s)": 10.0,
    "Energy Export (kWh)": 250.0,
    "Power (kW)": 1000.0
  }
}
```

A sensor gap (the source reports 0 kWh, although the energy is unknown), then an idle turbine drawing power:

```json
{"turbine_id": "T101", "# row": 2, "data": {"# Date and time": "2026-06-01 00:30:00.000", "Wind speed (m/s)": null, "Energy Export (kWh)": 0.0, "Power (kW)": null}}
{"turbine_id": "T101", "# row": 3, "data": {"# Date and time": "2026-06-01 01:00:00.000", "Wind speed (m/s)": 4.0, "Energy Export (kWh)": 0.0, "Power (kW)": -8.0}}
```

To publish one yourself while the stack is running (bash):

```bash
docker compose exec mosquitto mosquitto_pub -u turbine -P turbine-local-demo -q 1 -t wind/turbine/data/T101 \
  -m '{"turbine_id": "T101", "# row": 1, "data": {"# Date and time": "2026-06-01 00:15:00.000", "Wind speed (m/s)": 10.0, "Energy Export (kWh)": 250.0, "Power (kW)": 1000.0}}'
docker compose run --rm node3-queries python node3_queries.py --until 2026-06-03
```

What happens to a message that is not a normal reading:

| Message | Result |
|---|---|
| Field absent, `null`, `"NaN"`, empty or unreadable | Stored, with `null` for that field |
| Power absent | Stored, with `null` for energy too |
| Negative power | Stored, left out of KPI 2 |
| Timestamp absent or unreadable | Stored, dated by its reception time |
| `turbine_id` absent or different from the topic | Stored, the topic decides |
| Unknown extra field | Stored without that field |
| Same turbine and timestamp as an earlier message | Ignored as a duplicate |
| Malformed JSON, or JSON that is not an object | Rejected and logged by node 1 |
| Topic of an unknown turbine | Rejected and logged by node 1 |
| JSON that MongoDB cannot store (invalid Unicode, nested over 180 levels) | Rejected and logged by node 2 |

Rejected messages are acknowledged, so they never block the ones behind them.

## Data flow, step by step

**1. MQTT message**, as above.

**2. Redis stream entry** after node 1 (here, the sensor gap): flat, renamed, with unknown values as `null`.

```json
{"turbine_id": "T101", "row": 2, "timestamp": "2026-06-01 00:30:00.000",
 "wind_speed": null, "power_kw": null, "energy_kwh": null,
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

The results below come from these six readings. [`tests/test_end_to_end.py`](tests/test_end_to_end.py) sends them
through the whole pipeline and checks every number.

| turbine | ts | wind (m/s) | power (kW) | energy (kWh) | |
|---|---|---|---|---|---|
| T101 | 2026-06-01 00:00 | 5 | 200 | 50 | |
| T101 | 2026-06-01 00:15 | 10 | 1000 | 250 | |
| T101 | 2026-06-01 00:30 | `null` | `null` | `null` | sensor gap |
| T101 | 2026-06-01 01:00 | 4 | -8 | 0 | idle |
| T101 | 2026-06-02 00:00 | 6 | 240 | 60 | |
| T102 | 2026-06-01 00:00 | 8 | 720 | 180 | |

### KPI 1: average wind speed per turbine and hour (or day)

```js
[ { $group: { _id: { turbine: "$turbine_id",
                     period: { $dateToString: { format: "%Y-%m-%d %H:00", date: "$ts" } } },
              avg_wind: { $avg: "$wind_speed" }, readings: { $sum: 1 } } },
  { $sort: { "_id.turbine": 1, "_id.period": 1 } } ]
```

1. `$group` makes one group per turbine and hour, by formatting `ts` without its minutes (`%Y-%m-%d` for days).
2. `$sort` puts the periods of each turbine in order.

| turbine | hour | avg_wind | readings | |
|---|---|---|---|---|
| T101 | 2026-06-01 00:00 | 7.5 | 3 | (5 + 10) / 2: the gap is counted as a reading, not as 0 m/s |
| T101 | 2026-06-01 01:00 | 4 | 1 | |
| T101 | 2026-06-02 00:00 | 6 | 1 | |
| T102 | 2026-06-01 00:00 | 8 | 1 | |

### KPI 2: production efficiency (power ÷ wind speed)

```js
[ { $match: { wind_speed: { $gt: 0 }, power_kw: { $gt: 0 } } },
  { $group: { _id: "$turbine_id",
              efficiency: { $avg: { $divide: ["$power_kw", "$wind_speed"] } }, readings: { $sum: 1 } } },
  { $sort: { _id: 1 } } ]
```

1. `$match` keeps real production only. It drops the gap and the idle reading, and rules out a division by zero.
2. `$group` computes the ratio of each reading, then averages the ratios per turbine.
3. `$sort` orders by turbine.

| turbine | efficiency (kW per m/s) | readings | |
|---|---|---|---|
| T101 | 60 | 3 | (200/5 + 1000/10 + 240/6) / 3 |
| T102 | 90 | 1 | 720/8 |

The report of KPI 3 also shows the **capacity factor**: measured energy ÷ (known readings × 500 kWh), where 500 kWh
is the most a 2,000 kW turbine can produce in 15 minutes. It tells how close a turbine ran to its rated power, and
shows `-` for a day without any known reading.

### KPI 3: energy produced per turbine and day

```js
[ { $group: { _id: { turbine: "$turbine_id",
                     day: { $dateToString: { format: "%Y-%m-%d", date: "$ts" } } },
              energy_kwh: { $sum: "$energy_kwh" },
              average: { $avg: "$energy_kwh" },
              known: { $sum: { $cond: [{ $isNumber: "$energy_kwh" }, 1, 0] } },
              readings: { $sum: 1 } } },
  { $set: { estimated_kwh: { $multiply: [{ $ifNull: ["$average", 0] }, "$readings"] } } },
  { $sort: { "_id.turbine": 1, "_id.day": 1 } } ]
```

1. `$group` makes one group per turbine and UTC day: the measured total, the average of the known readings, and how
   many of the readings are known.
2. `$set` multiplies that average by the number of stored readings, so only a reading without a power value is
   estimated, as an average one. A reading that never arrived is not estimated: it lowers the coverage, which is
   the known readings ÷ the 96 expected in a day. `$ifNull` covers a day without any known value.
3. `$sort` orders by turbine and day.

| turbine | day | energy_kwh | known / expected | estimated_kwh | |
|---|---|---|---|---|---|
| T101 | 2026-06-01 | 300 | 3 / 96 (3% coverage) | 400 | average 100 × 4 readings |
| T101 | 2026-06-02 | 60 | 1 / 96 (1% coverage) | 60 | |
| T102 | 2026-06-01 | 180 | 1 / 96 (1% coverage) | 180 | |

### KPI 4: total exported energy

```js
[ /* KPI 3 $group and $set */
  { $group: { _id: "$_id.turbine", energy_kwh: { $sum: "$energy_kwh" },
              estimated_kwh: { $sum: "$estimated_kwh" } } },
  { $sort: { _id: 1 } } ]
```

1. The KPI 3 stages produce one document per turbine and day.
2. A second `$group` adds the days of each turbine. Estimating day by day first means that a gap on a windy day is
   filled with a windy-day average.
3. `$sort` orders by turbine. Node 3 adds the farm total.

| turbine | energy_kwh | estimated_kwh | |
|---|---|---|---|
| T101 | 360 | 460 | 300 + 60, and 400 + 60 |
| T102 | 180 | 180 | |
| **Farm** | **540** | **640** | |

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
| [`tests/test_cleaning.py`](tests/test_cleaning.py) | Malformed MQTT payloads, missing fields, cleaning, timestamp formats, MQTT acknowledgement order |
| [`tests/test_streams.py`](tests/test_streams.py) | Consumer group recovery, `XACK`, duplicates, Redis and MongoDB outages, dead consumers, unusable entries |
| [`tests/test_kpi_pipelines.py`](tests/test_kpi_pipelines.py) | The four KPIs against hand-computed values, gaps, empty data, filters, index usage, TTL, command line |
| [`tests/test_end_to_end.py`](tests/test_end_to_end.py) | The worked example of this README, from MQTT payload to KPI |
| [`tests/test_connections.py`](tests/test_connections.py) | Startup retries, Sentinel addresses, MQTT login, MongoDB credentials kept out of the log |

Integration tests use a throwaway database and their own stream prefix, so they never touch pipeline data.
Without Docker: `pip install -r requirements-dev.txt`, then `ruff check .` and `pytest` (integration tests are
skipped when Redis and MongoDB are not reachable). [GitHub Actions](.github/workflows/ci.yml) runs the linter, the
full suite and an end-to-end smoke test on every push.

## Troubleshooting

Start with the state of the containers and the logs of the nodes:

```bash
docker compose ps -a
docker compose logs --tail 20 node1-ingest node2-store
```

If readings do not arrive, check each hop in turn. The first one that shows nothing is where they stop:

```bash
docker compose exec mosquitto mosquitto_sub -u ingest -P ingest-local-demo -t 'wind/turbine/data/#' -C 1 -W 5   # broker
docker compose exec redis redis-cli XINFO GROUPS wind:T101                                                      # stream
docker compose exec mongo mongosh --quiet wind_farm --eval 'db.readings.countDocuments()'                       # database
```

In the `XINFO GROUPS` output, `lag` counts entries that node 2 has not read yet and `pending` those it has read but not
acknowledged. Both return to 0 when it keeps up.

| Symptom | Cause and fix |
|---|---|
| `failed to bind host port ... address already in use` | A local service uses the port. Choose another one: `export MQTT_HOST_PORT=18830` (PowerShell: `$env:MQTT_HOST_PORT = "18830"`). `REDIS_HOST_PORT`, `MONGO_HOST_PORT` and `DASHBOARD_HOST_PORT` work the same way. |
| `invalid file request Dockerfile` on Windows | OneDrive syncs the folder (common for Desktop and Documents). Clone outside it, for example in `C:\dev`. |
| `connected to the broker (Not authorized)` in the node 1 log, or `Connection Refused: not authorised` from `mosquitto_pub` | Wrong MQTT login. After editing `.env`, run `docker compose up -d` so that the broker and its clients all get the new passwords. |
| `mosquitto_pub` succeeds but nothing arrives | The broker silently drops what a login may not do: publish as `turbine`, subscribe as `ingest`. |
| `message ignored on ...` (node 1) or `entry rejected ...` (node 2) | The message is unusable and the log gives the reason. The [table above](#sample-mqtt-payloads) lists the cases. |
| `Redis unavailable` or `service unavailable, retrying` | Redis or MongoDB is down. Messages wait, and the node resumes when the service is back. |
| `pending` stays above 0 | Another consumer read messages and died. Node 2 takes over messages idle for more than 60 s, when it starts or recovers from an outage: `docker compose restart node2-store`. |
| `(no result: is there data in MongoDB?)` | Nothing stored yet, or nothing in the `--since` / `--until` range. Simulated dates start on 2027-01-01, not today. |
| A message you publish again does not change the count | It is a duplicate: one reading is kept per turbine and timestamp. |
| Old readings disappear | They expire `RETENTION_DAYS` after reception. Set it to 0 to keep them forever. |
| Integration tests are skipped | Redis or MongoDB is not reachable from `pytest`. Use `docker compose run --rm --build tests`. |
| `Pool overlaps with other one on this address space` (high availability) | Another Docker network uses `10.213.47.0/24`. Change the subnet and the fixed addresses in `docker-compose.ha.yml`. |

To start again from nothing, `docker compose down -v` deletes the containers **and all stored readings**.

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
