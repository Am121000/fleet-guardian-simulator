# Fleet Guardian: data simulator

One small Python 3.9 app that simulates **all** the data the Fleet Guardian backend consumes and sends it either to
**Kafka** (on Condense) or over **HTTP** (local testing, no Kafka needed):

* **Vehicle telemetry** (`event_type: fleet_telemetry`): vehicles drive on real Bengaluru roads (OpenStreetMap), follow
  road geometry, slow for turns and junctions, and cruise below each road's speed limit unless scripted to misbehave.
  The keys match the Condense Data Simulator sample (`asset_id`, `speed_kmh`, `engine_temp_c`, `gps.latitude`, ...).
* **City events** (`event_type: city_event`): stadium matches, concerts, an expo and tech-park shift changes.
  **All events are synthetic**: the venues are real places but the schedule and attendance are invented, and the
  coordinates are approximate. Events are republished every 60 s; the backend upserts by `event_id`.

```
simulator --OUTPUT=http--> POST <BACKEND_URL>/api/ingest            (local)
simulator --OUTPUT=kafka-> Condense topic (key = asset_id/event_id) (deployed)
simulator --OUTPUT=stdout-> terminal                                (debug)
```

## How realistic is the data?
Vehicles drive in real time on real roads, so the reported speed matches the distance covered. Normal drivers cruise at
72 to 92% of each road's limit and have rare, brief lapses (about one speeding episode per vehicle per hour, one hard stop
per hour). Three vehicles have one scripted lapse (speeding, overheating, hard braking) two to seven minutes after start.
Four vehicles carry maintenance faults: a slow puncture, a failing charging system, a failing cooling system and recurring
short overheating. **Those faults are accelerated** (real ones develop over days) so a demo shows them within minutes.
Vehicles already around a live city event start near its venue; the traffic slowdown there is a fixed 45% of cruise speed.
All of it is simulated.

## Run locally

```bash
./run.sh stdout --ticks 5     # print 5 ticks of messages and exit (good first check)
./run.sh                      # send to the backend at http://localhost:8080 (override with BACKEND_URL)
./run.sh test                 # run the tests
```

`run.sh` creates `.venv`, installs dependencies (re-installs when the requirements files change) and reads `.env` if
present (`cp .env.example .env`). If the backend is not up yet the simulator keeps running, logs one warning and
retries on every tick.

## Environment variables

| Variable | Default | Meaning |
|---|---|---|
| `OUTPUT` | `http` | `http`, `kafka` or `stdout` |
| `BACKEND_URL` | `http://localhost:8080` | backend base URL; messages are POSTed to `/api/ingest` as one JSON array per tick |
| `INGEST_TOKEN` | empty | sent as `Authorization: Bearer <token>` (must match the backend's token) |
| `SIM_VEHICLES` | `12` | 1 to 10000 |
| `SIM_INTERVAL_MS` | `1000` | at least 200 |
| `SIM_SEED` | `7` | same seed, same fleet and same event dispatch |
| `SIM_SCALE` | `1.0` | movement multiplier. 1 = real time: the distance covered matches the reported speed. Higher values make vehicles cover more road per tick and break that consistency |
| `SIM_EVENTS` | `true` | publish city events and let them affect the fleet |
| `SIM_EVENT_SHARE` | `0.25` | share of vehicles routed to an active event's venue |
| `KAFKA_BOOTSTRAP` | | `host:port` from the Condense Monitoring page (required for `kafka`) |
| `KAFKA_TOPIC` | | required for `kafka`; Condense only allows topics starting with your account prefix (e.g. `sales-ocean_`) |
| `KAFKA_SECURITY_PROTOCOL` | `SASL_PLAINTEXT` | Condense broker shows SASL_PLAINTEXT |
| `KAFKA_SASL_MECHANISM` | `SCRAM-SHA-512` | |
| `KAFKA_USERNAME`, `KAFKA_PASSWORD` | | required for SASL protocols; never printed or committed |
| `KAFKA_CA_FILE` | | only for `SSL`/`SASL_SSL` with a private CA |

Invalid values stop the app at start with a clear message (e.g. `SIM_VEHICLES must be between 1 and 10000`,
`OUTPUT=kafka needs KAFKA_BOOTSTRAP`).

## What it emits

**Telemetry** (Kafka key = `asset_id`, e.g. `VH-1001`):
`schema_version "1.0"`, `event_type "fleet_telemetry"`, `asset_id`, `asset_type "light_commercial"`, `device_id`
(`TCU_1001`), `make_model`, `timestamp` (ISO-8601 UTC with milliseconds, `Z`), `speed_kmh`, `heading_deg`,
`altitude_m`, `engine_rpm`, `engine_temp_c`, `coolant_temp_c`, `throttle_position_pct`, `fuel_level_pct`,
`fuel_consumption_lph`, `odometer_km`, `trip_distance_km`, `ignition_on`, `battery_voltage`, `ambient_temp_c`,
`tyre_pressure_front_psi`, `tyre_pressure_rear_psi`, `gps {latitude, longitude, accuracy_m}`.

**City event** (Kafka key = `event_id`): `schema_version`, `event_type "city_event"`, `event_id`, `name`,
`category` (`tech_park|stadium|concert|expo`), `venue`, `lat`, `lon`, `radius_m`, `start`, `end`,
`expected_attendance`, `impact` (`high|medium|low`), `synthetic true`, `timestamp`.

### Scripted vehicles (so every demo has signal)

| Vehicle | Behaviour |
|---|---|
| `VH-1001` | speeds early |
| `VH-1002` | engine overheats early |
| `VH-1003` | hard braking, then speeding |
| `VH-1004`, `VH-1005` | start with low fuel |
| `VH-1006` | leaves the 7 km operating area once |
| `VH-1007` | front tyre slow leak, 0.02 psi per tick, floor 20 psi |
| `VH-1008` | battery drifts down 0.0012 V per tick, 13.9 V toward 11.6 V, then flat |
| `VH-1009` | failing cooling system: engine baseline +0.01 C per tick while moving, up to 106 C |
| `VH-1010` | frequent short heat episodes |
| others | healthy |

Degradation rates are **per emitted tick**, not per wall-clock second. At `SIM_INTERVAL_MS=1000` a tick is one
second; at 200 the same degradation happens five times faster in wall-clock time.

### Events and the fleet

Events are defined relative to simulator start (`start_offset_min`, `duration_min`), so a demo always has one
active event (the IPL match, already 20 min in) and upcoming ones (a shift change in 5 min, a concert in 8 min).
While an event is active, vehicles within 2x its radius slow to 45% of cruise speed (congestion), and a share of
vehicles (`SIM_EVENT_SHARE`) is routed to the venue once, then roams again. Selection is deterministic per seed.
`VH-1001`, `VH-1002` and `VH-1006` keep their scripted routes and are never dispatched.

## Deploy on Condense (notes)

1. Push this repo; Condense clones, builds the `Dockerfile` (`python:3.9-slim`, `CMD python main.py`) and runs it.
2. Set `OUTPUT=kafka`, `KAFKA_BOOTSTRAP`, `KAFKA_TOPIC` (must start with your `sales-ocean_` prefix and already
   exist), `KAFKA_USERNAME`, `KAFKA_PASSWORD` as environment variables on the app. Do not bake them into the image.
3. The backend consumes the same topic and tells the two message types apart by `event_type`.

## Honest limitations

* **The Kafka producer has never been run against a real Condense cluster.** It is covered by tests with a fake
  producer (keys, JSON payload, reconnect with backoff, drop-and-count instead of crashing), nothing more. Our earlier
  connection attempt to the Condense broker from a laptop was closed by the broker, so the first real test is on
  Condense itself.
* Speed: on a laptop one tick for 1,000 vehicles takes about 0.1 s and for 10,000 vehicles about 1.1 s, so 10,000
  vehicles cannot be sustained at a 1,000 ms interval (use a longer interval).
* Events are synthetic and the venue coordinates are approximate. Congestion is a simple speed factor, not a traffic
  model.
* One process, one topic, no persistence: restarting the simulator restarts the fleet and the event clock.

## Data and attribution

Road data in `sim/data/roads.json` is (c) OpenStreetMap contributors, available under the
[Open Database Licence (ODbL)](https://www.openstreetmap.org/copyright). It was extracted once from the Overpass API
for central Bengaluru; speed limits use the OSM `maxspeed` tag where present and a road-class default otherwise.
