# Fleet Guardian AI: data simulator and enricher

## In plain words

**Fleet Guardian AI is a live control room for a cab fleet.** A cab owner with 10 to 200 cars on Uber, Ola, Rapido or Namma Yatri sees
every cab on a map, gets an early warning before an engine overheats or a tyre fails, sees which drivers need coaching, and learns
which cars and which platform actually earn money, including which car to buy next.

It is built for the **Configure 2026 Mobility Hackathon** on **Condense** (real-time Kafka platform). Telemetry flows through
Condense, our own apps process it there, and a web dashboard shows the result.

> **All data is simulated.** Fares, platform fees, car prices, ratings and city events are invented assumptions, not real
> platform or vehicle data.

![Architecture](docs/architecture.svg)

**Live dashboard:** https://fleet-guardian-frontend.vercel.app/ (sign-in details are in "For the jury" below)

### The three repositories

| Repo | What it does | Runs on |
|---|---|---|
| **fleet-guardian-simulator** (this repo) | Generates the data: cab fleet on Bengaluru roads, trips, city events. Also the enrichment stage that reads Condense's Data Simulator | Condense (custom app) |
| [fleet-guardian-backend](https://github.com/Am121000/fleet-guardian-backend) | Reads the stream, scores risk, forecasts, tracks trips and profit, serves the API | Condense (custom app) |
| [fleet-guardian-frontend](https://github.com/Am121000/fleet-guardian-frontend) | The dashboard owners and drivers see | Vercel |

### How the data moves
1. Condense's native **Data Simulator** publishes fleet telemetry to a Kafka topic.
2. Our **enricher** (in the simulator repo) reads it, adds fleet and location context, turns the truck packets into cab packets
   (keeping car-relevant signals, dropping truck-only values) and publishes to a second topic. The same app also publishes our
   simulated cab trips and city events.
3. Our **backend** consumes that topic, scores risk, forecasts overheating and fuel, tracks trips and platform fees, and serves a
   REST and WebSocket API through Condense's HTTPS ingress.
4. The **dashboard** on Vercel calls that API and updates live.

---
## For the jury

**Live dashboard:** https://fleet-guardian-frontend.vercel.app/

**Sign in:** username `admin`, password `admin`. This is a demo account only. It is a simple gate in the web page, and there is no real or personal data behind it.

**Live backend check:** open `https://app.condense.io/9aa1b586-85b0-4c0d-a21a-ea0e067460a3/api/health`. A healthy run shows `"status":"ok"`, `"kafka":{"connected":true,"error":null}` and a `received` number that keeps growing.

**The pipeline on Condense** (see `docs/condense-pipeline.png` in the backend repo):

| Step | Name on Condense | What it is | Topic it uses |
|---|---|---|---|
| Input | `fleet-data-simulator` | Condense's own Data Simulator connector | writes `sales_ocean_test_fleet` |
| Transform | `Fleet Data Enricher` | our app, built from the `fleet-guardian-simulator` repo (`SIM_MODE=both`) | reads `sales_ocean_test_fleet`, writes `sales-ocean_fleet_events` |
| Output | `Fleet Guardian Backend` | our app, built from the `fleet-guardian-backend` repo | reads `sales-ocean_fleet_events`, serves the dashboard over HTTPS |

Consumer groups: `sales-ocean_fleet-guardian-enricher` and `sales-ocean_fleet-guardian`.

**How to check it yourself, without any password:**
1. Open the health link above and refresh it twice. `received` should go up each time.
2. Open the dashboard and sign in. The 16 simulated cabs plus 5 cabs from the Condense Data Simulator (`VH-1101` to `VH-1105`, converted by the enricher) move on the map.
3. On any of those cabs, "Details" explains the risk score.

**Not shared here:** the Kafka password and access to our Condense workspace. Nothing in this repository contains a secret; the settings are read from environment variables (see `.env.example`).

**Repositories:** [backend](https://github.com/Am121000/fleet-guardian-backend) · [simulator and enricher](https://github.com/Am121000/fleet-guardian-simulator) · [dashboard](https://github.com/Am121000/fleet-guardian-frontend). All three are MIT licensed.

---

## This repo: simulator and enricher

One small Python 3.9 app that simulates **all** the data the Fleet Guardian backend consumes for a **cab fleet** in
Bengaluru and sends it either to **Kafka** (on Condense) or over **HTTP** (local testing, no Kafka needed):

* **Vehicle telemetry** (`event_type: fleet_telemetry`): passenger cars drive on real Bengaluru roads (OpenStreetMap),
  follow road geometry, slow for turns and junctions, and cruise below each road's speed limit unless scripted to
  misbehave. The keys match the Condense Data Simulator sample (`asset_id`, `speed_kmh`, `engine_temp_c`,
  `gps.latitude`, ...), plus `fuel_type`, `body_type`, `cab_state`, `platform`, `trip_id` and `loaded`.
* **Ride-hailing trips** (`event_type: cab_trip`): every cab takes trips from Uber, Ola, Rapido and Namma Yatri with
  fares, empty kilometres, rider ratings, cancellations and energy use. A week of history is sent first (backfill).
* **City events** (`event_type: city_event`): stadium matches, concerts, an expo and tech-park shift changes.
  Events raise ride demand (and surge) near the venue and slow traffic there.

> **Everything is simulated.** Every trip, fare, rating, cancellation and city event is invented. The platform profiles
> below are illustrative numbers chosen to look like a plausible city-cab day. They are not measured platform data, and
> the platform names are used only as labels (no logos, no affiliation).

```
simulator --OUTPUT=http--> POST <BACKEND_URL>/api/ingest            (local)
simulator --OUTPUT=kafka-> Condense topic (key = asset_id/event_id) (deployed)
simulator --OUTPUT=stdout-> terminal                                (debug)
```

## Enrichment stage (`SIM_MODE=enrich`)

The same app can sit between the **Condense Data Simulator** and the backend as a processing stage, for environments
without Condense's native enrich utility:

```
Condense Data Simulator -> sales_ocean_test_fleet -> [this app, SIM_MODE=enrich] -> sales-ocean_fleet_events -> backend
```

It reads each device packet, adds fields, and republishes it (keyed by `asset_id`). It never removes or changes the
device's own values, and messages that are not `fleet_telemetry` pass through unchanged.

| Added field | Meaning |
|---|---|
| `registration`, `depot`, `driver`, `vehicle_class`, `fleet_segment` | fleet master data (synthetic, derived from the asset id). Trucks are `other_asset`, cabs are `cab` |
| `geo` | `nearest_city`, `state`, `distance_to_city_km`, `distance_to_service_area_km`, `in_service_area` (within 60 km of Bengaluru) |
| `speed_band` | `stopped`, `city` or `highway` |
| `flags` | `low_fuel` (<15%), `low_tyre_pressure` (<28 psi), `engine_hot` (>105 C) |
| `enriched`, `enriched_by`, `enriched_at` | provenance |

**Truck-to-cab adaptation (`ENRICH_ADAPT_TO_CAB`, default `true`).** The Condense Data Simulator only emits heavy vehicles,
but this platform is for cabs. The enricher keeps the signals a car also has (speed, heading, engine and coolant
temperature, rpm, throttle, fuel/charge level, battery, ambient, ignition, timestamp) and **drops** truck-only values
(model, tyre pressure, odometer, trip meter, burn rate) and the GPS fix, because the source scatters trucks across India.
Each source asset becomes a cab (`TRUCK_001` becomes `VH-1101`, with a cab model from the catalog), and its position is
dead-reckoned inside Bengaluru from the device's own speed and heading. The packet records this: `adapted_from`,
`source_asset_id`, `position_source: "dead_reckoned"`, `dropped_fields`. Positions are therefore derived, not measured.
Set it to `false` to keep trucks as `other_asset` instead.

`SIM_MODE` is `simulate` (default, our cab fleet), `enrich` (only the stage above) or `both` (the two into one topic).
The Condense Data Simulator's trucks are not cabs, so they are tagged `other_asset` rather than disguised as cabs.

## The fleet

Eight car models in three body types and four fuel types, cycled by vehicle index (`idx % 8`). The default fleet is 16 cabs
(`SIM_VEHICLES`), so every model appears twice.

| Model | `body_type` | Fuel | Consumption used for `energy_used` | Fare class | Cabs (first 16) |
|---|---|---|---|---|---|
| Maruti WagonR | hatchback | CNG | 26 km/kg | 0.92 | `VH-1006`, `VH-1014` |
| Maruti Swift | hatchback | petrol | 16 km/l | 0.92 | `VH-1007`, `VH-1015` |
| Maruti Dzire | sedan | CNG | 24 km/kg | 1.00 | `VH-1001`, `VH-1009` |
| Toyota Etios | sedan | petrol | 14 km/l | 1.00 | `VH-1002`, `VH-1010` |
| Hyundai Aura | sedan | CNG | 24 km/kg | 1.00 | `VH-1003`, `VH-1011` |
| Tata Tigor EV | sedan | EV | 0.13 kWh/km | 1.00 | `VH-1005`, `VH-1013` |
| Maruti Ertiga | suv (MPV) | CNG | 20 km/kg | 1.20 | `VH-1008`, `VH-1016` |
| Toyota Innova Crysta | suv (MPV) | diesel | 10.5 km/l | 1.45 | `VH-1004`, `VH-1012` |

`body_type` is exactly one of `hatchback`, `sedan` or `suv` (MPVs count as `suv`). `asset_type` is `passenger_car`.

**Class economics (illustrative, not measured).** The platforms charge for the category of car, riders ask for different
categories at different rates, and bigger cars get longer trips. The multipliers are applied like this:

| Body type | Fare class (model) | Ride requests while idle | Typical trip length |
|---|---|---|---|
| hatchback | 0.92 | x1.05 | x0.90 |
| sedan | 1.00 | x1.00 | x1.00 |
| suv | Ertiga 1.20, Innova Crysta 1.45 | x0.80 | x1.25 (trips are still capped at 14 km) |

They are made-up numbers meant to give a fleet owner a plausible comparison across body types and fuels, not real
platform pricing or demand. Which model earns more depends on the mix of fare, trips and fuel cost, so the comparison is
not decided in advance.

### Scripted cabs (so every demo has signal)

| Vehicle | Behaviour |
|---|---|
| `VH-1001` | one speeding lapse 2 to 7 minutes in; rates lower (about 4.4) |
| `VH-1002` | engine overheats once |
| `VH-1003` | hard braking, then speeding; rates lower (about 4.4) |
| `VH-1004`, `VH-1005` | start with low fuel (diesel tank 15%, EV charge 21%) |
| `VH-1006` | leaves the 7 km operating area once and comes back; cancels more rides as a driver |
| `VH-1007` (Maruti Swift) | front tyre slow puncture, 0.006 psi per tick, floor 20 psi; uses up to +10% more energy per km |
| `VH-1008` | battery drifts down 0.0005 V per tick, 13.9 V toward 11.6 V, then flat |
| `VH-1009` (Maruti Dzire) | failing cooling system: engine baseline +0.008 C per tick while moving, up to 106 C; up to +5% energy per km |
| `VH-1010` | recurring short overheating episodes |
| others | healthy drivers with rare, brief lapses |

Degradation rates are **per emitted tick**, not per wall-clock second. The maintenance faults are accelerated (real ones
develop over days) so a demo shows them within minutes.

## Trips

### Lifecycle (live)
An idle, online cab cruises for a few minutes after a drop and then parks at a stand. It receives a ride request at a rate
`SIM_DEMAND x hourly weight` per hour (weight 1.0 at the 9 AM and 6 PM peaks, about 0.2 mid-afternoon, about 0.03 at night),
times 2.5 within twice the radius of a live city event venue and for 20 minutes after the event ends. The cab then drives
(real routing on the road network) to a pickup within about 1.5 km, a short boarding stop (`started` is sent when the
passenger boards), a drive to a drop 3 to 14 km away inside the operating area, and `completed`. A request can instead end
as `cancelled` before boarding. Every few hours a cab goes offline for a 10 to 25 minute break. Cabs on a scripted route or
heading to an event do not take requests until they get there.

### Telemetry fields that follow the trips
| Field | Meaning |
|---|---|
| `cab_state` | `on_trip` (heading to the pickup, boarding or carrying a passenger), `idle`, or `offline` (break; `ignition_on` false, rpm 0) |
| `platform` | the platform the cab is working for; `null` when offline |
| `trip_id` | the current trip while `on_trip`, else `null` |
| `loaded` | `true` only while the passenger is on board (after boarding, until the drop) |
| `fuel_type` | `cng`, `petrol`, `diesel` or `ev` |
| `body_type` | `hatchback`, `sedan` or `suv` |

### Trip messages (`event_type: "cab_trip"`, Kafka key = `asset_id`, `schema_version "1.0"`)

| Field | `started` | `completed` | `cancelled` |
|---|---|---|---|
| `status` | `"started"` | `"completed"` | `"cancelled"` |
| `trip_id`, `asset_id`, `platform` (`uber`, `ola`, `rapido`, `namma_yatri`), `requested_at` | yes | yes | yes |
| `started_at` | yes | yes | |
| `ended_at` / `cancelled_at` | | `ended_at` | `cancelled_at` |
| `pickup`, `drop` (`{lat, lon, zone}`) | both | both | pickup only |
| `est_distance_km`, `surge_multiplier` | yes | `surge_multiplier` | |
| `distance_km` (loaded), `duration_min`, `pickup_km` | | yes | |
| `empty_km` | | yes | yes |
| `fare_gross` (INR, includes surge), `tip`, `payment_mode` (`upi`/`cash`/`card`), `rider_rating` (1-5) | | yes | |
| `fuel_type`, `energy_used`, `energy_unit` (`l` petrol and diesel, `kg` CNG, `kWh` EV) | | yes | |
| `body_type` (`hatchback`/`sedan`/`suv`) | yes | yes | yes |
| `cancel_by` (`rider`/`driver`) | | | yes |
| `timestamp` | started_at | ended_at | cancelled_at |
| `backfill` (history, see below) | | yes | yes |

* `empty_km` is the unloaded distance attributable to the trip: what the cab drove since its previous drop (cruising while
  waiting) plus the drive to this pickup. `pickup_km` is only the last part. `energy_used` covers `empty_km + distance_km`.
* `zone` is the nearest of 12 Bengaluru area centres (Koramangala, Indiranagar, MG Road, Whitefield, Rajajinagar, Jayanagar,
  Hebbal, Shivajinagar, Malleshwaram, Richmond Town, Banashankari, Marathahalli).
* Fare = (55 + 13.5 x km + 1.6 x minutes) x fare class of the model x platform multiplier x surge, minimum 120 INR. Tips on about 8% of non-cash
  trips (10 to 50 INR).

Examples (live, generated by this simulator):

```json
{"schema_version":"1.0","event_type":"cab_trip","status":"started","trip_id":"T-VH1007-1800000017-1","asset_id":"VH-1007","platform":"uber","requested_at":"2027-01-15T08:00:17.000Z","started_at":"2027-01-15T08:08:58.000Z","pickup":{"lat":12.96746,"lon":77.58915,"zone":"Richmond Town"},"drop":{"lat":13.00124,"lon":77.62848,"zone":"Indiranagar"},"est_distance_km":7.36,"surge_multiplier":1.0,"body_type":"hatchback","timestamp":"2027-01-15T08:08:58.000Z"}
{"schema_version":"1.0","event_type":"cab_trip","status":"completed","trip_id":"T-VH1007-1800000017-1","asset_id":"VH-1007","platform":"uber","requested_at":"2027-01-15T08:00:17.000Z","started_at":"2027-01-15T08:08:58.000Z","ended_at":"2027-01-15T08:42:31.000Z","pickup":{"lat":12.96746,"lon":77.58915,"zone":"Richmond Town"},"drop":{"lat":13.00124,"lon":77.62848,"zone":"Indiranagar"},"distance_km":9.08,"empty_km":1.859,"pickup_km":1.77,"duration_min":33.5,"fare_gross":229.7,"surge_multiplier":1.0,"tip":0,"payment_mode":"card","rider_rating":3,"fuel_type":"petrol","energy_used":0.763,"energy_unit":"l","body_type":"hatchback","timestamp":"2027-01-15T08:42:31.000Z","backfill":false}
{"schema_version":"1.0","event_type":"cab_trip","status":"cancelled","trip_id":"T-VH1015-1800000723-2","asset_id":"VH-1015","platform":"rapido","requested_at":"2027-01-15T08:12:03.000Z","cancelled_at":"2027-01-15T08:13:50.000Z","cancel_by":"rider","empty_km":0.958,"pickup":{"lat":12.92272,"lon":77.57549,"zone":"Jayanagar"},"body_type":"hatchback","timestamp":"2027-01-15T08:13:50.000Z","backfill":false}
```

### Platform profiles (illustrative)

| Platform | Fare multiplier | Share at peak / off-peak | Cancellation | Rider rating (mean) | Surge chance at peak | Typical trip | Payment (UPI / card / cash) |
|---|---|---|---|---|---|---|---|
| `uber` | 1.08 | 38% / 22% | 7% | 4.72 | 25% | 9.5 km | 55 / 25 / 20 |
| `ola` | 1.00 | 27% / 20% | 10% | 4.62 | 15% | 8.5 km | 50 / 20 / 30 |
| `rapido` | 0.86 | 25% / 33% | 6% | 4.78 | 5% | 6.5 km | 60 / 10 / 30 |
| `namma_yatri` | 0.94 | 10% / 25% | 4% | 4.82 | 3% | 7.0 km | 40 / 5 / 55 |

Each cab also has a fixed, deterministic preference for the platforms (a seeded mix), so cabs differ. Surge is 1.2 to 1.8x
(1.4 to 2.0x and more likely near a live event). Vehicles `VH-1001` and `VH-1003` rate about 0.3 lower, and any trip that
overlaps a speeding or hard-braking lapse is rated 0.6 lower on average.

### What a simulated cab day looks like
About 8 to 15 trips a day, roughly 20 to 35% empty kilometres, about INR 2,000 to 3,500 gross, ratings mostly between 4.4
and 4.9 (measured on the generated history by the tests).

### Backfill
Before the live loop, `SIM_BACKFILL_DAYS` (default 7) days of **historical `completed` and `cancelled` trips** are sent
for every cab (up to 500 cabs), timestamps in the past, `backfill: true`. They are deterministic for a seed and use stable
ids such as `H-VH1001-2027-01-08-03` (vehicle, IST date, request number) so a restart upserts instead of duplicating.
They end 60 seconds before the simulator starts. HTTP sends them as one array of up to 200 per POST; Kafka sends one
message each. History uses a simple speed model (average 22 km/h, plus or minus 20%) instead of the road routing.

The last 3 days of history for `VH-1007` and `VH-1009` show a ramp in `energy_used` per km (up to +7% and +4%), which the
live trips continue (up to +10% and +5%), so a fuel-economy decline is measurable and links to the maintenance faults.

## How realistic is the telemetry?
Vehicles drive in real time on real roads, so the reported speed matches the distance covered. Normal drivers cruise at
72 to 92% of each road's limit and have rare, brief lapses (about one speeding episode per vehicle per hour, one hard stop
per hour). Three cabs have one scripted lapse (speeding, overheating, hard braking) two to seven minutes after start.
Vehicles already around a live city event start near its venue; the traffic slowdown there is a fixed 45% of cruise speed.
All of it is simulated.

## Run locally

```bash
./run.sh stdout --ticks 5     # print 5 ticks of messages (plus a week of trip history) and exit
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
| `SIM_VEHICLES` | `16` | 1 to 10000 (16 shows every model twice) |
| `SIM_INTERVAL_MS` | `1000` | at least 200 |
| `SIM_SEED` | `7` | same seed, same fleet, platform mixes, history and event dispatch |
| `SIM_SCALE` | `1.0` | movement multiplier. 1 = real time. Higher values make cabs cover more road per tick, which also shortens trip durations as measured on the real clock |
| `SIM_TRIPS` | `true` | `false` = telemetry (and events) only: no trips, no history |
| `SIM_DEMAND` | `9` | ride requests per idle cab per hour at demand weight 1.0 (the daily curve scales it) |
| `SIM_BACKFILL_DAYS` | `7` | days of historical trips sent at start (0 to 60; 0 disables) |
| `SIM_EVENTS` | `true` | publish city events and let them affect the fleet and the ride demand |
| `SIM_EVENT_SHARE` | `0.25` | share of cabs routed to an active event's venue |
| `SIM_MODE` | `simulate` | `simulate`, `enrich` or `both` (see Enrichment stage) |
| `SOURCE_TOPIC` | | topic to enrich (the Condense Data Simulator's topic); required for `enrich` and `both` |
| `SOURCE_GROUP` | `<KAFKA_USERNAME>_fleet-guardian-enricher` | consumer group; Condense requires your account prefix. Use a new name to re-read from the start |
| `ENRICH_ADAPT_TO_CAB` | `true` | adapt Condense truck packets to cabs (see above); `false` tags them `other_asset` |
| `SOURCE_OFFSET_RESET` | `latest` | `earliest` or `latest`; applies only to a new consumer group |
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
`schema_version "1.0"`, `event_type "fleet_telemetry"`, `asset_id`, `asset_type "passenger_car"`, `device_id`
(`TCU_1001`), `make_model`, `timestamp` (ISO-8601 UTC with milliseconds, `Z`), `speed_kmh`, `heading_deg`,
`altitude_m`, `engine_rpm`, `engine_temp_c`, `coolant_temp_c`, `throttle_position_pct`, `fuel_level_pct` (battery charge
for the EV), `fuel_consumption_lph`, `odometer_km`, `trip_distance_km`, `ignition_on`, `battery_voltage`, `ambient_temp_c`,
`tyre_pressure_front_psi`, `tyre_pressure_rear_psi`, `gps {latitude, longitude, accuracy_m}`, `fuel_type`, `body_type`,
`cab_state`, `platform`, `trip_id`, `loaded`.

**City event** (Kafka key = `event_id`): `schema_version`, `event_type "city_event"`, `event_id`, `name`,
`category` (`tech_park|stadium|concert|expo`), `venue`, `lat`, `lon`, `radius_m`, `start`, `end`,
`expected_attendance`, `impact` (`high|medium|low`), `synthetic true`, `timestamp`.

### Events and the fleet

Events are defined relative to simulator start (`start_offset_min`, `duration_min`), so a demo always has one
active event (the IPL match, already 20 min in) and upcoming ones (a shift change in 5 min, a concert in 8 min).
While an event is active, vehicles within 2x its radius slow to 45% of cruise speed (congestion), ride requests there are
2.5x more frequent (and also for 20 minutes after the event ends), and a share of cabs (`SIM_EVENT_SHARE`) is routed to the
venue once, then roams again. Selection is deterministic per seed. `VH-1001`, `VH-1002` and `VH-1006` keep their scripted
routes and are never dispatched.

## Deploy on Condense (notes)

1. Deploy this repo as a custom app: Condense clones it and builds the `Dockerfile` (`python:3.9-slim`, `CMD python main.py`). Dependencies
   are installed **offline from the vendored `wheels/` folder**, because Condense's build machine cannot reach the Python package index.
2. Set `OUTPUT=kafka`, `KAFKA_BOOTSTRAP`, `KAFKA_TOPIC` (must start with your `sales-ocean_` prefix and already
   exist), `KAFKA_USERNAME`, `KAFKA_PASSWORD` as environment variables on the app. Do not bake them into the image.
3. The backend consumes the same topic and tells the message types apart by `event_type`.

## Honest limitations

* **The Kafka producer has never been run against a real Condense cluster.** It is covered by tests with a fake
  producer (keys, JSON payload, reconnect with backoff, drop-and-count instead of crashing), nothing more. Our earlier
  connection attempt to the Condense broker from a laptop was closed by the broker, so the first real test is on
  Condense itself.
* **All trip data is simulated.** In real life the trips would come from each platform's partner tools or the drivers' own
  logs. The fare formula, platform profiles, demand curve, ratings and cancellation rates are illustrative, not measured.
* A live trip takes real time (10 to 40 minutes), so completed live trips appear a while after start. Use `SIM_SCALE`
  above 1 only for quick checks: it compresses trip durations too.
* History uses a simpler model than live trips (no road routing; positions are random places in the operating area).
* Speed: on a laptop one tick for 1,000 vehicles takes about 0.1 s and for 10,000 vehicles about 1.1 s, so 10,000
  vehicles cannot be sustained at a 1,000 ms interval (use a longer interval). Trips add a little cost per request.
* Events are synthetic and the venue coordinates are approximate. Congestion is a simple speed factor, not a traffic
  model.
* One process, one topic, no persistence: restarting the simulator restarts the fleet and the event clock (history is
  re-sent with the same ids).

## Data and attribution

Road data in `sim/data/roads.json` is (c) OpenStreetMap contributors, available under the
[Open Database Licence (ODbL)](https://www.openstreetmap.org/copyright). It was extracted once from the Overpass API
for central Bengaluru; speed limits use the OSM `maxspeed` tag where present and a road-class default otherwise.

## License
MIT. See `LICENSE`.
