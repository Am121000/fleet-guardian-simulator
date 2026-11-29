import asyncio
import json

import pytest

from main import run_mode
from sim.config import ConfigError, load_config
from sim.enrich import BLR_BOX, CabAdapter, enrich, master_record
from sim.source import KafkaSource, decode, enrich_loop

TRUCK = {"schema_version": "1.0", "event_type": "fleet_telemetry", "asset_id": "TRUCK_001", "asset_type": "heavy_vehicle",
         "device_id": "TCU_001", "make_model": "Tata Signa 4825", "timestamp": "2026-11-28T10:51:27.782Z",
         "speed_kmh": 62.0, "engine_temp_c": 94.2, "fuel_level_pct": 41.9, "tyre_pressure_front_psi": 31.0,
         "gps": {"latitude": 9.95, "longitude": 76.3, "accuracy_m": 4}}
KAFKA = {"KAFKA_BOOTSTRAP": "h:1", "KAFKA_TOPIC": "sales-ocean_out", "KAFKA_USERNAME": "sales-ocean", "KAFKA_PASSWORD": "x"}


def test_enrich_adds_fields_and_keeps_device_values():
    out = enrich(TRUCK, 1_800_000_000.0)
    assert out is not TRUCK and "geo" not in TRUCK                       # input untouched
    assert all(out[k] == v for k, v in TRUCK.items())                    # nothing rewritten
    assert out["fleet_segment"] == "other_asset" and out["vehicle_class"] == "freight"
    assert out["geo"]["nearest_city"] == "Kochi" and out["geo"]["in_service_area"] is False
    assert out["speed_band"] == "highway" and out["flags"] == [] and out["enriched"] is True
    assert out["driver"] == "Driver 1" and out["enriched_at"].endswith("Z")


def test_cab_in_bengaluru_is_in_service_area_and_flags_trigger():
    cab = {**TRUCK, "asset_id": "VH-1004", "asset_type": "passenger_car", "fuel_level_pct": 9, "engine_temp_c": 110,
           "tyre_pressure_rear_psi": 20, "speed_kmh": 0, "gps": {"latitude": 12.97, "longitude": 77.59}}
    out = enrich(cab)
    assert out["fleet_segment"] == "cab" and out["driver"] == "Driver 4" and out["geo"]["in_service_area"] is True
    assert out["flags"] == ["low_fuel", "low_tyre_pressure", "engine_hot"] and out["speed_band"] == "stopped"
    assert "enriched_at" not in out


def test_master_record_is_deterministic():
    assert master_record("TRUCK_002", "heavy_vehicle") == master_record("TRUCK_002", "heavy_vehicle")
    assert master_record("TRUCK_002")["registration"] != master_record("TRUCK_003")["registration"]


@pytest.mark.parametrize("bad", [{"event_type": "cab_trip", "trip_id": "t"}, {"event_type": "fleet_telemetry"}, "x", None])
def test_other_messages_pass_through_unchanged(bad):
    assert enrich(bad) is bad


def test_missing_or_bad_gps_never_raises():
    out = enrich({**TRUCK, "gps": {"latitude": "abc"}})
    assert out["geo"] is None and out["enriched"] is True
    out = enrich({**TRUCK, "speed_kmh": "n/a", "fuel_level_pct": None})
    assert out["speed_band"] is None and out["flags"] == []


def test_decode_variants():
    assert decode(json.dumps(TRUCK).encode()) == [TRUCK]
    assert decode(json.dumps([TRUCK, TRUCK, 3])) == [TRUCK, TRUCK]
    assert decode(json.dumps(json.dumps(TRUCK))) == [TRUCK]
    with pytest.raises(Exception):
        decode(b"not json")


class FakeMsg:
    def __init__(self, value):
        self.value = value


class FakeConsumer:
    def __init__(self, values):
        self.values = values

    async def start(self):
        pass

    async def stop(self):
        pass

    def __aiter__(self):
        async def gen():
            for v in self.values:
                yield FakeMsg(v)
        return gen()


class Capture:
    name = "capture"

    def __init__(self):
        self.sent, self.started, self.stopped = [], 0, 0

    async def start(self):
        self.started += 1

    async def send(self, msgs):
        self.sent.extend(msgs)
        return True

    async def stop(self):
        self.stopped += 1


def _source(values):
    async def factory():
        return FakeConsumer(values)
    return KafkaSource({"bootstrap": "h:1"}, {"topic": "sales_ocean_test_fleet", "group": "sales-ocean_g"}, factory)


def test_loop_enriches_and_counts_bad_messages():
    src, cap = _source([json.dumps(TRUCK).encode(), b"garbage", json.dumps([TRUCK, {"event_type": "cab_trip"}]).encode()]), Capture()
    asyncio.new_event_loop().run_until_complete(enrich_loop(src, cap, enrich))
    assert [m.get("enriched") for m in cap.sent] == [True, True, None]
    assert src.received == 3 and src.bad == 1


def test_loop_forwards_packet_when_enrichment_crashes():
    def boom(item, now):
        raise RuntimeError("x")
    src, cap = _source([json.dumps(TRUCK).encode()]), Capture()
    asyncio.new_event_loop().run_until_complete(enrich_loop(src, cap, boom))
    assert cap.sent == [TRUCK]


def test_source_retries_after_connection_failure(monkeypatch):
    calls = []

    async def factory():
        calls.append(1)
        if len(calls) == 1:
            raise OSError("broker down")
        return FakeConsumer([json.dumps(TRUCK).encode()])
    src = KafkaSource({"bootstrap": "h:1"}, {"topic": "t", "group": "sales-ocean_g"}, factory)

    async def no_sleep(_):
        pass
    monkeypatch.setattr(asyncio, "sleep", no_sleep)
    got = []

    async def handle(i):
        got.append(i)
    asyncio.new_event_loop().run_until_complete(src.run(handle))
    assert len(calls) == 2 and got == [TRUCK] and src.last_error is None


def test_run_mode_enrich_manages_sink_once():
    cfg = load_config({**KAFKA, "OUTPUT": "stdout", "SIM_MODE": "enrich", "SOURCE_TOPIC": "sales_ocean_test_fleet"})
    cap = Capture()
    asyncio.new_event_loop().run_until_complete(run_mode(cfg, cap, source=_source([json.dumps(TRUCK).encode()])))
    assert cap.started == 1 and cap.stopped == 1 and cap.sent[0]["enriched"] is True


def test_run_mode_both_mixes_cabs_and_enriched_trucks():
    cfg = load_config({**KAFKA, "OUTPUT": "stdout", "SIM_MODE": "both", "SOURCE_TOPIC": "t", "SIM_VEHICLES": "2",
                       "SIM_TRIPS": "false", "SIM_EVENTS": "false", "SIM_INTERVAL_MS": "200"})
    cap = Capture()
    asyncio.new_event_loop().run_until_complete(run_mode(cfg, cap, max_ticks=2, source=_source([json.dumps(TRUCK).encode()])))
    ids = {m.get("asset_id") for m in cap.sent}
    assert "VH-1101" in ids and len(ids) == 3 and cap.started == 1 and cap.stopped == 1


def test_config_validation_and_defaults():
    cfg = load_config({**KAFKA, "OUTPUT": "kafka", "SIM_MODE": "enrich", "SOURCE_TOPIC": "sales_ocean_test_fleet"})
    assert cfg.source["group"] == "sales-ocean_fleet-guardian-enricher" and cfg.source["offset_reset"] == "latest"
    assert load_config({"OUTPUT": "stdout"}).mode == "simulate"
    with pytest.raises(ConfigError, match="SOURCE_TOPIC"):
        load_config({**KAFKA, "OUTPUT": "kafka", "SIM_MODE": "enrich"})
    with pytest.raises(ConfigError, match="SIM_MODE"):
        load_config({"SIM_MODE": "nope", "OUTPUT": "stdout"})
    with pytest.raises(ConfigError, match="SOURCE_OFFSET_RESET"):
        load_config({"OUTPUT": "stdout", "SOURCE_OFFSET_RESET": "middle"})
    assert "x" not in repr(cfg).replace("sales-ocean", "")                # password masked


def _tick(i, **kw):
    p = {**TRUCK, "timestamp": "2026-11-29T05:27:%02d.000Z" % i, "speed_kmh": 36.0, "heading_deg": 90.0,
         "tyre_pressure_front_psi": 97.0, "tyre_pressure_rear_psi": 102.0, "odometer_km": 100758.0,
         "fuel_consumption_lph": 5.5, **kw}
    return p


def test_adapter_makes_a_cab_and_drops_truck_values():
    a = CabAdapter()
    out = a(_tick(0))
    assert out["asset_id"] == "VH-1101" and out["source_asset_id"] == "TRUCK_001"
    assert out["asset_type"] == "passenger_car" and out["make_model"] == "Maruti Dzire" and out["fuel_type"] == "cng"
    for k in ("tyre_pressure_front_psi", "tyre_pressure_rear_psi", "odometer_km", "trip_distance_km", "fuel_consumption_lph"):
        assert k not in out
    assert "tyre_pressure_front_psi" in out["dropped_fields"] and out["adapted_from"] == "heavy_vehicle"
    assert out["speed_kmh"] == 36.0 and out["engine_temp_c"] == 94.2 and out["fleet_segment"] == "cab"
    assert out["geo"]["in_service_area"] is True and out["position_source"] == "dead_reckoned"
    assert BLR_BOX[0] <= out["gps"]["latitude"] <= BLR_BOX[1]                     # not the truck's Kerala position


def test_adapter_moves_with_speed_and_heading_and_stays_in_bengaluru():
    a = CabAdapter()
    first = a(_tick(0))["gps"]
    second = a(_tick(1))["gps"]                                                  # 36 km/h east for 1 s = 10 m
    assert second["longitude"] > first["longitude"] and abs(second["latitude"] - first["latitude"]) < 1e-6
    import math
    d = (second["longitude"] - first["longitude"]) * 111320 * math.cos(math.radians(first["latitude"]))
    assert 9 < d < 11
    for i in range(2, 4000):                                                       # long drive east: must turn around at the edge
        g = a(_tick(i % 60, timestamp="2026-11-29T%02d:%02d:%02d.000Z" % (6 + i // 3600, i // 60 % 60, i % 60)))["gps"]
        assert BLR_BOX[2] <= g["longitude"] <= BLR_BOX[3]


def test_adapter_gives_each_truck_its_own_cab_and_passes_cabs_through():
    a = CabAdapter()
    ids = {a({**_tick(0), "asset_id": "TRUCK_00%d" % i})["asset_id"] for i in range(1, 6)}
    assert ids == {"VH-110%d" % i for i in range(1, 6)}
    cab = {**TRUCK, "asset_id": "VH-1002", "asset_type": "passenger_car"}
    assert "adapted_from" not in a(cab) and a(cab)["asset_id"] == "VH-1002"
    assert a({"event_type": "cab_trip"}) == {"event_type": "cab_trip"}


def test_adapter_off_keeps_trucks_as_other_assets():
    cfg = load_config({**KAFKA, "OUTPUT": "stdout", "SIM_MODE": "enrich", "SOURCE_TOPIC": "t", "ENRICH_ADAPT_TO_CAB": "false"})
    cap = Capture()
    asyncio.new_event_loop().run_until_complete(run_mode(cfg, cap, source=_source([json.dumps(TRUCK).encode()])))
    assert cap.sent[0]["asset_id"] == "TRUCK_001" and cap.sent[0]["fleet_segment"] == "other_asset"
