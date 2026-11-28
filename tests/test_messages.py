import json
import re

from sim.events import EventSchedule
from sim.messages import iso, key_of
from sim.vehicles import Fleet

from conftest import T0

TELEMETRY_KEYS = {
    "schema_version", "event_type", "asset_id", "asset_type", "device_id", "make_model", "timestamp", "speed_kmh",
    "heading_deg", "altitude_m", "engine_rpm", "engine_temp_c", "coolant_temp_c", "throttle_position_pct",
    "fuel_level_pct", "fuel_consumption_lph", "odometer_km", "trip_distance_km", "ignition_on", "battery_voltage",
    "ambient_temp_c", "tyre_pressure_front_psi", "tyre_pressure_rear_psi", "gps",
    "fuel_type", "body_type", "cab_state", "platform", "trip_id", "loaded"}
EVENT_KEYS = {"schema_version", "event_type", "event_id", "name", "category", "venue", "lat", "lon", "radius_m",
              "start", "end", "expected_attendance", "impact", "synthetic", "timestamp"}
TS = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$")


def test_iso_format_has_milliseconds_and_z():
    assert iso(1_800_000_000.786) == "2027-01-15T08:00:00.786Z"
    assert TS.match(iso(T0 + 0.5))


def test_telemetry_schema(net):
    fleet = Fleet(12, 7, net)
    msgs = fleet.tick(T0, 1.0)
    assert len(msgs) == 12
    for i, m in enumerate(msgs):
        assert set(m) == TELEMETRY_KEYS
        assert m["schema_version"] == "1.0" and m["event_type"] == "fleet_telemetry"
        assert m["asset_id"] == "VH-%d" % (1001 + i) and m["device_id"] == "TCU_%d" % (1001 + i)
        assert m["asset_type"] == "passenger_car"
        assert m["make_model"] in ("Maruti Dzire", "Toyota Etios", "Hyundai Aura", "Toyota Innova Crysta", "Tata Tigor EV",
                                   "Maruti WagonR", "Maruti Swift", "Maruti Ertiga")
        assert m["body_type"] in ("hatchback", "sedan", "suv")
        assert m["fuel_type"] in ("cng", "petrol", "diesel", "ev") and m["cab_state"] == "idle"
        assert m["platform"] is None and m["trip_id"] is None and m["loaded"] is False
        assert TS.match(m["timestamp"])
        assert set(m["gps"]) == {"latitude", "longitude", "accuracy_m"}
        assert 12.8 < m["gps"]["latitude"] < 13.1 and 77.4 < m["gps"]["longitude"] < 77.8
        assert 0 <= m["speed_kmh"] < 200 and 0 <= m["heading_deg"] < 360
        assert m["ignition_on"] is True
        assert 30 < m["tyre_pressure_front_psi"] < 40 or m["asset_id"] == "VH-1007"
        assert 12 < m["battery_voltage"] < 15
        assert 40000 < m["odometer_km"] < 90100
        json.dumps(m)
        assert key_of(m) == m["asset_id"]


def test_city_event_schema():
    msgs = EventSchedule(T0).messages(T0)
    assert len(msgs) >= 6
    for m in msgs:
        assert set(m) == EVENT_KEYS
        assert m["event_type"] == "city_event" and m["synthetic"] is True
        assert TS.match(m["start"]) and TS.match(m["end"]) and TS.match(m["timestamp"])
        assert m["start"] < m["end"]
        assert key_of(m) == m["event_id"]
    assert len({m["event_id"] for m in msgs}) == len(msgs)
