"""Message builders: the exact JSON the backend ingests (Condense fleet telemetry schema + synthetic city events)."""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Dict

SCHEMA_VERSION = "1.0"


def iso(ts: float) -> str:
    """ISO-8601 UTC with milliseconds and a trailing Z, e.g. 2026-11-28T10:51:24.786Z."""
    dt = datetime.fromtimestamp(ts, timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + "%03dZ" % (dt.microsecond // 1000)


def telemetry_message(vehicle, s: dict, ts: float) -> dict:
    """One fleet_telemetry message. `s` is the dict returned by RoadVehicle.step()."""
    return {
        "schema_version": SCHEMA_VERSION,
        "event_type": "fleet_telemetry",
        "asset_id": vehicle.id,
        "asset_type": "passenger_car",
        "device_id": vehicle.device_id,
        "make_model": vehicle.make_model,
        "timestamp": iso(ts),
        "speed_kmh": s["speed"],
        "heading_deg": s["heading"],
        "altitude_m": s["altitude"],
        "engine_rpm": 0 if vehicle.cab_state == "offline" else s["rpm"],
        "engine_temp_c": s["temp"],
        "coolant_temp_c": s["coolant"],
        "throttle_position_pct": s["throttle"],
        "fuel_level_pct": s["fuel"],
        "fuel_consumption_lph": s["lph"],
        "odometer_km": s["odometer"],
        "trip_distance_km": s["trip"],
        "ignition_on": vehicle.cab_state != "offline",
        "battery_voltage": s["battery"],
        "ambient_temp_c": s["ambient"],
        "tyre_pressure_front_psi": s["tyre_front"],
        "tyre_pressure_rear_psi": s["tyre_rear"],
        "gps": {"latitude": s["lat"], "longitude": s["lon"], "accuracy_m": s["accuracy"]},
        "fuel_type": vehicle.fuel_type,
        "body_type": vehicle.body_type,
        "cab_state": vehicle.cab_state,
        "platform": vehicle.platform,
        "trip_id": vehicle.trip_id,
        "loaded": vehicle.loaded,
    }


def city_event_message(ev, start_ts: float, end_ts: float, now: float) -> dict:
    """One city_event message (synthetic). The backend upserts by event_id."""
    return {
        "schema_version": SCHEMA_VERSION,
        "event_type": "city_event",
        "event_id": ev.event_id,
        "name": ev.name,
        "category": ev.category,
        "venue": ev.venue,
        "lat": ev.lat,
        "lon": ev.lon,
        "radius_m": ev.radius_m,
        "start": iso(start_ts),
        "end": iso(end_ts),
        "expected_attendance": ev.expected_attendance,
        "impact": ev.impact,
        "synthetic": True,
        "timestamp": iso(now),
    }


def key_of(msg: Dict) -> str:
    """Kafka message key: the vehicle for telemetry, the event id for city events."""
    return str(msg.get("asset_id") or msg.get("event_id") or "")
