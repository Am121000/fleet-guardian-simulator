"""Enrichment stage: turns a bare device packet from the Condense Data Simulator into a fleet-aware event.

A real telematics unit knows its own id, position and sensors, nothing about the business. This module adds what the
platform needs: fleet master data (registration, depot, driver, vehicle class), geographic context (nearest city,
distance from the operating area) and a few derived flags. Enrichment never drops or rewrites the device's own
values, it only adds fields, and it never raises: a packet it cannot interpret is passed back unchanged.

The master data below is synthetic (invented registrations, depots and driver numbers), generated deterministically
from the asset id so the same truck always gets the same record.
"""
from __future__ import annotations

import math
import re
import zlib
from typing import Optional

from .messages import iso

SERVICE_CITY = "Bengaluru"
SERVICE_RADIUS_KM = 60.0
ENRICHER = "fleet-guardian-enricher/1"

# (name, state, lat, lon): coarse reference points for "where is this vehicle"
CITIES = [
    ("Bengaluru", "Karnataka", 12.9716, 77.5946), ("Mysuru", "Karnataka", 12.2958, 76.6394),
    ("Mangaluru", "Karnataka", 12.9141, 74.8560), ("Chennai", "Tamil Nadu", 13.0827, 80.2707),
    ("Coimbatore", "Tamil Nadu", 11.0168, 76.9558), ("Kochi", "Kerala", 9.9312, 76.2673),
    ("Hyderabad", "Telangana", 17.3850, 78.4867), ("Pune", "Maharashtra", 18.5204, 73.8567),
    ("Mumbai", "Maharashtra", 19.0760, 72.8777), ("Ahmedabad", "Gujarat", 23.0225, 72.5714),
    ("Delhi", "Delhi", 28.6139, 77.2090), ("Jaipur", "Rajasthan", 26.9124, 75.7873),
    ("Lucknow", "Uttar Pradesh", 26.8467, 80.9462), ("Nagpur", "Maharashtra", 21.1458, 79.0882),
    ("Kolkata", "West Bengal", 22.5726, 88.3639), ("Bhopal", "Madhya Pradesh", 23.2599, 77.4126),
]
DEPOTS = ["Whitefield hub", "Electronic City hub", "Hebbal hub", "Yeshwanthpur hub", "Koramangala hub"]
RTO = {"Karnataka": "KA", "Tamil Nadu": "TN", "Kerala": "KL", "Telangana": "TS", "Maharashtra": "MH", "Gujarat": "GJ",
       "Delhi": "DL", "Rajasthan": "RJ", "Uttar Pradesh": "UP", "West Bengal": "WB", "Madhya Pradesh": "MP"}
LOW_FUEL_PCT, LOW_TYRE_PSI, HOT_ENGINE_C = 15.0, 28.0, 105.0


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    a = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2
    return 6371.0 * 2 * math.asin(math.sqrt(a))


def nearest_city(lat: float, lon: float):
    best = min(CITIES, key=lambda c: haversine_km(lat, lon, c[2], c[3]))
    return best, haversine_km(lat, lon, best[2], best[3])


def master_record(asset_id: str, asset_type: str = "") -> dict:
    """Deterministic synthetic fleet-register entry for an asset."""
    h = zlib.crc32(asset_id.encode())
    m = re.search(r"(\d+)$", asset_id)
    n = int(m.group(1)) if m else (h % 90) + 10
    n = n - 1000 if n > 1000 else n
    freight = asset_type in ("heavy_vehicle", "truck", "")
    return {
        "registration": "KA-%02d-%s-%04d" % (1 + h % 60, chr(65 + (h >> 8) % 26) + chr(65 + (h >> 16) % 26), 1000 + h % 9000),
        "depot": DEPOTS[h % len(DEPOTS)],
        "driver": "Driver %d" % max(1, n),
        "vehicle_class": "freight" if freight else "passenger",
        "fleet_segment": "other_asset" if freight else "cab",
    }


def enrich(msg: dict, now: Optional[float] = None) -> dict:
    """Return a copy of a telemetry packet with master data, geo context and derived flags added."""
    if not isinstance(msg, dict) or msg.get("event_type") not in (None, "fleet_telemetry"):
        return msg                                            # trips, city events, anything else passes through untouched
    out = dict(msg)
    asset = str(msg.get("asset_id") or msg.get("device_id") or "")
    if not asset:
        return msg
    out.setdefault("event_type", "fleet_telemetry")
    out.update(master_record(asset, str(msg.get("asset_type") or "")))
    gps = msg.get("gps") if isinstance(msg.get("gps"), dict) else {}
    try:
        lat, lon = float(gps["latitude"]), float(gps["longitude"])
        (city, state, _, _), dist = nearest_city(lat, lon)
        base = CITIES[0]
        from_base = haversine_km(lat, lon, base[2], base[3])
        out["geo"] = {"nearest_city": city, "state": state, "distance_to_city_km": round(dist, 1),
                      "distance_to_service_area_km": round(from_base, 1),
                      "in_service_area": from_base <= SERVICE_RADIUS_KM}
    except (KeyError, TypeError, ValueError):
        out["geo"] = None
    spd = _f(msg.get("speed_kmh"))
    out["speed_band"] = None if spd is None else "stopped" if spd < 2 else "city" if spd < 50 else "highway"
    flags = []
    if (_f(msg.get("fuel_level_pct")) or 100) < LOW_FUEL_PCT:
        flags.append("low_fuel")
    tyres = [_f(msg.get("tyre_pressure_front_psi")), _f(msg.get("tyre_pressure_rear_psi"))]
    if any(t is not None and t < LOW_TYRE_PSI for t in tyres):
        flags.append("low_tyre_pressure")
    if (_f(msg.get("engine_temp_c")) or 0) > HOT_ENGINE_C:
        flags.append("engine_hot")
    out["flags"] = flags
    out["enriched"] = True
    out["enriched_by"] = ENRICHER
    out["enriched_at"] = iso(now) if now is not None else None
    if out["enriched_at"] is None:
        del out["enriched_at"]
    return out


def _f(v) -> Optional[float]:
    try:
        return None if v is None else float(v)
    except (TypeError, ValueError):
        return None


# ------------------------------------------------------------------------------------------ truck -> cab adaptation
from datetime import datetime  # noqa: E402

from .cab import model_of  # noqa: E402

BLR_BOX = (12.86, 13.07, 77.46, 77.74)           # lat_min, lat_max, lon_min, lon_max: the operating area
ANCHORS = [(12.9767, 77.5713), (12.9352, 77.6245), (12.9719, 77.6412), (12.9698, 77.7500),
           (12.8452, 77.6602), (13.0358, 77.5970), (12.9308, 77.5838), (13.0285, 77.5400)]
# Signals a passenger car has too: kept. Everything else the heavy-vehicle packet carries is dropped.
KEEP = ("schema_version", "event_type", "device_id", "timestamp", "speed_kmh", "heading_deg", "altitude_m", "engine_rpm",
        "engine_temp_c", "coolant_temp_c", "throttle_position_pct", "fuel_level_pct", "ignition_on", "battery_voltage",
        "ambient_temp_c")
DROP_REASON = {"asset_type": "heavy vehicle", "make_model": "truck model", "fuel_consumption_lph": "truck-scale burn rate",
               "odometer_km": "truck odometer", "trip_distance_km": "truck trip meter", "gps": "not on Bengaluru roads",
               "tyre_pressure_front_psi": "truck tyre pressure", "tyre_pressure_rear_psi": "truck tyre pressure"}


def _ts(value) -> Optional[float]:
    try:
        return datetime.strptime(str(value).replace("Z", "+0000"), "%Y-%m-%dT%H:%M:%S.%f%z").timestamp()
    except ValueError:
        try:
            return datetime.strptime(str(value).replace("Z", "+0000"), "%Y-%m-%dT%H:%M:%S%z").timestamp()
        except ValueError:
            return None


class CabAdapter:
    """Turns a heavy-vehicle packet from the Condense Data Simulator into a cab packet for the Bengaluru platform.

    Kept: the signals a car also has (speed, heading, engine and coolant temperature, rpm, throttle, fuel/charge level,
    battery, ambient, ignition, timestamp). Dropped: truck-only values (model, tyre pressure, odometer, trip meter,
    burn rate) and the GPS fix, because the source scatters trucks across India. The cab's position is instead
    dead-reckoned inside Bengaluru from the device's own speed and heading, starting at a fixed anchor per asset.
    Each source asset becomes a cab with a cab model from the catalog. All of it is marked in the packet
    (`adapted_from`, `position_source`, `dropped_fields`) so nothing here passes as real vehicle data.
    """

    def __init__(self):
        self.pos = {}                                   # asset -> (lat, lon, ts)

    def __call__(self, msg: dict, now: Optional[float] = None) -> dict:
        if not isinstance(msg, dict) or msg.get("event_type") not in (None, "fleet_telemetry") \
                or msg.get("asset_type") != "heavy_vehicle" or not msg.get("asset_id"):
            return enrich(msg, now)
        src = str(msg["asset_id"])
        m = re.search(r"(\d+)$", src)
        n = int(m.group(1)) if m else (zlib.crc32(src.encode()) % 90) + 1
        cab = model_of(n - 1)
        ts = _ts(msg.get("timestamp"))
        heading = _f(msg.get("heading_deg")) or 0.0
        speed = _f(msg.get("speed_kmh")) or 0.0
        lat, lon, last = self.pos.get(src, (*ANCHORS[(n - 1) % len(ANCHORS)], ts))
        if ts is not None and last is not None and 0 < ts - last <= 5:
            dist = speed / 3.6 * (ts - last)
            r = math.radians(heading)
            lat += math.cos(r) * dist / 111320.0
            lon += math.sin(r) * dist / (111320.0 * math.cos(math.radians(lat)))
            if not (BLR_BOX[0] <= lat <= BLR_BOX[1] and BLR_BOX[2] <= lon <= BLR_BOX[3]):     # turn around at the edge
                lat = min(max(lat, BLR_BOX[0]), BLR_BOX[1])
                lon = min(max(lon, BLR_BOX[2]), BLR_BOX[3])
                heading = (heading + 180.0) % 360.0
        self.pos[src] = (lat, lon, ts if ts is not None else last)
        out = {k: msg[k] for k in KEEP if k in msg}
        out.update({
            "asset_id": "VH-%d" % (1100 + n), "asset_type": "passenger_car", "make_model": cab.name,
            "fuel_type": cab.fuel_type, "body_type": cab.body, "heading_deg": round(heading, 2),
            "gps": {"latitude": round(lat, 6), "longitude": round(lon, 6),
                    "accuracy_m": (msg.get("gps") or {}).get("accuracy_m", 5)},
            "cab_state": "offline" if msg.get("ignition_on") is False else "idle",
            "adapted_from": "heavy_vehicle", "source_asset_id": src, "position_source": "dead_reckoned",
            "dropped_fields": sorted(k for k in DROP_REASON if k in msg),
        })
        return enrich(out, now)
