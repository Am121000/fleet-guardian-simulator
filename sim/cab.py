"""Cab fleet model: car models, ride-hailing platform profiles, demand, fares, ratings, energy use, live trips and backfill.

EVERYTHING HERE IS SIMULATED. The platform profiles are illustrative numbers chosen to look like a plausible Bengaluru
city-cab day (8 to 15 trips, roughly 25% empty km, ratings between 4.4 and 4.9); they are not measured platform data.

Trip messages (event_type "cab_trip", Kafka key = asset_id):
  started    the passenger boards
  completed  the passenger is dropped (fare, rating, energy used)
  cancelled  the request ended before boarding

`empty_km` is the unloaded distance attributable to a trip: whatever the cab drove since its previous drop (cruising
while waiting) plus the drive to this pickup. `pickup_km` is only the drive to the pickup.
"""
from __future__ import annotations

import math
import random
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Tuple

from .messages import iso

IST = timezone(timedelta(hours=5, minutes=30))
OPS_RADIUS_M = 6500.0
PICKUP_RADIUS_M = 1500.0
BOOST_NEAR_EVENT = 2.5
POST_EVENT_SPIKE_S = 20 * 60
BASE_FARE, PER_KM, PER_MIN, MIN_FARE = 55.0, 13.5, 1.6, 120.0
PATH_RATIO = 1.3                       # driving distance is roughly 1.3x the straight line


# ---------------------------------------------------------------------------------------------------- car models
BODY_TYPES = ("hatchback", "sedan", "suv")        # "suv" includes MPVs such as the Ertiga and Innova


@dataclass(frozen=True)
class CarModel:
    name: str
    body: str                          # hatchback | sedan | suv
    fuel_type: str                     # cng | petrol | diesel | ev
    per_km: float                      # energy per km: kg (cng), litres (petrol, diesel) or kWh (ev)
    unit: str
    fare_mult: float                   # fare class: what the platforms charge for this category of car (illustrative)


# Eight models, cycled by vehicle index (idx % 8). The mileage, fare class and the request and trip-length multipliers
# below are ILLUSTRATIVE numbers for a plausible Bengaluru cab fleet, not measured data.
CAB_MODELS = [
    CarModel("Maruti Dzire", "sedan", "cng", 1 / 24.0, "kg", 1.00),
    CarModel("Toyota Etios", "sedan", "petrol", 1 / 14.0, "l", 1.00),
    CarModel("Hyundai Aura", "sedan", "cng", 1 / 24.0, "kg", 1.00),
    CarModel("Toyota Innova Crysta", "suv", "diesel", 1 / 10.5, "l", 1.45),
    CarModel("Tata Tigor EV", "sedan", "ev", 0.13, "kWh", 1.00),
    CarModel("Maruti WagonR", "hatchback", "cng", 1 / 26.0, "kg", 0.92),
    CarModel("Maruti Swift", "hatchback", "petrol", 1 / 16.0, "l", 0.92),
    CarModel("Maruti Ertiga", "suv", "cng", 1 / 20.0, "kg", 1.20),
]
# While idle, riders request smaller cars a little more often and big cars less often; SUVs also get longer trips.
REQUEST_RATE_MULT = {"hatchback": 1.05, "sedan": 1.00, "suv": 0.80}
TRIP_LENGTH_MULT = {"hatchback": 0.90, "sedan": 1.00, "suv": 1.25}


def model_of(idx: int) -> CarModel:
    return CAB_MODELS[idx % len(CAB_MODELS)]


def rate_mult(idx: int) -> float:
    return REQUEST_RATE_MULT[model_of(idx).body]


# ---------------------------------------------------------------------------------------------------- platforms
@dataclass(frozen=True)
class Platform:
    key: str
    label: str
    fare_mult: float
    peak_share: float
    offpeak_share: float
    cancel: float
    rating: float
    surge_p: float                     # probability of surge at peak
    typ_km: float                      # typical loaded trip length
    pay: Tuple[float, float, float]    # upi, card, cash


PLATFORMS: Dict[str, Platform] = {p.key: p for p in [
    Platform("uber", "Uber", 1.08, .38, .22, .07, 4.72, .25, 9.5, (.55, .25, .20)),
    Platform("ola", "Ola", 1.00, .27, .20, .10, 4.62, .15, 8.5, (.50, .20, .30)),
    Platform("rapido", "Rapido", 0.86, .25, .33, .06, 4.78, .05, 6.5, (.60, .10, .30)),
    Platform("namma_yatri", "Namma Yatri", 0.94, .10, .25, .04, 4.82, .03, 7.0, (.40, .05, .55)),
]}
PLATFORM_KEYS = tuple(PLATFORMS)

# relative request rate by hour of the day (IST). Morning peak 8-10, evening peak 17-21, quiet 1-5.
DEMAND_CURVE = [.10, .05, .03, .03, .06, .15, .32, .60, .90, 1.0, .38, .24, .22, .20, .18, .24, .40, .80, 1.0, .90, .72, .48, .30, .16]
CRUISE_SHARE = 0.27                    # share of idle time spent cruising (the rest is parked at a stand)
CRUISE_KMH = 18.0
CITY_KMH = 22.0


def ist_hour(ts: float) -> float:
    return ((ts + 19800.0) % 86400.0) / 3600.0


def demand_weight(ts: float) -> float:
    h = ist_hour(ts)
    i = int(h) % 24
    f = h - int(h)
    return DEMAND_CURVE[i] * (1 - f) + DEMAND_CURVE[(i + 1) % 24] * f


def peak_factor(weight: float) -> float:
    return max(0.0, min(1.0, (weight - 0.35) / 0.45))


def cab_platform_weights(seed: int, idx: int) -> Dict[str, float]:
    """Fixed, deterministic platform preference of one cab (so cabs differ)."""
    rng = random.Random("w-%d-%d" % (seed, idx))
    w = {k: rng.uniform(0.4, 1.6) for k in PLATFORM_KEYS}
    w[rng.choice(PLATFORM_KEYS)] *= 1.6
    return w


def platform_probs(ts: float, cab_weights: Dict[str, float]) -> Dict[str, float]:
    pf = peak_factor(demand_weight(ts))
    p = {k: (pf * PLATFORMS[k].peak_share + (1 - pf) * PLATFORMS[k].offpeak_share) * cab_weights[k] for k in PLATFORM_KEYS}
    tot = sum(p.values())
    return {k: v / tot for k, v in p.items()}


def choose_platform(rng: random.Random, ts: float, cab_weights: Dict[str, float]) -> str:
    probs = platform_probs(ts, cab_weights)
    return rng.choices(list(probs), list(probs.values()))[0]


def class_mult(idx: int) -> float:
    """Fare class of the cab's model: hatchback 0.92, sedan 1.00, Ertiga 1.20, Innova Crysta 1.45 (illustrative)."""
    return model_of(idx).fare_mult


def compute_fare(platform: str, km: float, minutes: float, surge: float, idx: int = 0) -> float:
    raw = (BASE_FARE + PER_KM * km + PER_MIN * minutes) * class_mult(idx)
    return max(MIN_FARE, round(raw * PLATFORMS[platform].fare_mult * surge, 2))


def sample_surge(rng: random.Random, platform: str, ts: float, near_event: bool) -> float:
    pf = peak_factor(demand_weight(ts))
    p = PLATFORMS[platform].surge_p * (0.3 + 0.7 * pf)
    if near_event:
        p = min(0.9, p * BOOST_NEAR_EVENT)
    if rng.random() >= p:
        return 1.0
    return round(rng.uniform(1.4, 2.0) if near_event else rng.uniform(1.2, 1.8), 1)


def sample_payment(rng: random.Random, platform: str) -> str:
    return rng.choices(["upi", "card", "cash"], PLATFORMS[platform].pay)[0]


def sample_tip(rng: random.Random, payment: str) -> int:
    return rng.randint(10, 50) if payment != "cash" and rng.random() < 0.08 else 0


QUALITY_OFFSET = {0: -0.30, 2: -0.30}          # the two scripted misbehaving drivers rate lower
LAPSE_PENALTY = 0.6
CANCEL_MULT = {5: 2.0}                         # vehicle 5 cancels more as a driver


def sample_rating(rng: random.Random, platform: str, idx: int, lapse: bool) -> int:
    mu = PLATFORMS[platform].rating + QUALITY_OFFSET.get(idx, 0.0) - (LAPSE_PENALTY if lapse else 0.0) + 0.17
    return int(min(5, max(1, round(rng.gauss(mu, 0.55)))))


def sample_cancel_by(rng: random.Random, idx: int) -> str:
    return "driver" if rng.random() < (0.8 if idx == 5 else 0.35) else "rider"


# ---------------------------------------------------------------------------------------------------- energy
def efficiency_penalty(idx: int, days_ago: float = 0.0, tyre_front: Optional[float] = None, base_temp: Optional[float] = None) -> float:
    """Extra energy per km caused by the maintenance faults (vehicle 6: slow tyre leak, vehicle 8: cooling fault).

    Backfill (days_ago given): ramps up over the last 3 days. Live: continues from where the backfill ended and follows
    the live tyre pressure / engine baseline temperature."""
    if idx == 6:
        if tyre_front is None:
            return 0.09 * max(0.0, min(1.0, 1 - days_ago / 3.0)) ** 0.5
        return min(0.12, 0.09 + max(0.0, 34.0 - tyre_front) * 0.006)
    if idx == 8:
        if base_temp is None:
            return 0.04 * max(0.0, min(1.0, 1 - days_ago / 3.0))
        return min(0.05, 0.04 + max(0.0, base_temp - 90.0) * 0.004)
    return 0.0


def energy_used(rng: random.Random, idx: int, km_total: float, penalty: float) -> float:
    return round(km_total * model_of(idx).per_km * (1 + penalty) * rng.gauss(1.0, 0.04), 3)


# ---------------------------------------------------------------------------------------------------- places
AREAS = [("Koramangala", 12.9352, 77.6245), ("Indiranagar", 12.9784, 77.6408), ("MG Road", 12.9756, 77.6068),
         ("Whitefield", 12.9698, 77.7500), ("Rajajinagar", 12.9917, 77.5545), ("Jayanagar", 12.9250, 77.5938),
         ("Hebbal", 13.0358, 77.5970), ("Shivajinagar", 12.9857, 77.6057), ("Malleshwaram", 13.0035, 77.5643),
         ("Richmond Town", 12.9611, 77.5997), ("Banashankari", 12.9255, 77.5468), ("Marathahalli", 12.9569, 77.7011)]


def zone_of(lat: float, lon: float) -> str:
    c = math.cos(math.radians(lat))
    return min(AREAS, key=lambda a: (a[1] - lat) ** 2 + ((a[2] - lon) * c) ** 2)[0]


def place(lat: float, lon: float) -> dict:
    return {"lat": round(lat, 6), "lon": round(lon, 6), "zone": zone_of(lat, lon)}


def _dist_m(lat1, lon1, lat2, lon2) -> float:
    return math.hypot((lat1 - lat2) * 110540.0, (lon1 - lon2) * 111320.0 * math.cos(math.radians(lat1)))


class NodeIndex:
    """Drivable nodes inside the operating area, with a coarse grid for quick 'nodes near here' queries."""

    def __init__(self, net, max_center_m: float = OPS_RADIUS_M):
        self.net = net
        self.nodes = list(net.start_nodes(max_center_m))
        self.ll = [net.node_ll[n] for n in self.nodes]
        self.grid: Dict[Tuple[int, int], List[int]] = {}
        for i, (la, lo) in enumerate(self.ll):
            self.grid.setdefault((int(la / 0.01), int(lo / 0.01)), []).append(i)

    def near(self, lat: float, lon: float, radius_m: float) -> List[int]:
        cx, cy, out = int(lat / 0.01), int(lon / 0.01), []
        for dx in (-1, 0, 1):
            for dy in (-1, 0, 1):
                for i in self.grid.get((cx + dx, cy + dy), ()):
                    if _dist_m(lat, lon, self.ll[i][0], self.ll[i][1]) <= radius_m:
                        out.append(self.nodes[i])
        return out

    def ring(self, lat: float, lon: float, lo_m: float, hi_m: float) -> List[int]:
        return [self.nodes[i] for i, (la, lo) in enumerate(self.ll) if lo_m <= _dist_m(lat, lon, la, lo) <= hi_m]

    def pick_ring(self, rng: random.Random, lat: float, lon: float, lo_m: float, hi_m: float) -> Optional[int]:
        """A random node between lo_m and hi_m from the point (rejection sampling, with a full scan as the fallback)."""
        for _ in range(300):
            i = rng.randrange(len(self.nodes))
            if lo_m <= _dist_m(lat, lon, self.ll[i][0], self.ll[i][1]) <= hi_m:
                return self.nodes[i]
        cands = self.ring(lat, lon, lo_m, hi_m)
        return rng.choice(cands) if cands else None


def target_trip_km(rng: random.Random, platform: str, idx: int = 0) -> float:
    mult = TRIP_LENGTH_MULT[model_of(idx).body]
    return min(14.0, max(3.0, rng.lognormvariate(math.log(PLATFORMS[platform].typ_km * mult) - 0.08, 0.4)))


# ---------------------------------------------------------------------------------------------------- messages
def started_message(trip: dict) -> dict:
    return {
        "schema_version": "1.0", "event_type": "cab_trip", "status": "started", "trip_id": trip["trip_id"],
        "asset_id": trip["asset_id"], "platform": trip["platform"], "requested_at": iso(trip["requested_at"]),
        "started_at": iso(trip["started_at"]), "pickup": trip["pickup"], "drop": trip["drop"],
        "est_distance_km": trip["est_km"], "surge_multiplier": trip["surge"], "body_type": trip["body"], "timestamp": iso(trip["started_at"]),
    }


def completed_message(trip: dict, backfill: bool = False) -> dict:
    return {
        "schema_version": "1.0", "event_type": "cab_trip", "status": "completed", "trip_id": trip["trip_id"],
        "asset_id": trip["asset_id"], "platform": trip["platform"], "requested_at": iso(trip["requested_at"]),
        "started_at": iso(trip["started_at"]), "ended_at": iso(trip["ended_at"]), "pickup": trip["pickup"],
        "drop": trip["drop"], "distance_km": trip["km"], "empty_km": trip["empty_km"], "pickup_km": trip["pickup_km"],
        "duration_min": trip["minutes"], "fare_gross": trip["fare"], "surge_multiplier": trip["surge"], "tip": trip["tip"],
        "payment_mode": trip["payment"], "rider_rating": trip["rating"], "fuel_type": trip["fuel_type"],
        "energy_used": trip["energy"], "energy_unit": trip["energy_unit"], "body_type": trip["body"], "timestamp": iso(trip["ended_at"]),
        "backfill": backfill,
    }


def cancelled_message(trip: dict, backfill: bool = False) -> dict:
    return {
        "schema_version": "1.0", "event_type": "cab_trip", "status": "cancelled", "trip_id": trip["trip_id"],
        "asset_id": trip["asset_id"], "platform": trip["platform"], "requested_at": iso(trip["requested_at"]),
        "cancelled_at": iso(trip["cancelled_at"]), "cancel_by": trip["cancel_by"], "empty_km": trip["empty_km"],
        "pickup": trip["pickup"], "body_type": trip["body"], "timestamp": iso(trip["cancelled_at"]), "backfill": backfill,
    }


# ---------------------------------------------------------------------------------------------------- live agent
class CabAgent:
    """Drives one vehicle through idle -> to pickup -> boarding -> loaded -> idle, and offline breaks."""

    def __init__(self, vehicle, seed: int, demand: float, index: NodeIndex, events=None):
        self.v = vehicle
        self.idx = vehicle.idx
        self.demand = demand
        self.index = index
        self.events = events
        self.rng = random.Random("a-%d-%d" % (seed, vehicle.idx))
        self.weights = cab_platform_weights(seed, vehicle.idx)
        self.platform = max(self.weights, key=self.weights.get)
        self.model = model_of(vehicle.idx)
        self.state = "idle"
        self.trip: Optional[dict] = None
        self.phase, self.phase_until = "cruise", None
        self.offline_until: Optional[float] = None
        self.odo_drop = vehicle.odometer
        self.seq = 0
        vehicle.platform = self.platform

    # -- demand ---------------------------------------------------------------------------
    def boost(self, now: float, lat: float, lon: float) -> float:
        """x2.5 near a live event venue (2x its radius) and for 20 minutes after it ends."""
        if self.events is None:
            return 1.0
        for e in self.events.catalog:
            s, f = self.events.start_of(e), self.events.end_of(e)
            if s <= now < f + POST_EVENT_SPIKE_S and _dist_m(lat, lon, e.lat, e.lon) <= 2 * e.radius_m:
                return BOOST_NEAR_EVENT
        return 1.0

    def _free(self) -> bool:
        v = self.v
        return not v.route and v.heading_to is None and not v.free_roam

    def _set(self, state: str, trip_id: Optional[str] = None, loaded: bool = False) -> None:
        self.state = state
        v = self.v
        v.cab_state = "offline" if state == "offline" else "idle" if state == "idle" else "on_trip"
        v.trip_id, v.loaded = trip_id, loaded
        v.platform = None if state == "offline" else (self.trip["platform"] if self.trip else self.platform)

    # -- one tick ---------------------------------------------------------------------------
    def update(self, now: float, dt: float) -> List[dict]:
        v, rng = self.v, self.rng
        if self.state == "offline":
            v.hold = True
            if now >= self.offline_until:
                self.offline_until = None
                self.phase, self.phase_until = "cruise", now + rng.uniform(60, 120)
                self._set("idle")
            return []
        if self.state == "idle":
            if not self._free():
                v.hold = False                             # following a scripted route or heading to an event
                return []
            if self.phase_until is None:
                self.phase_until = now + rng.uniform(60, 180)
            if now >= self.phase_until:
                if self.phase == "cruise":
                    self.phase, self.phase_until = "park", now + rng.uniform(400, 800)
                else:
                    self.phase, self.phase_until = "cruise", now + rng.uniform(60, 150)
            v.hold = self.phase == "park"
            if rng.random() < dt / (6 * 3600.0):           # a break roughly every six hours
                self.offline_until = now + rng.uniform(600, 1500)
                v.hold = True
                self._set("offline")
                return []
            lat, lon = v.last_ll
            rate = self.demand * demand_weight(now) * rate_mult(self.idx) * self.boost(now, lat, lon)
            if rng.random() < 1.0 - math.exp(-rate * dt / 3600.0):
                return self._request(now)
            return []
        if self.state == "to_pickup":
            t = self.trip
            if t["cancel_at"] is not None and now >= t["cancel_at"]:
                return self._cancel(now, t["cancel_by"])
            if now - t["requested_at"] > 30 * 60:
                return self._cancel(now, "driver")
            if not v.route:
                if self._far(t["pickup_ll"], 250.0) and t["replans"] < 3:
                    t["replans"] += 1
                    v._plan_route(t["pickup_node"])
                    return []
                t["pickup_km"] = round(v.odometer - t["odo_request"], 3)
                self.state = "boarding"
                t["board_at"] = now + rng.uniform(25, 50)
                v.hold = True
            return []
        if self.state == "boarding":
            v.hold = True
            if now >= self.trip["board_at"]:
                return self._board(now)
            return []
        if self.state == "loaded":
            t = self.trip
            if not v.route:
                if self._far(t["drop_ll"], 250.0) and t["replans"] < 3:
                    t["replans"] += 1
                    v._plan_route(t["drop_node"])
                    return []
                return self._complete(now)
            if now - t["started_at"] > 100 * 60:
                return self._complete(now)
        return []

    def _far(self, ll: Tuple[float, float], metres: float) -> bool:
        la, lo = self.v.last_ll
        return _dist_m(la, lo, ll[0], ll[1]) > metres

    # -- lifecycle ---------------------------------------------------------------------------
    def _request(self, now: float) -> List[dict]:
        v, rng = self.v, self.rng
        lat, lon = v.last_ll
        nodes = self.index.near(lat, lon, PICKUP_RADIUS_M)
        if not nodes:
            return []
        node = rng.choice(nodes)
        platform = choose_platform(rng, now, self.weights)
        near_event = self.boost(now, lat, lon) > 1.0
        self.seq += 1
        la, lo = v.net.node_ll[node]
        p_cancel = PLATFORMS[platform].cancel * CANCEL_MULT.get(self.idx, 1.0)
        pickup_s = max(60.0, _dist_m(lat, lon, la, lo) / (CRUISE_KMH / 3.6))
        cancels = rng.random() < p_cancel
        self.trip = {
            "trip_id": "T-%s-%d-%d" % (v.id.replace("-", ""), int(now), self.seq), "asset_id": v.id, "platform": platform,
            "requested_at": now, "pickup_node": node, "pickup_ll": (la, lo), "pickup": place(la, lo), "body": self.model.body,
            "surge": sample_surge(rng, platform, now, near_event), "odo_request": v.odometer, "replans": 0,
            "cancel_at": now + rng.uniform(0.3, 0.8) * pickup_s if cancels else None,
            "cancel_by": sample_cancel_by(rng, self.idx),
            "lapse0": v.lapse_ticks, "brakes0": v.hard_brakes,
        }
        self.platform = platform
        v._plan_route(node)
        v.hold = False
        self._set("to_pickup", self.trip["trip_id"])
        return []

    def _cancel(self, now: float, by: str) -> List[dict]:
        t, v = self.trip, self.v
        t["cancelled_at"], t["cancel_by"] = now, by
        t["empty_km"] = round(v.odometer - self.odo_drop, 3)
        msg = cancelled_message(t)
        self.odo_drop = v.odometer
        self.trip = None
        v.route = []
        self.phase, self.phase_until = "cruise", now + self.rng.uniform(60, 120)
        self._set("idle")
        return [msg]

    def _board(self, now: float) -> List[dict]:
        t, v, rng = self.trip, self.v, self.rng
        lat, lon = v.last_ll
        km_target = target_trip_km(rng, t["platform"], self.idx)
        straight = km_target / PATH_RATIO * 1000.0
        dnode = self.index.pick_ring(rng, lat, lon, 0.75 * straight, 1.25 * straight) or v.b
        for _ in range(4):
            v._plan_route(dnode)
            if v.route:
                break
            dnode = self.index.pick_ring(rng, lat, lon, 1500.0, 12000.0) or dnode
        dla, dlo = v.net.node_ll[dnode]
        t.update({"drop_node": dnode, "drop_ll": (dla, dlo), "drop": place(dla, dlo), "started_at": now,
                  "odo_board": v.odometer, "empty_km": round(v.odometer - self.odo_drop, 3),
                  "est_km": round(_dist_m(lat, lon, dla, dlo) / 1000.0 * PATH_RATIO, 2), "replans": 0,
                  "lapse0": v.lapse_ticks, "brakes0": v.hard_brakes})
        v.hold = False
        self._set("loaded", t["trip_id"], loaded=True)
        return [started_message(t)]

    def _complete(self, now: float) -> List[dict]:
        t, v, rng = self.trip, self.v, self.rng
        km = round(max(0.05, v.odometer - t["odo_board"]), 2)
        minutes = round(max(0.1, (now - t["started_at"]) / 60.0), 1)
        payment = sample_payment(rng, t["platform"])
        lapse = v.lapse_ticks > t["lapse0"] or v.hard_brakes > t["brakes0"]
        penalty = efficiency_penalty(self.idx, tyre_front=v.tyre_front if self.idx == 6 else None,
                                     base_temp=v.base_temp if self.idx == 8 else None)
        t.update({
            "ended_at": now, "km": km, "minutes": minutes, "payment": payment, "tip": sample_tip(rng, payment),
            "fare": compute_fare(t["platform"], km, minutes, t["surge"], self.idx), "rating": sample_rating(rng, t["platform"], self.idx, lapse),
            "fuel_type": self.model.fuel_type, "energy_unit": self.model.unit,
            "energy": energy_used(rng, self.idx, t["empty_km"] + km, penalty),
        })
        msg = completed_message(t)
        self.odo_drop = v.odometer
        self.trip = None
        self.phase, self.phase_until = "cruise", now + rng.uniform(60, 180)
        self._set("idle")
        return [msg]


# ---------------------------------------------------------------------------------------------------- backfill
SHIFT_STARTS = [6.0, 11.0, 7.0, 13.0, 8.0, 12.0]       # hour of day (IST) a cab's shift begins, by vehicle index
SHIFT_HOURS = 10.0


def _exp_wait(rng: random.Random, rate_per_h: float) -> float:
    """Seconds until the next request (capped at 100 minutes)."""
    if rate_per_h <= 0:
        return 6000.0
    return min(6000.0, rng.expovariate(rate_per_h / 3600.0))


def backfill_messages(seed: int, n_vehicles: int, days: int, now: float, index: NodeIndex, demand: float = 9.0) -> List[dict]:
    """Historical completed/cancelled trips for every cab, deterministic for a seed, with stable trip ids
    (H-<vehicle>-<IST date>-<n>) so a replay upserts instead of duplicating. Ends 60 s before `now`."""
    out: List[dict] = []
    today = datetime.fromtimestamp(now, IST).date()
    for idx in range(n_vehicles):
        asset = "VH-%d" % (1001 + idx)
        weights, model = cab_platform_weights(seed, idx), model_of(idx)
        for back in range(days, -1, -1):
            date = today - timedelta(days=back)
            rng = random.Random("b-%d-%d-%d" % (seed, idx, date.toordinal()))
            midnight = datetime(date.year, date.month, date.day, tzinfo=IST).timestamp()
            start = midnight + (SHIFT_STARTS[idx % len(SHIFT_STARTS)] + rng.uniform(-0.5, 0.5)) * 3600
            end = start + (SHIFT_HOURS + rng.uniform(-1.0, 1.0)) * 3600
            break_at = start + (end - start) * rng.uniform(0.45, 0.6)
            break_done = False
            free_at, n = start, 0
            while True:
                t = free_at + _exp_wait(rng, demand * demand_weight(free_at) * rate_mult(idx))
                if t >= end:
                    break
                if not break_done and t >= break_at:
                    break_done = True
                    free_at = max(free_at, break_at) + rng.uniform(1500, 2400)
                    continue
                wait_s = t - free_at
                n += 1
                platform = choose_platform(rng, t, weights)
                near = index.nodes[rng.randrange(len(index.nodes))]
                pla, plo = index.net.node_ll[near]
                trip_id = "H-%s-%s-%02d" % (asset.replace("-", ""), date.isoformat(), n)
                cruise_km = min(wait_s, 3000.0) * CRUISE_SHARE * CRUISE_KMH / 3600.0 * rng.uniform(0.6, 1.4)
                pickup_km = round(rng.uniform(0.6, 2.0), 3)
                empty_km = round(cruise_km + pickup_km, 3)
                requested = t
                at_pickup = requested + pickup_km / CITY_KMH * 3600 * rng.uniform(0.8, 1.3)
                trip = {"trip_id": trip_id, "asset_id": asset, "platform": platform, "requested_at": requested, "pickup": place(pla, plo),
                        "empty_km": empty_km, "pickup_km": pickup_km, "body": model.body}
                if rng.random() < PLATFORMS[platform].cancel * CANCEL_MULT.get(idx, 1.0):
                    trip.update({"cancelled_at": requested + rng.uniform(0.3, 0.8) * (at_pickup - requested),
                                 "cancel_by": sample_cancel_by(rng, idx)})
                    trip["empty_km"] = round(cruise_km + pickup_km * rng.uniform(0.2, 0.7), 3)
                    if trip["cancelled_at"] <= now - 60:
                        out.append(cancelled_message(trip, backfill=True))
                    free_at = trip["cancelled_at"]
                    continue
                km = round(target_trip_km(rng, platform, idx), 2)
                speed = CITY_KMH * rng.uniform(0.8, 1.2)
                minutes = round(km / speed * 60.0, 1)
                started = at_pickup + rng.uniform(25, 50)
                ended = started + minutes * 60.0
                dnode = index.pick_ring(rng, pla, plo, 0.75 * km / PATH_RATIO * 1000.0, 1.25 * km / PATH_RATIO * 1000.0) or near
                dla, dlo = index.net.node_ll[dnode]
                surge = sample_surge(rng, platform, requested, False)
                payment = sample_payment(rng, platform)
                lapse = rng.random() < (0.15 if idx in QUALITY_OFFSET else 0.015)
                days_ago = max(0.0, (now - ended) / 86400.0)
                trip.update({
                    "started_at": started, "ended_at": ended, "drop": place(dla, dlo), "km": km, "minutes": minutes, "surge": surge,
                    "fare": compute_fare(platform, km, minutes, surge, idx), "payment": payment, "tip": sample_tip(rng, payment),
                    "rating": sample_rating(rng, platform, idx, lapse), "fuel_type": model.fuel_type, "energy_unit": model.unit,
                    "energy": energy_used(rng, idx, empty_km + km, efficiency_penalty(idx, days_ago=days_ago)),
                })
                if ended <= now - 60:
                    out.append(completed_message(trip, backfill=True))
                free_at = ended
    out.sort(key=lambda m: (m["timestamp"], m["trip_id"]))
    return out
