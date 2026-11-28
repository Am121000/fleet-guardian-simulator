"""Cabs that drive along real OpenStreetMap roads (and optionally take ride-hailing trips), plus the fleet that coordinates them.

Behaviour per vehicle index (so every demo has signal):
  0, 1, 2   one scripted lapse each, 2 to 7 minutes after start: speeding / engine overheating / hard braking then speeding
  3, 4      start with low fuel
  5         leaves the 7 km operating area once (geofence exit)
  6         front tyre slow puncture       -0.006 psi per emitted tick (about 0.4 psi/min), floor 20 psi
  7         failing charging system        battery -0.0005 V per tick (about 0.03 V/min), 13.9 V toward 11.6 V, then flat
  8         failing cooling system         engine baseline +0.008 C per tick while moving (about 0.5 C/min), up to 106 C
  9         recurring short overheating episodes
  others    healthy drivers: rare, brief, random lapses (about one speeding episode per vehicle per hour)
Vehicles drive in real time (SIM_SCALE=1): the distance covered matches the speed that is reported. The maintenance
faults are accelerated (real faults develop over days) so a demo shows them within minutes.
All degradation rates apply per EMITTED TICK (one telemetry message per vehicle), not per wall-clock second.

With trips enabled each cab idles (cruising a little, mostly parked at a stand), receives ride requests that follow an
hourly demand curve, drives to the pickup, boards the passenger, drives to the drop and completes the trip (sim/cab.py).

While a city event is active, vehicles within 2x its radius slow to 45% of cruise speed (congestion) and a share of
vehicles (default 25%) are routed to the venue, then roam again. Selection is deterministic for a given seed.
"""
from __future__ import annotations

import math
import random
import zlib
from typing import Dict, List, Optional, Set, Tuple

from .cab import CabAgent, NodeIndex, model_of
from .events import CityEvent, EventSchedule
from .messages import telemetry_message
from .roads import RoadNetwork

CENTER = (12.9716, 77.5946)
SCENARIO_TARGETS = {0: (12.9763, 77.5929), 1: (12.958, 77.642)}   # school zone, no-go-east
OPS_RADIUS_M = 6900.0
CONGESTION_FACTOR = 0.45
CONGESTION_RADIUS_X = 2.0
SPAWN_NEAR_EVENT_M = 1100.0                  # at start, vehicles already around an active event are placed near its venue
NO_DISPATCH = (0, 1, 5)                      # scripted routes keep their own destination
TYRE_LEAK_PSI = 0.006
TYRE_FLOOR_PSI = 20.0
BATTERY_DRIFT_V = 0.0005
BATTERY_FLOOR_V = 11.6
ENGINE_CREEP_C = 0.008
ENGINE_CREEP_MAX_C = 106.0


def meters_between(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    return math.hypot((lat1 - lat2) * 110540.0, (lon1 - lon2) * 111320.0 * math.cos(math.radians(lat1)))


class RoadVehicle:
    def __init__(self, idx: int, rng: random.Random, net: RoadNetwork):
        self.rng = rng
        self.idx = idx
        self.net = net
        self.id = "VH-%d" % (1001 + idx)
        self.device_id = "TCU_%d" % (1001 + idx)
        cm = model_of(idx)
        self.make_model, self.fuel_type, self.body_type = cm.name, cm.fuel_type, cm.body
        self.hold = False                                   # parked: target speed 0 (waiting at a stand, boarding, offline)
        self.cab_state, self.platform, self.trip_id, self.loaded = "idle", None, None, False
        self.lapse_ticks = self.hard_brakes = 0             # counted so a trip can be rated down for a lapse during it
        self.speed = rng.uniform(20, 40)
        self.temp = 90.0 + rng.uniform(-1.0, 1.0)         # start at operating temperature
        self.base_temp = 90.0                              # temperature the engine settles to
        self.fuel = rng.uniform(40, 95)
        if idx == 3:
            self.fuel = 15.0
        if idx == 4:
            self.fuel = 21.0
        self.burst = 0
        self.heat = 0
        self.age = 0
        acts = {0: ["overspeed"], 1: ["heat"], 2: ["brake", "overspeed"]}.get(idx, [])
        self.script = [(rng.randint(120, 360) + 70 * i, a) for i, a in enumerate(acts)]   # (age in ticks, action)
        self.degrade = {6: "tyre", 7: "battery", 8: "engine", 9: "heat"}.get(idx)
        self.odometer = rng.uniform(40000, 90000)
        self.trip = rng.uniform(0, 30)
        self.tyre_front = 34.0 + rng.uniform(-0.6, 0.6)
        self.tyre_rear = 34.0 + rng.uniform(-0.6, 0.6)
        self.battery = 13.9 if self.degrade == "battery" else 13.8 + rng.uniform(0.0, 0.1)
        self.slow = 1.0                                    # congestion factor set by the fleet
        self.heading_to: Optional[str] = None              # event id this vehicle is heading to
        self.dispatched_to: Optional[str] = None           # event id it was sent to (placed near it, or routed)
        self.cruise = rng.uniform(0.72, 0.92)              # fraction of the limit this driver cruises at
        # road state
        self.a = rng.choice(net.start_nodes(5500))
        self.came_from: Optional[int] = None
        self.route: List[int] = []
        self.free_roam = False
        self.left_once = False
        self.stop_ticks = 0
        self.b, self.way, self.length, self.bearing = net.random_next(self.a, None, rng, OPS_RADIUS_M)
        self.s = rng.uniform(0, self.length)
        self.nxt = self._choose_next()
        target = SCENARIO_TARGETS.get(idx)
        if target:
            self._plan_route(net.nearest_node(*target))
        self.last_ll: Tuple[float, float] = self.position()

    # -- routing -----------------------------------------------------------------------------
    def _plan_route(self, dst: int) -> None:
        path = self.net.shortest_path(self.b, dst)
        self.route = path[1:] if len(path) > 1 else []
        self.nxt = self._choose_next()                       # the next edge must follow the new route, not the old roam

    def place_near(self, lat: float, lon: float, radius_m: float) -> bool:
        """Put the vehicle on a road within radius_m of a point (it was already in the area when the event began)."""
        nodes = [n for n in self.net.drive_nodes() if meters_between(self.net.node_ll[n][0], self.net.node_ll[n][1], lat, lon) <= radius_m]
        if not nodes:
            return False
        self.a, self.came_from, self.route = self.rng.choice(nodes), None, []
        self.b, self.way, self.length, self.bearing = self.net.random_next(self.a, None, self.rng, OPS_RADIUS_M)
        self.s = self.rng.uniform(0, self.length)
        self.nxt = self._choose_next()
        self.last_ll = self.position()
        return True

    def go_to(self, lat: float, lon: float, event_id: str) -> None:
        self._plan_route(self.net.nearest_node(lat, lon))
        self.heading_to = event_id if self.route else None

    def _choose_next(self):
        net = self.net
        if self.route:
            nxt = net.edge(self.b, self.route[0])
            if nxt is not None:
                return nxt
            self.route = []
        radius = 1e9 if self.free_roam else OPS_RADIUS_M
        return net.random_next(self.b, self.a, self.rng, radius, heading=self.bearing)

    def _arrive(self) -> None:
        if self.route and self.route[0] == self.nxt[0]:
            self.route.pop(0)
        self.came_from, self.a = self.a, self.b
        self.b, self.way, self.length, self.bearing = self.nxt
        self.s = 0.0
        if self.idx == 5 and self.cab_state == "idle":              # the scripted geofence exit: leave the area once, then come back
            if not self.left_once and self.age > 30 and not self.free_roam and not self.route:
                self.left_once = True
                self._send_out_of_area()
            elif self.free_roam and not self.route:
                self.free_roam = False
                self._plan_route(self.net.nearest_node(*CENTER))
        self.nxt = self._choose_next()
        if self.rng.random() < 0.05:                       # junction / traffic light
            self.stop_ticks = self.rng.randint(2, 5)

    def _send_out_of_area(self) -> None:
        net = self.net
        far = [n for n in net.drive_nodes() if 7100 < net.center_dist[n] < 7500]
        if far:
            self.free_roam = True
            self._plan_route(self.rng.choice(far))

    # -- speed -------------------------------------------------------------------------------
    def limit(self) -> float:
        return float(self.net.ways[self.way]["limit"])

    def cruise_target(self) -> float:
        if self.hold:
            return 0.0
        if self.stop_ticks > 0:
            self.stop_ticks -= 1
            return 0.0
        target = self.limit() * self.cruise * self.slow
        remaining = self.length - self.s
        if remaining < 60:                                  # approaching a turn: slow down
            turn = abs(((self.nxt[3] - self.bearing + 540) % 360) - 180)
            if turn > 35:
                target = min(target, 18.0)
            elif turn > 15:
                target = min(target, 30.0)
        return target

    def speeding_target(self) -> float:
        return self.limit() * self.rng.uniform(1.25, 1.55)

    def move(self, dist: float) -> None:
        guard = 0
        while dist > 0 and guard < 60:
            guard += 1
            remain = self.length - self.s
            if dist < remain:
                self.s += dist
                return
            dist -= remain
            self._arrive()

    def position(self) -> Tuple[float, float]:
        la, lo = self.net.node_ll[self.a]
        lb, ob = self.net.node_ll[self.b]
        t = 0.0 if self.length <= 0 else min(1.0, self.s / self.length)
        return la + (lb - la) * t, lo + (ob - lo) * t

    # -- one tick -------------------------------------------------------------------------------
    def step(self, dt: float, scale: float) -> dict:
        r = self.rng
        self.age += 1
        brake_now = False
        if self.script and self.age >= self.script[0][0]:
            act = self.script.pop(0)[1]
            if act == "overspeed":
                self.burst = 16
            elif act == "heat":
                self.heat = 420
            elif act == "brake":
                self.speed = max(self.speed, self.limit() * 1.7)
        if self.burst == 0 and r.random() < 0.0003:
            self.burst = r.randint(8, 16)
        if self.burst > 0:
            self.lapse_ticks += 1
        heat_vehicle = self.degrade == "heat"
        if self.heat == 0 and r.random() < (0.002 if heat_vehicle else 0.00004):
            self.heat = r.randint(45, 70) if heat_vehicle else r.randint(200, 320)
        if r.random() < 0.00025 and self.speed > 0.7 * self.limit() and self.speed > 25:
            self.speed = max(3.0, self.speed - r.uniform(0.6, 0.9) * self.speed)    # harsh braking event
            brake_now = True
            self.hard_brakes += 1
        target = 0.0 if self.hold else (self.speeding_target() if self.burst > 0 else self.cruise_target())
        self.burst = max(0, self.burst - 1)
        if not brake_now:
            delta = (target - self.speed) * 0.35 + r.uniform(-1.5, 1.5)
            self.speed = max(0.0, self.speed + max(-9.0, min(8.0, delta)))
        if self.heat > 0:                                  # overheating: a few degrees per minute (more for idx 9)
            self.temp += r.uniform(0.18, 0.26) if heat_vehicle else r.uniform(0.04, 0.07)   # degrees per tick (heat_vehicle is a fast fault)
            self.heat -= 1
        else:
            self.temp += (self.base_temp - self.temp) * 0.03 + r.uniform(-0.4, 0.4)
        self.fuel -= 0.004 + 0.00022 * self.speed
        if self.fuel < 2.0:
            self.fuel = 90.0                               # visited a station
        # maintenance-demo degradations (per tick)
        if self.degrade == "tyre":
            self.tyre_front = max(TYRE_FLOOR_PSI, self.tyre_front - TYRE_LEAK_PSI)
        elif self.degrade == "battery":
            self.battery = max(BATTERY_FLOOR_V, self.battery - BATTERY_DRIFT_V)
        elif self.degrade == "engine" and self.speed > 5:
            self.base_temp = min(ENGINE_CREEP_MAX_C, self.base_temp + ENGINE_CREEP_C)
        dist = self.speed / 3.6 * dt * scale
        self.move(dist)
        self.odometer += dist / 1000.0
        self.trip += dist / 1000.0
        lat, lon = self.position()
        self.last_ll = (lat, lon)
        if self.heading_to and not self.route:
            self.heading_to = None                         # arrived: roam again
        speed = self.speed
        engine_running_noise = r.uniform(-0.15, 0.15)
        return {
            "speed": round(speed, 2), "heading": round(self.bearing % 360, 2),
            "altitude": round(920.0 + r.uniform(-1.5, 1.5), 1),
            "rpm": int(800 + 25 * speed + r.uniform(-40, 40)) if speed > 0.5 else int(780 + r.uniform(-30, 30)),
            "temp": round(self.temp, 2), "coolant": round(self.temp - 5.0 + engine_running_noise, 2),
            "throttle": round(max(5.0, min(100.0, 5.0 + speed * 0.55 + r.uniform(-2, 2))), 2),
            "fuel": round(self.fuel, 2), "lph": round(max(0.8, 1.2 + 0.085 * speed + r.uniform(-0.2, 0.2)), 2),
            "odometer": round(self.odometer, 3), "trip": round(self.trip, 3),
            "battery": round(self.battery + r.uniform(-0.02, 0.02), 2),
            "ambient": round(28.0 + r.uniform(-0.3, 0.3), 1),
            "tyre_front": round(self.tyre_front + r.uniform(-0.03, 0.03), 2),
            "tyre_rear": round(self.tyre_rear + r.uniform(-0.03, 0.03), 2),
            "lat": round(lat, 6), "lon": round(lon, 6), "accuracy": round(r.uniform(1.5, 4.5), 2),
        }


class Fleet:
    def __init__(self, n: int, seed: int, net: RoadNetwork, events: Optional[EventSchedule] = None,
                 event_share: float = 0.25, scale: float = 1.0, trips: bool = False, demand: float = 9.0):
        rng = random.Random(seed)
        self.seed = seed
        self.net = net
        self.events = events
        self.event_share = event_share
        self.scale = scale
        self.vehicles = [RoadVehicle(i, random.Random(rng.random()), net) for i in range(n)]
        self._dispatched: Set[str] = set()
        self._t0: Optional[float] = None
        self.agents: List[CabAgent] = []
        if trips:
            index = NodeIndex(net)
            self.agents = [CabAgent(v, seed, demand, index, events) for v in self.vehicles]

    # -- events -------------------------------------------------------------------------------
    def _dispatch(self, ev: CityEvent) -> List[RoadVehicle]:
        base = [v for v in self.vehicles if v.idx not in NO_DISPATCH]
        k = int(round(self.event_share * len(base)))
        eligible = [v for v in base if v.heading_to is None and v.cab_state == "idle"]   # a cab already on its way or on a trip keeps going
        if k <= 0:
            return []
        pick_rng = random.Random(self.seed ^ zlib.crc32(ev.event_id.encode()))
        chosen = pick_rng.sample(eligible, min(k, len(eligible)))
        already_on = self.events is not None and self.events.start_of(ev) <= (self._t0 or 0.0)
        for v in chosen:
            v.dispatched_to = ev.event_id
            if not (already_on and v.place_near(ev.lat, ev.lon, SPAWN_NEAR_EVENT_M)):
                v.go_to(ev.lat, ev.lon, ev.event_id)
        return chosen

    def apply_events(self, now: float) -> None:
        if self._t0 is None:
            self._t0 = now
        active = self.events.active(now) if self.events else []
        for ev in active:
            if ev.event_id not in self._dispatched:
                self._dispatched.add(ev.event_id)
                self._dispatch(ev)
        for v in self.vehicles:
            slow = False
            for ev in active:
                if meters_between(v.last_ll[0], v.last_ll[1], ev.lat, ev.lon) <= CONGESTION_RADIUS_X * ev.radius_m:
                    slow = True
                    break
            v.slow = CONGESTION_FACTOR if slow else 1.0

    # -- tick ---------------------------------------------------------------------------------
    def tick(self, now: float, dt: float) -> List[dict]:
        self.apply_events(now)
        trip_msgs: List[dict] = []
        for a in self.agents:
            trip_msgs += a.update(now, dt)
        return [telemetry_message(v, v.step(dt, self.scale), now) for v in self.vehicles] + trip_msgs
