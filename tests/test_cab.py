import collections
import re
import statistics
from datetime import datetime, timezone

import pytest

import sim.cab
from sim.cab import (AREAS, BODY_TYPES, CAB_MODELS, IST, NodeIndex, PLATFORM_KEYS, PLATFORMS, REQUEST_RATE_MULT, TRIP_LENGTH_MULT, backfill_messages,
                     cab_platform_weights, class_mult, compute_fare, model_of, platform_probs, rate_mult, sample_surge)
from sim.events import EventSchedule
from sim.messages import key_of
from sim.vehicles import Fleet

from conftest import T0

NOW = 1_800_000_000.0                       # 2027-01-15 13:30 IST
ZONES = {a[0] for a in AREAS}
STARTED_KEYS = {"schema_version", "event_type", "status", "trip_id", "asset_id", "platform", "requested_at", "started_at",
                "pickup", "drop", "est_distance_km", "surge_multiplier", "body_type", "timestamp"}
COMPLETED_KEYS = {"schema_version", "event_type", "status", "trip_id", "asset_id", "platform", "requested_at", "started_at",
                  "ended_at", "pickup", "drop", "distance_km", "empty_km", "pickup_km", "duration_min", "fare_gross",
                  "surge_multiplier", "tip", "payment_mode", "rider_rating", "fuel_type", "energy_used", "energy_unit",
                  "body_type", "timestamp", "backfill"}
CANCELLED_KEYS = {"schema_version", "event_type", "status", "trip_id", "asset_id", "platform", "requested_at", "cancelled_at",
                  "cancel_by", "empty_km", "pickup", "body_type", "timestamp", "backfill"}
ISO = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$")


def epoch(iso_str):
    return datetime.strptime(iso_str, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc).timestamp()


@pytest.fixture(scope="module")
def index(net):
    return NodeIndex(net)


@pytest.fixture(scope="module")
def history(index):
    return backfill_messages(7, 12, 14, NOW, index)


@pytest.fixture(scope="module")
def live(net):
    """Two simulated hours with a high request rate (fake clock, one tick per second)."""
    f = Fleet(12, 8, net, EventSchedule(T0), trips=True, demand=400.0)
    trips, tel = [], []
    for t in range(7200):
        for m in f.tick(T0 + t, 1.0):
            (trips if m["event_type"] == "cab_trip" else tel).append(m)
    return f, trips, tel


# ---- models ------------------------------------------------------------------------------------------------
def test_every_model_has_a_valid_body_fuel_and_unit():
    assert len(CAB_MODELS) == 8 and len({m.name for m in CAB_MODELS}) == 8
    assert {m.body for m in CAB_MODELS} == set(BODY_TYPES) == {"hatchback", "sedan", "suv"}
    assert {m.fuel_type for m in CAB_MODELS} == {"cng", "petrol", "diesel", "ev"}
    for m in CAB_MODELS:
        assert m.unit == {"cng": "kg", "petrol": "l", "diesel": "l", "ev": "kWh"}[m.fuel_type] and m.per_km > 0 and 0.8 <= m.fare_mult <= 1.6
    want = {"Maruti Dzire": ("sedan", "cng"), "Toyota Etios": ("sedan", "petrol"), "Hyundai Aura": ("sedan", "cng"),
            "Toyota Innova Crysta": ("suv", "diesel"), "Tata Tigor EV": ("sedan", "ev"), "Maruti WagonR": ("hatchback", "cng"),
            "Maruti Swift": ("hatchback", "petrol"), "Maruti Ertiga": ("suv", "cng")}
    assert {m.name: (m.body, m.fuel_type) for m in CAB_MODELS} == want
    assert [m.name for m in CAB_MODELS][:5] == ["Maruti Dzire", "Toyota Etios", "Hyundai Aura", "Toyota Innova Crysta", "Tata Tigor EV"]


def test_cab_models_cycle_by_vehicle_index(net):
    f = Fleet(16, 7, net)
    got = [(v.make_model, v.fuel_type, v.body_type) for v in f.vehicles]
    want = [(m.name, m.fuel_type, m.body) for m in CAB_MODELS]
    assert got == want + want and len({g[0] for g in got}) == 8 and {g[2] for g in got} == set(BODY_TYPES)
    tel = f.tick(T0, 1.0)
    assert len(tel) == 16 and all(m["asset_type"] == "passenger_car" and m["fuel_type"] and m["body_type"] in BODY_TYPES for m in tel)
    assert [m["body_type"] for m in tel] == [g[2] for g in got]


# ---- message shapes ----------------------------------------------------------------------------------------
def test_trip_message_schemas(live, history):
    _, trips, _ = live
    by = collections.defaultdict(list)
    for m in trips + history:
        by[m["status"]].append(m)
    assert by["started"] and by["completed"] and by["cancelled"]
    live_cancelled = [m for m in trips if m["status"] == "cancelled"]
    assert live_cancelled, "the live run should include at least one cancellation"
    for m in by["started"]:
        assert set(m) == STARTED_KEYS
    for m in by["completed"]:
        assert set(m) == COMPLETED_KEYS
        assert m["payment_mode"] in ("upi", "cash", "card") and 1 <= m["rider_rating"] <= 5 and isinstance(m["rider_rating"], int)
        assert m["energy_used"] > 0 and m["energy_unit"] == {"cng": "kg", "petrol": "l", "diesel": "l", "ev": "kWh"}[m["fuel_type"]]
        assert m["fare_gross"] >= 120 and m["tip"] >= 0 and m["distance_km"] > 0 and m["duration_min"] > 0 and m["empty_km"] >= m["pickup_km"] >= 0
        assert ISO.match(m["ended_at"]) and m["timestamp"] == m["ended_at"] and isinstance(m["backfill"], bool)
    for m in by["cancelled"]:
        assert set(m) == CANCELLED_KEYS
        assert m["cancel_by"] in ("rider", "driver") and m["empty_km"] >= 0 and ISO.match(m["cancelled_at"])
    for m in trips + history:
        assert m["body_type"] in BODY_TYPES and m["body_type"] == model_of(int(m["asset_id"].split("-")[1]) - 1001).body
        assert m["event_type"] == "cab_trip" and m["platform"] in PLATFORM_KEYS and m["schema_version"] == "1.0"
        assert ISO.match(m["requested_at"]) and key_of(m) == m["asset_id"]
        for k in ("pickup", "drop"):
            if k in m:
                assert set(m[k]) == {"lat", "lon", "zone"} and m[k]["zone"] in ZONES
                assert 12.8 < m[k]["lat"] < 13.1 and 77.4 < m[k]["lon"] < 77.8


def test_started_comes_before_completed(live):
    _, trips, _ = live
    order = {}
    for i, m in enumerate(trips):
        order.setdefault(m["trip_id"], {})[m["status"]] = (i, m)
    assert len(order) == len({m["trip_id"] for m in trips})
    completed = 0
    for tid, d in order.items():
        if "completed" in d:
            completed += 1
            assert "started" in d and d["started"][0] < d["completed"][0]
            c = d["completed"][1]
            assert epoch(c["requested_at"]) <= epoch(c["started_at"]) < epoch(c["ended_at"])
            assert c["started_at"] == d["started"][1]["started_at"]
        if "cancelled" in d:
            assert "started" not in d                              # a cancelled request never boarded
            assert epoch(d["cancelled"][1]["cancelled_at"]) >= epoch(d["cancelled"][1]["requested_at"])
    assert completed > 20


# ---- fares -------------------------------------------------------------------------------------------------
def test_fare_formula_and_minimum(live, history):
    assert compute_fare("rapido", 1.0, 3.0, 1.0) == 120.0                                    # minimum fare
    assert compute_fare("uber", 10.0, 25.0, 1.0) == round((55 + 135 + 40) * 1.08, 2)
    assert compute_fare("ola", 10.0, 25.0, 1.5) == round((55 + 135 + 40) * 1.0 * 1.5, 2)
    for m in [m for m in live[1] + history if m["status"] == "completed"]:
        from sim.cab import class_mult
        idx = int(m["asset_id"].split("-")[1]) - 1001
        expect = max(120.0, round((55 + 13.5 * m["distance_km"] + 1.6 * m["duration_min"]) * class_mult(idx) * PLATFORMS[m["platform"]].fare_mult
                                  * m["surge_multiplier"], 2))
        assert abs(m["fare_gross"] - expect) < 0.011, m
        assert m["surge_multiplier"] == 1.0 or 1.2 <= m["surge_multiplier"] <= 2.0


# ---- platforms ---------------------------------------------------------------------------------------------
def _ist(hour, day_offset=0):
    midnight = datetime(2027, 1, 15 + day_offset, tzinfo=IST).timestamp()
    return midnight + hour * 3600


def test_platform_mix_by_hour_and_per_cab_determinism():
    assert set(PLATFORMS) == {"uber", "ola", "rapido", "namma_yatri"}
    assert cab_platform_weights(7, 3) == cab_platform_weights(7, 3)
    assert cab_platform_weights(7, 3) != cab_platform_weights(7, 4) and cab_platform_weights(7, 3) != cab_platform_weights(8, 3)
    flat = {k: 1.0 for k in PLATFORM_KEYS}
    peak, off = platform_probs(_ist(18), flat), platform_probs(_ist(14), flat)
    assert abs(sum(peak.values()) - 1) < 1e-9 and abs(sum(off.values()) - 1) < 1e-9
    assert peak["uber"] > off["uber"] and peak["uber"] > peak["ola"] > peak["namma_yatri"]
    assert off["rapido"] + off["namma_yatri"] > peak["rapido"] + peak["namma_yatri"]
    assert abs(peak["uber"] - .38) < .01 and abs(peak["namma_yatri"] - .10) < .01          # the documented peak shares


def test_cabs_have_different_platform_mixes(history):
    mix = {}
    for m in history:
        if m["status"] == "completed":
            mix.setdefault(m["asset_id"], collections.Counter())[m["platform"]] += 1
    shares = {a: c.most_common(1)[0][0] for a, c in mix.items()}
    assert len(set(shares.values())) >= 2                                                    # not every cab favours the same app


# ---- backfill ----------------------------------------------------------------------------------------------
def test_backfill_is_deterministic_with_stable_ids(index):
    a = backfill_messages(7, 12, 7, NOW, index)
    b = backfill_messages(7, 12, 7, NOW, index)
    assert a == b and len(a) > 12 * 7 * 6
    ids = [m["trip_id"] for m in a]
    assert len(ids) == len(set(ids))
    assert all(re.match(r"^H-VH\d{4}-\d{4}-\d{2}-\d{2}-\d{2}$", i) for i in ids)
    assert all(m["backfill"] is True and epoch(m["timestamp"]) <= NOW - 60 for m in a)
    later = backfill_messages(7, 12, 7, NOW + 3600, index)                                   # same IST day, one hour later
    assert {m["trip_id"] for m in a} <= {m["trip_id"] for m in later} and len(later) >= len(a)
    assert backfill_messages(8, 12, 7, NOW, index) != a                                      # another seed, another history
    assert backfill_messages(7, 12, 0, NOW, index) and backfill_messages(7, 3, 7, NOW, index)


def test_backfill_realism(history):
    per, km, empty = collections.defaultdict(lambda: collections.defaultdict(lambda: [0, 0.0]) ), 0.0, 0.0
    ratings = collections.defaultdict(list)
    for m in history:
        if m["status"] != "completed":
            continue
        day = epoch(m["ended_at"]) // 86400
        per[m["asset_id"]][day][0] += 1
        per[m["asset_id"]][day][1] += m["fare_gross"] + m["tip"]
        km += m["distance_km"]
        empty += m["empty_km"]
        ratings[m["asset_id"]].append(m["rider_rating"])
    full = [(c, g) for a in per.values() for d, (c, g) in sorted(a.items())[1:-1]]
    assert 8 <= statistics.mean(c for c, _ in full) <= 15 and min(c for c, _ in full) >= 5
    assert 2000 <= statistics.mean(g for _, g in full) <= 3500
    assert 0.20 <= empty / (km + empty) <= 0.35
    means = {a: statistics.mean(r) for a, r in ratings.items()}
    assert all(4.3 <= v <= 4.95 for v in means.values())
    others = [v for a, v in means.items() if a not in ("VH-1001", "VH-1003")]
    assert means["VH-1001"] < statistics.mean(others) - 0.15 and means["VH-1003"] < statistics.mean(others) - 0.15


def test_cancellation_rates_are_plausible(history):
    done, cancelled = collections.Counter(), collections.Counter()
    for m in history:
        (done if m["status"] == "completed" else cancelled)[m["platform"]] += 1
    rate = {p: cancelled[p] / (cancelled[p] + done[p]) for p in PLATFORM_KEYS}
    assert 0.04 <= sum(cancelled.values()) / len(history) <= 0.13
    assert all(0.02 <= r <= 0.17 for r in rate.values()), rate
    assert rate["ola"] > rate["namma_yatri"]
    by_cab = collections.Counter(m["asset_id"] for m in history if m["status"] == "cancelled" and m["cancel_by"] == "driver")
    assert by_cab["VH-1006"] >= max(by_cab[a] for a in by_cab if a != "VH-1006")            # vehicle 5 cancels the most as a driver


def test_energy_per_km_rises_with_the_maintenance_faults(history):
    def per_km(asset, lo, hi):
        rows = [m for m in history if m["status"] == "completed" and m["asset_id"] == asset and lo <= (NOW - epoch(m["ended_at"])) / 86400 < hi]
        return sum(m["energy_used"] for m in rows) / sum(m["empty_km"] + m["distance_km"] for m in rows)
    assert per_km("VH-1007", 0, 1) / per_km("VH-1007", 4, 14) > 1.03        # slow tyre leak: up to +10% by the end
    assert per_km("VH-1009", 0, 1) / per_km("VH-1009", 4, 14) > 1.0         # cooling fault: up to +5%
    assert abs(per_km("VH-1012", 0, 1) / per_km("VH-1012", 4, 14) - 1.0) < 0.06      # a healthy cab stays flat


def test_live_energy_includes_the_fault_penalty(net):
    f = Fleet(8, 7, net, trips=True, demand=500.0)
    f.vehicles[6].tyre_front = 24.0                                                            # a badly deflated tyre
    base = {}
    for t in range(4000):
        for m in f.tick(T0 + t, 1.0):
            if m["event_type"] == "cab_trip" and m["status"] == "completed":
                base.setdefault(m["asset_id"], []).append(m["energy_used"] / (m["empty_km"] + m["distance_km"]))
    per_km = {a: statistics.mean(v) for a, v in base.items()}
    assert "VH-1007" in per_km and "VH-1002" in per_km
    assert per_km["VH-1007"] / model_of(6).per_km > 1.05                                       # the Swift (tyre leak), about +10%
    assert 0.95 < per_km["VH-1002"] / model_of(1).per_km < 1.05                                # a healthy Etios


# ---- events ------------------------------------------------------------------------------------------------
def test_events_boost_demand_near_the_venue_and_after_it_ends(net):
    sch = EventSchedule(T0)
    f = Fleet(6, 7, net, sch, trips=True)
    ag = f.agents[3]
    ts = next(e for e in sch.catalog if e.event_id == "evt-shift-embassy-ts")
    end = sch.end_of(ts)
    assert ag.boost(sch.start_of(ts) + 60, ts.lat, ts.lon) == 2.5                              # while it is live
    assert ag.boost(sch.start_of(ts) + 60, ts.lat + 0.008, ts.lon) == 2.5                      # inside 2x the radius
    assert ag.boost(sch.start_of(ts) + 60, 13.05, 77.50) == 1.0                                # far from every venue
    assert ag.boost(end + 10 * 60, ts.lat, ts.lon) == 2.5                                      # 20 minute spike after it ends
    assert ag.boost(end + 25 * 60, ts.lat, ts.lon) == 1.0


def test_surge_is_more_likely_near_events():
    import random
    rng, n = random.Random(1), 4000
    peak = _ist(18)
    quiet = sum(sample_surge(rng, "uber", peak, False) > 1 for _ in range(n)) / n
    near = sum(sample_surge(rng, "uber", peak, True) > 1 for _ in range(n)) / n
    assert near > 1.8 * quiet and 0.1 < quiet < 0.35
    assert all(1.4 <= s <= 2.0 for s in (sample_surge(rng, "uber", peak, True) for _ in range(300)) if s > 1)


# ---- telemetry follows the trips ----------------------------------------------------------------------------
def test_telemetry_fields_match_the_trip_lifecycle(live):
    f, trips, tel = live
    done = {m["trip_id"]: epoch(m["ended_at"]) for m in trips if m["status"] == "completed"}
    windows = collections.defaultdict(list)                  # passenger on board: from boarding until the drop
    for m in trips:
        if m["status"] == "started":
            windows[m["asset_id"]].append((epoch(m["started_at"]), done.get(m["trip_id"], float("inf")), m["trip_id"]))
    platform_of = {m["trip_id"]: m["platform"] for m in trips}
    states = collections.Counter()
    for m in tel:
        states[m["cab_state"]] += 1
        ts = epoch(m["timestamp"])
        if m["cab_state"] == "offline":
            assert m["platform"] is None and m["trip_id"] is None and m["loaded"] is False
            assert m["ignition_on"] is False and m["engine_rpm"] == 0
        elif m["cab_state"] == "idle":
            assert m["platform"] in PLATFORM_KEYS and m["trip_id"] is None and m["loaded"] is False and m["ignition_on"] is True
        else:
            assert m["platform"] in PLATFORM_KEYS and m["trip_id"] and m["trip_id"].startswith("T-" + m["asset_id"].replace("-", ""))
        inside = [w for w in windows[m["asset_id"]] if w[0] <= ts < w[1]]
        assert m["loaded"] == bool(inside), (m["asset_id"], m["timestamp"], m["cab_state"])
        if inside:
            assert m["cab_state"] == "on_trip" and m["trip_id"] == inside[0][2]
        if m["trip_id"] in platform_of:
            assert platform_of[m["trip_id"]] == m["platform"]
    assert states["on_trip"] > 1000 and states["idle"] > 1000


def test_cabs_take_offline_breaks(net):
    f = Fleet(12, 7, net, EventSchedule(T0), trips=True, demand=40.0)
    offline, spans = [], collections.defaultdict(list)
    for t in range(7200):
        for m in f.tick(T0 + t, 1.0):
            if m["event_type"] == "fleet_telemetry" and m["cab_state"] == "offline":
                offline.append(m)
                assert m["platform"] is None and m["trip_id"] is None and m["loaded"] is False
                assert m["ignition_on"] is False and m["engine_rpm"] == 0
                spans[m["asset_id"]].append(t)
    assert offline, "at least one cab should take a break in two hours"
    for ticks in spans.values():
        assert 10 * 60 <= len(ticks) <= 26 * 60 * 2          # a break lasts 10 to 25 minutes (a cab may take two)


def test_trips_are_deterministic_for_a_seed(net):
    def run():
        f = Fleet(6, 7, net, EventSchedule(T0), trips=True, demand=300.0)
        return [m for t in range(1500) for m in f.tick(T0 + t, 1.0) if m["event_type"] == "cab_trip"]
    a, b = run(), run()
    assert a and a == b


def test_cabs_do_not_take_trips_when_disabled(net):
    f = Fleet(6, 7, net)
    msgs = [m for t in range(300) for m in f.tick(T0 + t, 1.0)]
    assert all(m["event_type"] == "fleet_telemetry" and m["cab_state"] == "idle" and m["platform"] is None for m in msgs)


def test_premium_class_and_visible_fuel_economy_decline():
    from sim.cab import compute_fare, efficiency_penalty, class_mult
    assert class_mult(3) == 1.45 and class_mult(0) == 1.0                              # idx 3 is the Innova Crysta
    assert compute_fare("uber", 10.0, 25.0, 1.0, 3) == round((55 + 135 + 40) * 1.45 * 1.08, 2)
    assert efficiency_penalty(6, days_ago=0.0) > 0.08 and efficiency_penalty(6, days_ago=4.0) == 0.0


def test_class_multipliers_are_applied_per_model():
    assert {m.name: m.fare_mult for m in CAB_MODELS} == {"Maruti WagonR": 0.92, "Maruti Swift": 0.92, "Maruti Dzire": 1.0, "Toyota Etios": 1.0,
                                                          "Hyundai Aura": 1.0, "Tata Tigor EV": 1.0, "Maruti Ertiga": 1.20, "Toyota Innova Crysta": 1.45}
    for idx, m in enumerate(CAB_MODELS):
        assert class_mult(idx) == m.fare_mult and class_mult(idx + 8) == m.fare_mult
        assert compute_fare("uber", 10.0, 25.0, 1.0, idx) == round((55 + 135 + 40) * m.fare_mult * 1.08, 2)
    assert compute_fare("ola", 1.0, 3.0, 1.0, 0) == 120.0 and compute_fare("ola", 1.0, 3.0, 1.0, 5) == 120.0       # the minimum fare still holds
    assert REQUEST_RATE_MULT == {"hatchback": 1.05, "sedan": 1.00, "suv": 0.80} and TRIP_LENGTH_MULT == {"hatchback": 0.90, "sedan": 1.00, "suv": 1.25}
    assert rate_mult(5) == 1.05 and rate_mult(0) == 1.0 and rate_mult(3) == 0.80


def test_request_rate_and_trip_length_follow_the_body_type(index, monkeypatch):
    """Same shift for every cab, so only the body type differs: small cars get more requests and shorter trips, SUVs fewer and longer."""
    monkeypatch.setattr(sim.cab, "SHIFT_STARTS", [9.0] * 6)
    msgs = backfill_messages(7, 24, 14, NOW, index)
    body = {"VH-%d" % (1001 + i): model_of(i).body for i in range(24)}
    cabs = collections.Counter(body.values())
    requests, kms = collections.Counter(), collections.defaultdict(list)
    for m in msgs:
        requests[body[m["asset_id"]]] += 1
        if m["status"] == "completed":
            kms[body[m["asset_id"]]].append(m["distance_km"])
    per_cab = {b: requests[b] / cabs[b] for b in cabs}
    assert per_cab["hatchback"] > per_cab["sedan"] > per_cab["suv"]
    assert 0.65 < per_cab["suv"] / per_cab["sedan"] < 0.95
    mean_km = {b: statistics.mean(v) for b, v in kms.items()}
    assert mean_km["hatchback"] < mean_km["sedan"] < mean_km["suv"] and mean_km["suv"] / mean_km["hatchback"] > 1.15


def test_sixteen_cab_backfill_is_deterministic_with_stable_unique_ids(index):
    a = backfill_messages(7, 16, 7, NOW, index)
    b = backfill_messages(7, 16, 7, NOW, index)
    assert a == b and len({m["trip_id"] for m in a}) == len(a) and all(m["trip_id"].startswith("H-") for m in a)
    assert {m["asset_id"] for m in a} == {"VH-%d" % (1001 + i) for i in range(16)}
    assert {m["body_type"] for m in a} == set(BODY_TYPES)
    later = backfill_messages(7, 16, 7, NOW + 3600, index)                                    # the same history, a replay
    ids = {m["trip_id"] for m in a}
    assert ids <= {m["trip_id"] for m in later}
