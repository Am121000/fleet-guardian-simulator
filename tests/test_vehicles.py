from sim.roads import load_roads
from sim.vehicles import (BATTERY_FLOOR_V, CENTER, ENGINE_CREEP_MAX_C, Fleet, TYRE_FLOOR_PSI, meters_between)

from conftest import T0


def run(fleet, n):
    series = {v.id: [] for v in fleet.vehicles}
    for t in range(n):
        for m in fleet.tick(T0 + t, 1.0):
            series[m["asset_id"]].append(m)
    return series


def test_deterministic_for_a_seed(net):
    a = Fleet(12, 7, net).tick(T0, 1.0)
    b = Fleet(12, 7, net).tick(T0, 1.0)
    assert a == b


def test_low_fuel_vehicles_and_tyre_leak(net):
    s = run(Fleet(12, 7, net), 400)
    assert s["VH-1004"][0]["fuel_level_pct"] < 16 and s["VH-1005"][0]["fuel_level_pct"] < 22
    front = [m["tyre_pressure_front_psi"] for m in s["VH-1007"]]
    assert front[0] - front[-1] > 7.0                      # about 0.02 psi per tick x 400 ticks = 8 psi
    assert all(b <= a + 0.1 for a, b in zip(front, front[1:]))
    healthy = [m["tyre_pressure_front_psi"] for m in s["VH-1012"]]
    assert abs(healthy[0] - healthy[-1]) < 0.5


def test_battery_drifts_down_others_stay_flat(net):
    s = run(Fleet(12, 7, net), 400)
    b = [m["battery_voltage"] for m in s["VH-1008"]]
    assert b[0] > 13.8 and b[0] - b[-1] > 0.4              # 0.0012 V per tick x 400
    other = [m["battery_voltage"] for m in s["VH-1012"]]
    assert abs(other[0] - other[-1]) < 0.15


def test_failing_cooling_system_baseline_creeps(net):
    fleet = Fleet(12, 7, net)
    run(fleet, 400)
    v8, healthy = fleet.vehicles[8], fleet.vehicles[11]
    assert v8.base_temp > 92.0 and healthy.base_temp == 90.0


def test_frequent_short_heat_episodes(net):
    s = run(Fleet(12, 7, net), 600)
    def peaks(id_):
        hot, n = False, 0
        for m in s[id_]:
            if m["engine_temp_c"] > 97 and not hot:
                n, hot = n + 1, True
            elif m["engine_temp_c"] < 94:
                hot = False
        return n
    assert peaks("VH-1010") >= 2
    assert peaks("VH-1012") == 0 and peaks("VH-1011") == 0


def test_degradation_floors(net):
    fleet = Fleet(12, 7, net)
    fleet.vehicles[6].tyre_front = TYRE_FLOOR_PSI + 0.01
    fleet.vehicles[7].battery = BATTERY_FLOOR_V + 0.0005
    fleet.vehicles[8].base_temp = ENGINE_CREEP_MAX_C - 0.001
    fleet.vehicles[8].speed = 40
    for t in range(20):
        fleet.tick(T0 + t, 1.0)
    assert fleet.vehicles[6].tyre_front == TYRE_FLOOR_PSI
    assert fleet.vehicles[7].battery == BATTERY_FLOOR_V
    assert fleet.vehicles[8].base_temp == ENGINE_CREEP_MAX_C


def test_scripted_vehicles_misbehave_early(net):
    fleet = Fleet(12, 7, net)
    v0 = fleet.vehicles[0]
    over = 0
    for t in range(60):
        msgs = fleet.tick(T0 + t, 1.0)
        if msgs[0]["speed_kmh"] > v0.limit() * 1.1:
            over += 1
    assert over >= 3, "vehicle 0 should exceed its road limit in the first minute"
    s = run(Fleet(12, 7, net), 60)
    heat = [m["engine_temp_c"] for m in s["VH-1002"]]
    assert heat[-1] - heat[0] > 3                          # vehicle 1 overheats


def test_vehicle_five_leaves_operating_area(net):
    fleet = Fleet(12, 7, net)
    far = 0.0
    for t in range(1500):
        fleet.tick(T0 + t, 1.0)
        la, lo = fleet.vehicles[5].last_ll
        far = max(far, meters_between(la, lo, *CENTER))
        if far > 7000:
            break
    assert far > 7000
