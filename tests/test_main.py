import asyncio
import json

from sim.config import load_config
from main import run as run_sim


class Capture:
    name = "capture"

    def __init__(self):
        self.batches = []

    async def start(self):
        pass

    async def send(self, msgs):
        self.batches.append(msgs)
        return True

    async def stop(self):
        pass


def test_loop_publishes_events_once_then_telemetry_every_tick():
    cfg = load_config({"OUTPUT": "stdout", "SIM_VEHICLES": "6", "SIM_INTERVAL_MS": "200"})
    cap, t = Capture(), [1_800_000_000.0]
    def clock():
        t[0] += 1.0
        return t[0]
    async def no_sleep(_):
        pass
    ticks = asyncio.new_event_loop().run_until_complete(run_sim(cfg, cap, max_ticks=130, clock=clock, sleep=no_sleep))
    assert ticks == 130
    types = [[m["event_type"] for m in b] for b in cap.batches]
    assert types[0].count("city_event") >= 6 and types[0].count("fleet_telemetry") == 6
    event_batches = [i for i, ty in enumerate(types) if "city_event" in ty]
    assert len(event_batches) >= 3 and event_batches[1] - event_batches[0] >= 30    # republished about every 60 s
    assert all(ty.count("fleet_telemetry") == 6 for ty in types)


def test_events_can_be_disabled():
    cfg = load_config({"OUTPUT": "stdout", "SIM_VEHICLES": "3", "SIM_EVENTS": "false"})
    cap = Capture()
    async def no_sleep(_):
        pass
    asyncio.new_event_loop().run_until_complete(run_sim(cfg, cap, max_ticks=3, sleep=no_sleep))
    assert all(m["event_type"] == "fleet_telemetry" for b in cap.batches for m in b)
