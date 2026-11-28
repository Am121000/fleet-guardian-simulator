"""Fleet Guardian data simulator: drives vehicles on Bengaluru roads and publishes telemetry + synthetic city events.

    OUTPUT=stdout python main.py --ticks 5        # print 5 ticks and exit
    OUTPUT=http BACKEND_URL=http://localhost:8080 python main.py
    OUTPUT=kafka KAFKA_BOOTSTRAP=... KAFKA_TOPIC=sales-ocean_... python main.py
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import sys
import time
from typing import Callable

from sim.config import Config, ConfigError, load_config
from sim.events import EventSchedule
from sim.roads import load_roads
from sim.sinks import make_sink
from sim.vehicles import Fleet

log = logging.getLogger("sim")
EVENT_REPUBLISH_S = 60.0


async def run(cfg: Config, sink, max_ticks: int = 0, clock: Callable[[], float] = time.time,
              sleep=asyncio.sleep) -> int:
    net = load_roads()
    if net is None:
        raise RuntimeError("road data sim/data/roads.json is missing")
    start = clock()
    events = EventSchedule(start) if cfg.events else None
    fleet = Fleet(cfg.vehicles, cfg.seed, net, events, cfg.event_share, cfg.scale)
    await sink.start()
    log.info("simulating %d vehicles every %d ms -> %s%s", cfg.vehicles, cfg.interval_ms, sink.name,
             " (+ synthetic city events)" if events else "")
    last_events = -1e18
    ticks = 0
    try:
        while max_ticks <= 0 or ticks < max_ticks:
            t0 = time.perf_counter()
            now = clock()
            msgs = fleet.tick(now, cfg.interval_s)
            if events and now - last_events >= EVENT_REPUBLISH_S:
                msgs = events.messages(now) + msgs
                last_events = now
            await sink.send(msgs)
            ticks += 1
            await sleep(max(0.0, cfg.interval_s - (time.perf_counter() - t0)))
    finally:
        await sink.stop()
    return ticks


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--ticks", type=int, default=0, help="stop after this many ticks (default: run forever)")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s", stream=sys.stderr)
    try:
        cfg = load_config()
    except ConfigError as exc:
        print("Configuration error: %s" % exc, file=sys.stderr)
        return 2
    try:
        asyncio.run(run(cfg, make_sink(cfg), args.ticks))
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
