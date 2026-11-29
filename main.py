"""Fleet Guardian data simulator: a cab fleet on Bengaluru roads. Publishes telemetry, ride-hailing trips and synthetic city events.

    OUTPUT=stdout python main.py --ticks 5        # print 5 ticks and exit
    OUTPUT=http BACKEND_URL=http://localhost:8080 python main.py
    OUTPUT=kafka KAFKA_BOOTSTRAP=... KAFKA_TOPIC=sales-ocean_... python main.py
    SIM_MODE=enrich SOURCE_TOPIC=sales_ocean_test_fleet OUTPUT=kafka ... python main.py   # enrich Condense's packets
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import sys
import time
from typing import Callable

from sim.cab import NodeIndex, backfill_messages
from sim.config import Config, ConfigError, load_config
from sim.enrich import CabAdapter, enrich
from sim.events import EventSchedule
from sim.roads import load_roads
from sim.sinks import make_sink
from sim.source import KafkaSource, enrich_loop
from sim.vehicles import Fleet

log = logging.getLogger("sim")
EVENT_REPUBLISH_S = 60.0
BACKFILL_BATCH = 200                 # HTTP: one POST of up to this many; Kafka: still one message each
BACKFILL_MAX_VEHICLES = 500          # history is only generated for the first cabs of a very large fleet


async def run(cfg: Config, sink, max_ticks: int = 0, clock: Callable[[], float] = time.time,
              sleep=asyncio.sleep, manage_sink: bool = True) -> int:
    net = load_roads()
    if net is None:
        raise RuntimeError("road data sim/data/roads.json is missing")
    start = clock()
    events = EventSchedule(start) if cfg.events else None
    fleet = Fleet(cfg.vehicles, cfg.seed, net, events, cfg.event_share, cfg.scale, trips=cfg.trips, demand=cfg.demand)
    if manage_sink:
        await sink.start()
    if cfg.trips and cfg.backfill_days > 0:
        history = backfill_messages(cfg.seed, min(cfg.vehicles, BACKFILL_MAX_VEHICLES), cfg.backfill_days, start, NodeIndex(net), cfg.demand)
        for i in range(0, len(history), BACKFILL_BATCH):
            await sink.send(history[i:i + BACKFILL_BATCH])
        log.info("sent %d historical trips (%d days)", len(history), cfg.backfill_days)
    log.info("simulating %d cabs every %d ms -> %s%s%s", cfg.vehicles, cfg.interval_ms, sink.name,
             " (+ trips)" if cfg.trips else "", " (+ synthetic city events)" if events else "")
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
        if manage_sink:
            await sink.stop()
    return ticks


async def run_mode(cfg: Config, sink, max_ticks: int = 0, source=None) -> None:
    """simulate: our cab fleet. enrich: read the Condense Data Simulator topic, enrich, republish.
    both: the two together into the same output topic."""
    if cfg.mode == "simulate":
        await run(cfg, sink, max_ticks)
        return
    source = source or KafkaSource(cfg.kafka, cfg.source)
    await sink.start()
    log.info("enrich mode: %s -> enrich -> %s", cfg.source["topic"], sink.name)
    try:
        jobs = [enrich_loop(source, sink, CabAdapter() if cfg.adapt else enrich)]
        if cfg.mode == "both":
            jobs.append(run(cfg, sink, max_ticks, manage_sink=False))
        await asyncio.gather(*jobs)
    finally:
        await sink.stop()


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
        asyncio.run(run_mode(cfg, make_sink(cfg), args.ticks))
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
