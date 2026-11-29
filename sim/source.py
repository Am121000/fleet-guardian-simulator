"""Reads the packets the Condense Data Simulator publishes and hands each one to the enrichment stage.

Same connection settings as the output sink (the broker and account are shared); the topic and consumer group are
separate. Consumer group names must start with the Condense account prefix. Never raises out of run(): broker
problems are logged, counted and retried with backoff.
"""
from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import Awaitable, Callable, List, Optional

from .config import TOPIC_PREFIX
from .sinks import build_kafka_kwargs

log = logging.getLogger("sim.source")


def decode(value) -> List[dict]:
    """One Kafka value -> list of dicts. Accepts a JSON object, an array, or a double-encoded JSON string."""
    if isinstance(value, (bytes, bytearray)):
        value = value.decode("utf-8")
    data = json.loads(value)
    if isinstance(data, str):
        data = json.loads(data)
    return [i for i in (data if isinstance(data, list) else [data]) if isinstance(i, dict)]


class KafkaSource:
    name = "kafka-source"

    def __init__(self, kafka_cfg: dict, source_cfg: dict, consumer_factory: Optional[Callable[[], Awaitable]] = None):
        self.kafka_cfg = {**kafka_cfg, "topic": source_cfg["topic"]}
        self.topic = source_cfg["topic"]
        self.group = source_cfg["group"]
        self.offset_reset = source_cfg.get("offset_reset", "latest")
        self._factory = consumer_factory or self._default_factory
        self.received = self.bad = 0
        self.connected = False
        self.last_error: Optional[str] = None
        if not self.group.startswith(TOPIC_PREFIX):
            log.warning("consumer group %r does not start with %r; the Condense ACL may refuse it", self.group, TOPIC_PREFIX)

    async def _default_factory(self):
        from aiokafka import AIOKafkaConsumer               # lazy: simulate mode needs no consumer
        return AIOKafkaConsumer(self.topic, group_id=self.group, enable_auto_commit=True,
                                auto_offset_reset=self.offset_reset, **build_kafka_kwargs(self.kafka_cfg))

    async def run(self, handle: Callable[[dict], Awaitable[object]], max_messages: int = 0) -> None:
        delay = 2.0
        done = 0
        while True:
            consumer = None
            try:
                consumer = await self._factory()
                await consumer.start()
                self.connected, self.last_error, delay = True, None, 2.0
                log.info("reading %s as group %s (offset reset: %s)", self.topic, self.group, self.offset_reset)
                async for msg in consumer:
                    try:
                        items = decode(msg.value)
                    except Exception:
                        self.bad += 1
                        continue
                    for item in items:
                        self.received += 1
                        await handle(item)
                        done += 1
                    if max_messages and done >= max_messages:
                        return
                return                                          # consumer ended cleanly (only in tests)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.connected = False
                self.last_error = "%s: %s" % (type(exc).__name__, exc)
                log.error("source error: %s (retry in %.0fs)", self.last_error, delay)
            finally:
                if consumer is not None:
                    try:
                        await consumer.stop()
                    except Exception:
                        pass
            await asyncio.sleep(delay)
            delay = min(delay * 2, 30.0)


async def enrich_loop(source, sink, enrich_fn, clock: Callable[[], float] = time.time) -> None:
    """Read from the source, enrich, publish. A failing publish is retried by the sink's own backoff, never raised."""
    async def handle(item: dict):
        try:
            out = enrich_fn(item, clock())
        except Exception:                                       # enrichment must never lose a packet
            log.exception("enrichment failed, forwarding the packet unchanged")
            out = item
        await sink.send([out])
    await source.run(handle)
