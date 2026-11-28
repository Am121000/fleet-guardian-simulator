"""Where the messages go: stdout, the backend's HTTP ingest endpoint, or a Kafka topic (Condense).

Every sink's send() takes a list of message dicts, returns True/False and NEVER raises, so the simulation loop keeps
running when the backend or broker is down. The Kafka sink has not been run against a real Condense cluster.
"""
from __future__ import annotations

import asyncio
import json
import logging
import ssl
import time
import urllib.request
from typing import Awaitable, Callable, List, Optional

from .config import Config, TOPIC_PREFIX, validate_kafka
from .messages import key_of

log = logging.getLogger("sim.sink")


class StdoutSink:
    name = "stdout"

    async def start(self) -> None:
        pass

    async def send(self, messages: List[dict]) -> bool:
        for m in messages:
            print(json.dumps(m, separators=(",", ":")), flush=True)
        return True

    async def stop(self) -> None:
        pass


class HttpSink:
    """POST one JSON array per tick to <BACKEND_URL>/api/ingest."""
    name = "http"

    def __init__(self, backend_url: str, token: str = "", timeout: float = 10.0):
        self.url = backend_url.rstrip("/") + "/api/ingest"
        self.token = token
        self.timeout = timeout
        self.sent = self.failed = 0
        self.last_error: Optional[str] = None

    async def start(self) -> None:
        pass

    def _post(self, body: bytes) -> None:
        headers = {"Content-Type": "application/json"}
        if self.token:
            headers["Authorization"] = "Bearer " + self.token
        req = urllib.request.Request(self.url, data=body, headers=headers, method="POST")
        with urllib.request.urlopen(req, timeout=self.timeout) as resp:
            resp.read()

    async def send(self, messages: List[dict]) -> bool:
        if not messages:
            return True
        body = json.dumps(messages).encode()
        try:
            await asyncio.get_event_loop().run_in_executor(None, self._post, body)
            self.sent += len(messages)
            self.last_error = None
            return True
        except Exception as exc:                          # backend down, bad token, timeout: retry on the next tick
            self.failed += len(messages)
            first = self.last_error is None
            self.last_error = "%s: %s" % (type(exc).__name__, exc)
            if first:
                log.warning("backend not accepting messages at %s (%s); will keep retrying every tick", self.url,
                            self.last_error)
            return False

    async def stop(self) -> None:
        pass


def build_kafka_kwargs(cfg: dict) -> dict:
    """Same keys and semantics as the backend's kafka_input.build_kwargs."""
    validate_kafka(cfg)
    kw = {"bootstrap_servers": cfg["bootstrap"], "security_protocol": cfg["protocol"]}
    if "SSL" in cfg["protocol"]:
        kw["ssl_context"] = ssl.create_default_context(cafile=cfg.get("ca_file") or None)
    if "SASL" in cfg["protocol"]:
        kw.update(sasl_mechanism=cfg["mechanism"], sasl_plain_username=cfg["username"],
                  sasl_plain_password=cfg["password"])
    return kw


class KafkaSink:
    """Produces keyed JSON messages. Connects lazily, reconnects with backoff, and drops (and counts) messages
    instead of crashing when the broker is unavailable."""
    name = "kafka"

    def __init__(self, cfg: dict, producer_factory: Optional[Callable[[], Awaitable]] = None,
                 clock: Callable[[], float] = time.monotonic):
        validate_kafka(cfg)
        self.cfg = cfg
        self.topic = cfg["topic"]
        self._factory = producer_factory or self._default_factory
        self._clock = clock
        self.producer = None
        self.retry_at = 0.0
        self.delay = 2.0
        self.sent = self.dropped = 0
        self.last_error: Optional[str] = None
        if not self.topic.startswith(TOPIC_PREFIX):
            log.warning("topic %r does not start with %r; the Condense ACL for this account may refuse it",
                        self.topic, TOPIC_PREFIX)

    async def _default_factory(self):
        from aiokafka import AIOKafkaProducer              # lazy: stdout/http modes need no Kafka library
        return AIOKafkaProducer(acks="all", linger_ms=20, **build_kafka_kwargs(self.cfg))

    async def start(self) -> None:
        await self._ensure()

    async def _ensure(self) -> bool:
        if self.producer is not None:
            return True
        if self._clock() < self.retry_at:
            return False
        producer = None
        try:
            producer = await self._factory()
            await producer.start()
            self.producer = producer
            self.delay = 2.0
            self.last_error = None
            log.info("kafka producer connected, topic %s", self.topic)
            return True
        except Exception as exc:
            self.last_error = "%s: %s" % (type(exc).__name__, exc)
            log.error("kafka connect failed: %s (retry in %.0fs)", self.last_error, self.delay)
            if producer is not None:
                try:
                    await producer.stop()
                except Exception:
                    pass
            self.retry_at = self._clock() + self.delay
            self.delay = min(self.delay * 2, 30.0)
            return False

    async def _reset(self, exc: Exception) -> None:
        self.last_error = "%s: %s" % (type(exc).__name__, exc)
        log.error("kafka send failed: %s (reconnecting)", self.last_error)
        producer, self.producer = self.producer, None
        self.retry_at = self._clock() + self.delay
        self.delay = min(self.delay * 2, 30.0)
        if producer is not None:
            try:
                await producer.stop()
            except Exception:
                pass

    async def send(self, messages: List[dict]) -> bool:
        if not messages:
            return True
        if not await self._ensure():
            self.dropped += len(messages)
            return False
        try:
            for m in messages:
                await self.producer.send(self.topic, json.dumps(m).encode(), key=key_of(m).encode())
            await self.producer.flush()
            self.sent += len(messages)
            return True
        except Exception as exc:
            self.dropped += len(messages)
            await self._reset(exc)
            return False

    async def stop(self) -> None:
        if self.producer is not None:
            try:
                await self.producer.stop()
            except Exception:
                pass
            self.producer = None


def make_sink(cfg: Config):
    if cfg.output == "stdout":
        return StdoutSink()
    if cfg.output == "http":
        return HttpSink(cfg.backend_url, cfg.ingest_token)
    return KafkaSink(cfg.kafka)
