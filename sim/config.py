"""Configuration from environment variables, validated up front so a bad setting fails with a clear message."""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Dict, Mapping

OUTPUTS = ("http", "kafka", "stdout")
MODES = ("simulate", "enrich", "both")
MAX_VEHICLES = 10000
MIN_INTERVAL_MS = 200
TOPIC_PREFIX = "sales-ocean_"          # Condense ACL for this account only allows topics with this prefix


class ConfigError(ValueError):
    pass


def _bool(env: Mapping[str, str], key: str, default: bool) -> bool:
    raw = env.get(key)
    if raw is None or raw.strip() == "":
        return default
    v = raw.strip().lower()
    if v in ("1", "true", "yes", "on"):
        return True
    if v in ("0", "false", "no", "off"):
        return False
    raise ConfigError("%s must be true or false, got %r" % (key, raw))


def _num(env: Mapping[str, str], key: str, default, cast):
    raw = env.get(key)
    if raw is None or raw.strip() == "":
        return default
    try:
        return cast(raw.strip())
    except ValueError:
        raise ConfigError("%s must be a number, got %r" % (key, raw))


@dataclass
class Config:
    output: str = "http"
    backend_url: str = "http://localhost:8080"
    ingest_token: str = ""
    vehicles: int = 16
    interval_ms: int = 1000
    seed: int = 7
    scale: float = 1.0
    events: bool = True
    event_share: float = 0.25
    trips: bool = True
    demand: float = 9.0
    backfill_days: int = 7
    kafka: Dict[str, str] = field(default_factory=dict)
    mode: str = "simulate"
    adapt: bool = True
    source: Dict[str, str] = field(default_factory=dict)

    @property
    def interval_s(self) -> float:
        return self.interval_ms / 1000.0

    def __repr__(self) -> str:                     # never print secrets
        k = dict(self.kafka)
        if k.get("password"):
            k["password"] = "***"
        return ("Config(output=%r, backend_url=%r, ingest_token=%r, vehicles=%d, interval_ms=%d, seed=%d, scale=%g, "
                "events=%r, event_share=%g, trips=%r, demand=%g, backfill_days=%d, kafka=%r, mode=%r, source=%r)" % (self.output, self.backend_url,
                                                         "***" if self.ingest_token else "", self.vehicles,
                                                         self.interval_ms, self.seed, self.scale, self.events,
                                                         self.event_share, self.trips, self.demand, self.backfill_days, k, self.mode, self.source))


def load_config(env: Mapping[str, str] = None) -> Config:
    env = os.environ if env is None else env
    output = (env.get("OUTPUT") or "http").strip().lower()
    if output not in OUTPUTS:
        raise ConfigError("OUTPUT must be one of %s, got %r" % (", ".join(OUTPUTS), output))
    vehicles = _num(env, "SIM_VEHICLES", 16, int)
    if not (1 <= vehicles <= MAX_VEHICLES):
        raise ConfigError("SIM_VEHICLES must be between 1 and %d, got %d" % (MAX_VEHICLES, vehicles))
    interval_ms = _num(env, "SIM_INTERVAL_MS", 1000, int)
    if interval_ms < MIN_INTERVAL_MS:
        raise ConfigError("SIM_INTERVAL_MS must be at least %d, got %d" % (MIN_INTERVAL_MS, interval_ms))
    scale = _num(env, "SIM_SCALE", 1.0, float)
    if not (0.1 <= scale <= 20):
        raise ConfigError("SIM_SCALE must be between 0.1 and 20, got %g" % scale)
    share = _num(env, "SIM_EVENT_SHARE", 0.25, float)
    if not (0.0 <= share <= 1.0):
        raise ConfigError("SIM_EVENT_SHARE must be between 0 and 1, got %g" % share)
    demand = _num(env, "SIM_DEMAND", 9.0, float)
    if not (0.0 < demand <= 2000.0):
        raise ConfigError("SIM_DEMAND must be between 0 and 2000 requests per idle cab per hour, got %g" % demand)
    backfill = _num(env, "SIM_BACKFILL_DAYS", 7, int)
    if not (0 <= backfill <= 60):
        raise ConfigError("SIM_BACKFILL_DAYS must be between 0 and 60, got %d" % backfill)
    backend = (env.get("BACKEND_URL") or "http://localhost:8080").strip()
    if output == "http" and not backend.lower().startswith(("http://", "https://")):
        raise ConfigError("BACKEND_URL must start with http:// or https://, got %r" % backend)
    kafka = {
        "bootstrap": (env.get("KAFKA_BOOTSTRAP") or "").strip(),
        "topic": (env.get("KAFKA_TOPIC") or "").strip(),
        "protocol": (env.get("KAFKA_SECURITY_PROTOCOL") or "SASL_PLAINTEXT").strip(),
        "mechanism": (env.get("KAFKA_SASL_MECHANISM") or "SCRAM-SHA-512").strip(),
        "username": (env.get("KAFKA_USERNAME") or "").strip(),
        "password": env.get("KAFKA_PASSWORD") or "",
        "ca_file": (env.get("KAFKA_CA_FILE") or "").strip(),
    }
    mode = (env.get("SIM_MODE") or "simulate").strip().lower()
    if mode not in MODES:
        raise ConfigError("SIM_MODE must be one of %s, got %r" % (", ".join(MODES), mode))
    user = kafka["username"]
    source = {
        "topic": (env.get("SOURCE_TOPIC") or "").strip(),
        "group": (env.get("SOURCE_GROUP") or "").strip() or ((user + "_") if user else "") + "fleet-guardian-enricher",
        "offset_reset": (env.get("SOURCE_OFFSET_RESET") or "latest").strip().lower(),
    }
    if source["offset_reset"] not in ("earliest", "latest"):
        raise ConfigError("SOURCE_OFFSET_RESET must be earliest or latest, got %r" % source["offset_reset"])
    cfg = Config(output=output, backend_url=backend, ingest_token=(env.get("INGEST_TOKEN") or "").strip(),
                 vehicles=vehicles, interval_ms=interval_ms, seed=_num(env, "SIM_SEED", 7, int), scale=scale,
                 events=_bool(env, "SIM_EVENTS", True), event_share=share, trips=_bool(env, "SIM_TRIPS", True),
                 demand=demand, backfill_days=backfill, kafka=kafka, mode=mode, source=source, adapt=_bool(env, "ENRICH_ADAPT_TO_CAB", True))
    if output == "kafka":
        validate_kafka(kafka)
    if mode in ("enrich", "both"):
        if not source["topic"]:
            raise ConfigError("SIM_MODE=%s needs SOURCE_TOPIC (the topic the Condense Data Simulator writes to)" % mode)
        validate_kafka({**kafka, "topic": source["topic"]})
    return cfg


def validate_kafka(cfg: dict) -> None:
    missing = [k for k in ("bootstrap", "topic") if not cfg.get(k)]
    if missing:
        raise ConfigError("OUTPUT=kafka needs " + ", ".join("KAFKA_" + m.upper() for m in missing))
    if "SASL" in cfg.get("protocol", "") and not (cfg.get("username") and cfg.get("password")):
        raise ConfigError("KAFKA_USERNAME and KAFKA_PASSWORD are required for protocol %s" % cfg["protocol"])
