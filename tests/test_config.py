import pytest

from sim.config import ConfigError, load_config

KAFKA = {"OUTPUT": "kafka", "KAFKA_BOOTSTRAP": "10.0.0.1:9093", "KAFKA_TOPIC": "sales-ocean_x",
         "KAFKA_USERNAME": "u", "KAFKA_PASSWORD": "secret-pw"}


def test_defaults():
    c = load_config({})
    assert (c.output, c.backend_url, c.vehicles, c.interval_ms, c.seed, c.scale, c.events) == \
        ("http", "http://localhost:8080", 12, 1000, 7, 1.0, True)
    assert c.kafka["protocol"] == "SASL_PLAINTEXT" and c.kafka["mechanism"] == "SCRAM-SHA-512"
    assert (c.trips, c.demand, c.backfill_days) == (True, 9.0, 7)


@pytest.mark.parametrize("env,msg", [
    ({"OUTPUT": "nats"}, "OUTPUT"),
    ({"SIM_VEHICLES": "0"}, "SIM_VEHICLES"),
    ({"SIM_VEHICLES": "10001"}, "SIM_VEHICLES"),
    ({"SIM_VEHICLES": "many"}, "SIM_VEHICLES"),
    ({"SIM_INTERVAL_MS": "100"}, "SIM_INTERVAL_MS"),
    ({"SIM_SCALE": "0"}, "SIM_SCALE"),
    ({"SIM_EVENT_SHARE": "2"}, "SIM_EVENT_SHARE"),
    ({"SIM_EVENTS": "maybe"}, "SIM_EVENTS"),
    ({"BACKEND_URL": "localhost:8080"}, "BACKEND_URL"),
    ({"SIM_TRIPS": "sometimes"}, "SIM_TRIPS"),
    ({"SIM_DEMAND": "0"}, "SIM_DEMAND"),
    ({"SIM_DEMAND": "lots"}, "SIM_DEMAND"),
    ({"SIM_BACKFILL_DAYS": "-1"}, "SIM_BACKFILL_DAYS"),
    ({"SIM_BACKFILL_DAYS": "400"}, "SIM_BACKFILL_DAYS"),
])
def test_invalid_values_fail_with_a_clear_message(env, msg):
    with pytest.raises(ConfigError, match=msg):
        load_config(env)


def test_limits_accepted():
    c = load_config({"SIM_VEHICLES": "10000", "SIM_INTERVAL_MS": "200", "SIM_EVENTS": "false"})
    assert c.vehicles == 10000 and c.interval_ms == 200 and c.events is False


def test_kafka_requires_bootstrap_topic_and_credentials():
    assert load_config(KAFKA).kafka["topic"] == "sales-ocean_x"
    with pytest.raises(ConfigError, match="KAFKA_BOOTSTRAP"):
        load_config({"OUTPUT": "kafka", "KAFKA_TOPIC": "t"})
    with pytest.raises(ConfigError, match="KAFKA_TOPIC"):
        load_config({"OUTPUT": "kafka", "KAFKA_BOOTSTRAP": "h:1"})
    with pytest.raises(ConfigError, match="KAFKA_USERNAME and KAFKA_PASSWORD"):
        load_config({"OUTPUT": "kafka", "KAFKA_BOOTSTRAP": "h:1", "KAFKA_TOPIC": "t"})
    # plaintext without SASL needs no credentials; other outputs never need Kafka settings
    load_config({"OUTPUT": "kafka", "KAFKA_BOOTSTRAP": "h:1", "KAFKA_TOPIC": "t", "KAFKA_SECURITY_PROTOCOL": "PLAINTEXT"})
    load_config({"OUTPUT": "stdout"})


def test_secrets_never_appear_in_repr():
    c = load_config({**KAFKA, "INGEST_TOKEN": "tok-123"})
    text = repr(c)
    assert "secret-pw" not in text and "tok-123" not in text and "***" in text


def test_trip_settings():
    c = load_config({"SIM_TRIPS": "false", "SIM_DEMAND": "30", "SIM_BACKFILL_DAYS": "0"})
    assert c.trips is False and c.demand == 30.0 and c.backfill_days == 0
