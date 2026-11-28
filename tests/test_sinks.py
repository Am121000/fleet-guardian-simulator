import asyncio
import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from sim.config import ConfigError, load_config
from sim.sinks import HttpSink, KafkaSink, StdoutSink, build_kafka_kwargs, make_sink

CFG = {"bootstrap": "h:9093", "topic": "sales-ocean_t", "protocol": "SASL_PLAINTEXT", "mechanism": "SCRAM-SHA-512",
       "username": "u", "password": "p", "ca_file": ""}
MSGS = [{"asset_id": "VH-1001", "event_type": "fleet_telemetry"}, {"event_id": "evt-1", "event_type": "city_event"}]


def run(coro):
    return asyncio.get_event_loop_policy().new_event_loop().run_until_complete(coro)


class FakeProducer:
    def __init__(self, fail_start=False, fail_send=False):
        self.fail_start, self.fail_send = fail_start, fail_send
        self.sent, self.started, self.stopped, self.flushed = [], False, False, 0

    async def start(self):
        if self.fail_start:
            raise ConnectionError("broker down")
        self.started = True

    async def send(self, topic, value, key=None):
        if self.fail_send:
            raise ConnectionError("send failed")
        self.sent.append((topic, value, key))

    async def flush(self):
        self.flushed += 1

    async def stop(self):
        self.stopped = True


# -- kafka -----------------------------------------------------------------------------------------
def test_kafka_sink_sends_keyed_json():
    p = FakeProducer()
    async def factory():
        return p
    sink = KafkaSink(CFG, factory)
    assert run(sink.send(MSGS)) is True
    assert [(t, k) for t, _v, k in p.sent] == [("sales-ocean_t", b"VH-1001"), ("sales-ocean_t", b"evt-1")]
    assert json.loads(p.sent[0][1])["event_type"] == "fleet_telemetry"
    assert p.flushed == 1 and sink.sent == 2 and sink.dropped == 0


def test_kafka_sink_survives_broker_down_and_reconnects_with_backoff():
    now = [0.0]
    producers = [FakeProducer(fail_start=True), FakeProducer()]
    async def factory():
        return producers.pop(0)
    sink = KafkaSink(CFG, factory, clock=lambda: now[0])
    assert run(sink.send(MSGS)) is False                      # connect fails: no exception, messages dropped
    assert sink.dropped == 2 and "broker down" in sink.last_error
    assert run(sink.send(MSGS)) is False and len(producers) == 1   # still inside the backoff window: no new attempt
    now[0] = 3.0
    assert run(sink.send(MSGS)) is True and sink.sent == 2


def test_kafka_sink_recovers_after_send_failure():
    now = [0.0]
    bad, good = FakeProducer(fail_send=True), FakeProducer()
    producers = [bad, good]
    async def factory():
        return producers.pop(0)
    sink = KafkaSink(CFG, factory, clock=lambda: now[0])
    assert run(sink.send(MSGS)) is False and bad.stopped and sink.producer is None
    now[0] = 5.0
    assert run(sink.send(MSGS)) is True and len(good.sent) == 2


def test_kafka_kwargs_and_validation():
    kw = build_kafka_kwargs(CFG)
    assert kw["security_protocol"] == "SASL_PLAINTEXT" and kw["sasl_mechanism"] == "SCRAM-SHA-512"
    assert kw["sasl_plain_username"] == "u" and "ssl_context" not in kw
    assert "ssl_context" in build_kafka_kwargs({**CFG, "protocol": "SASL_SSL"})
    with pytest.raises(ConfigError):
        KafkaSink({**CFG, "bootstrap": ""})


def test_make_sink_picks_the_configured_output():
    assert isinstance(make_sink(load_config({"OUTPUT": "stdout"})), StdoutSink)
    assert isinstance(make_sink(load_config({"OUTPUT": "http"})), HttpSink)
    assert isinstance(make_sink(load_config({"OUTPUT": "kafka", "KAFKA_BOOTSTRAP": "h:1", "KAFKA_TOPIC": "t",
                                              "KAFKA_SECURITY_PROTOCOL": "PLAINTEXT"})), KafkaSink)


# -- http ------------------------------------------------------------------------------------------
class Recorder(BaseHTTPRequestHandler):
    received = []
    status = 200

    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        Recorder.received.append((self.path, self.headers.get("Authorization"), json.loads(body)))
        self.send_response(Recorder.status)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(b"{}")

    def log_message(self, *a):
        pass


@pytest.fixture()
def server():
    Recorder.received, Recorder.status = [], 200
    srv = HTTPServer(("127.0.0.1", 0), Recorder)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield "http://127.0.0.1:%d" % srv.server_address[1]
    srv.shutdown()


def test_http_sink_posts_one_array_per_tick_with_token(server):
    sink = HttpSink(server, "tok")
    assert run(sink.send(MSGS)) is True
    path, auth, body = Recorder.received[0]
    assert path == "/api/ingest" and auth == "Bearer tok" and body == MSGS
    assert len(Recorder.received) == 1 and sink.sent == 2


def test_http_sink_without_token_sends_no_auth_header(server):
    run(HttpSink(server).send(MSGS))
    assert Recorder.received[0][1] is None


def test_http_sink_tolerates_backend_down_and_error_status(server):
    down = HttpSink("http://127.0.0.1:1", timeout=2)
    assert run(down.send(MSGS)) is False and down.failed == 2 and down.last_error
    Recorder.status = 401
    bad = HttpSink(server)
    assert run(bad.send(MSGS)) is False and "401" in bad.last_error
    Recorder.status = 200
    assert run(bad.send(MSGS)) is True and bad.last_error is None     # recovers on the next tick


def test_stdout_sink_prints_json_lines(capsys):
    assert run(StdoutSink().send(MSGS)) is True
    lines = capsys.readouterr().out.strip().splitlines()
    assert [json.loads(l) for l in lines] == MSGS
