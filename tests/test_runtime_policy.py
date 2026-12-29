"""Loopback-only cross-component policy and telemetry regressions."""
from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor
import hashlib
from http.client import HTTPConnection
import json
import os
import re
from pathlib import Path
import runpy
import signal
import socket
import subprocess
import tempfile
import threading
import time
import unittest

ROOT = Path(__file__).resolve().parents[1]
BIN = Path(os.environ.get("SVINCOLO_TEST_BIN", ROOT / "target/debug/svincolo")).resolve()
Mock = runpy.run_path(str(ROOT / "scripts/mock-clients.py"))["Mock"]
CHAT = "/v1/chat/completions"
IMAGE = "/v1/images/generations"
BASIC = {"model": "chat", "messages": [{"role": "user", "content": "synthetic input"}]}


def logged(folder, event):
    rows = map(json.loads, (folder / "events.log").read_text().splitlines())
    return [row for row in rows if row["event"] == event]


def gauges(folder):
    path = folder / "metrics.prom"
    text = path.read_text() if path.is_file() else ""
    return {name: int(value) for name, value in map(str.split, text.splitlines())}


def wait_for(predicate):
    for _ in range(150):
        if predicate():
            return
        time.sleep(.025)
    raise AssertionError("operational snapshot did not converge")


@contextmanager
def router(upstream="", caller="", on_call=None, buffered=False, server="", metrics="metrics.prom"):
    calls = []

    def observe(path, body):
        calls.append(path)
        if on_call:
            on_call()

    with tempfile.TemporaryDirectory() as tmp, Mock(0, on_call=observe) as mock:
        thread = threading.Thread(target=mock.serve_forever, kwargs={"poll_interval": .025}, daemon=True)
        thread.start()
        folder = Path(tmp)
        config = folder / "test.toml"
        (folder / "test.key").write_text("only-a-fixture")
        (folder / "provider.key").write_text("mock-only")
        (folder / "limits.json").write_text('{"app":{},"provider":{}}')
        config.write_text(f"""version=1
[server]
listen="127.0.0.1:0"
drain_delay_s=0
grace_s=2
{server}
[[upstream]]
name="provider"
kind="openai"
base_url="http://127.0.0.1:{mock.server_port}/v1"
key_file="provider.key"
{upstream}
[[route]]
name="chat"
upstream="provider"
locality="local"
surfaces={{chat="raw",images="raw",transcriptions="raw"}}
max_images=2
image_sizes=["512x512"]
max_audio_bytes=4
[[route]]
name="strict"
upstream="provider"
locality="local"
surfaces={{chat="managed"}}
[[caller]]
name="example"
routes=["*"]
key_file="test.key"
{caller}
""")
        status = folder / "status.json"
        output = folder / "events.log"
        with output.open("w") as stream:
            proc = subprocess.Popen([str(BIN), "serve", "--config", str(config)], stdout=subprocess.PIPE if buffered else stream,
                                    stderr=subprocess.PIPE, text=True, env={
                                        "SVINCOLO_BUFFER_LOGS": str(int(buffered)),
                                        "SVINCOLO_SPEND_DIR": tmp, "SVINCOLO_STATUS_FILE": str(status),
                                        "SVINCOLO_METRICS_FILE": str(folder / metrics)})
            assert proc.stderr is not None
            try:
                line = proc.stderr.readline()
                assert "listening on" in line, line
                port = int(line.rsplit(":", 1)[1])
                (folder / "port").write_text(str(port))

                def call(path=CHAT, data=None, method="POST", headers=None):
                    conn = HTTPConnection("127.0.0.1", port, timeout=4)
                    try:
                        body = data if isinstance(data, bytes) else json.dumps(data or BASIC)
                        conn.request(method, path, body if method == "POST" else None,
                                     {"Content-Type": "application/json", "Authorization": "Bearer only-a-fixture",
                                      **(headers or {})})
                        res = conn.getresponse()
                        return res.status, res.read(), res.headers
                    finally:
                        conn.close()

                yield call, calls, folder, proc, mock
            finally:
                proc.terminate()
                proc.wait(timeout=5)
                proc.stderr.close()
                if proc.stdout is not None:
                    proc.stdout.close()
                mock.shutdown()


@unittest.skipUnless(BIN.is_file(), "build Svincolo first")
class RuntimePolicy(unittest.TestCase):
    def test_denial_never_debits_rate_or_dispatches(self):
        for scope in ("caller", "upstream"):
            for stale in (False, True):
                with self.subTest(scope=scope, stale=stale), router(**{scope: "requests_per_minute=1"}) as (call, calls, folder, proc, _):
                    limits = folder / "limits.json"
                    now = int(time.time())
                    limits.write_text('{"app":{"example":{"period":"day","hard":1}},"provider":{}}')
                    (folder / "usage.json").write_text(json.dumps({
                        "recorded_at": now - (200 if stale else 0),
                        "periods": {"day": {"start": now - 60, "end": now + 60,
                                            "app": {"example": 1}, "provider": {}}}}))
                    for _ in range(2):
                        self.assertEqual(call()[0], 503 if stale else 402)
                    self.assertFalse(calls)
                    event, _repeat = logged(folder, "request_refused")
                    self.assertTrue(event.pop("request_id"))
                    self.assertEqual(event, {
                        "event": "request_refused", "status": 503 if stale else 402,
                        "code": "spend_state_unavailable" if stale else "spend_cap_reached",
                        "caller": "example", "route": "chat"})
                    limits.write_text('{"app":{},"provider":{}}')
                    self.assertEqual(call()[0], 200)
                    self.assertEqual(call()[0], 429)
                    self.assertEqual(calls, [CHAT])
                    counts = {"spend_state_unavailable" if stale else "spend_cap_reached": 2,
                              f"{scope}_rate_limit": 1}
                    names = {f'svincolo_rejections_by_code_total{{code="{code}"}}': count
                             for code, count in counts.items()}
                    wait_for(lambda: gauges(folder).get("svincolo_rejections_total") == 3)
                    self.assertEqual({name: count for name, count in gauges(folder).items()
                                      if "by_code" in name}, names)
                    # The reason is logged once, not for each refused request.
                    proc.terminate()
                    assert proc.stderr is not None
                    self.assertEqual([line for line in proc.stderr if "ledger" in line],
                                     ["svincolo: spending ledger unavailable: usage.json is older than 120 seconds\n"]
                                     if stale else [])

    def test_permission_refusals_are_logged_without_the_key(self):
        with router(caller='surface_grants={strict=["chat"],chat=["images"]}') as (call, calls, folder, proc, _):
            for _ in range(3):
                self.assertEqual(call(headers={"Authorization": "Bearer wrong-secret"})[0], 401)
            self.assertEqual(call()[0], 403)
            self.assertFalse(calls)
            events = [(row["status"], row["code"], row["caller"], row["route"], row.get("suppressed"))
                      for row in logged(folder, "request_refused")]
            self.assertEqual(events, [(401, "caller_key_unknown", None, None, 0),
                                      (403, "route_not_permitted", "example", "chat", None)])
            self.assertNotIn("wrong-secret", (folder / "events.log").read_text())

    def test_destination_names_the_router_error(self):
        with router() as (call, calls, folder, _, mock):
            self.assertEqual(call()[0], 200)
            body = dict(BASIC, model="strict", response_format={"type": "json_schema", "json_schema": {
                "schema": {"type": "object", "required": ["absent"], "properties": {"absent": {"const": 1}}}}})
            self.assertEqual(call(data=body, headers={"x-svincolo-no-retry": "true"})[0], 502)
            mock.shutdown()
            mock.server_close()
            self.assertEqual(call()[0], 502)
            self.assertEqual([row["error_code"] for row in logged(folder, "destination")],
                             [None, "invalid_output", "upstream_unreachable"])

    def test_queue_time_and_held_bytes_are_reported(self):
        gate = threading.Event()
        with router(upstream="max_concurrent=1\nqueue_limit=2\nmax_wait_ms=4000",
                    on_call=lambda: gate.wait(4)) as (call, calls, folder, *_):
            with ThreadPoolExecutor(max_workers=2) as pool:
                try:
                    results = [pool.submit(call)]
                    wait_for(lambda: len(calls) == 1)
                    results.append(pool.submit(call))
                    wait_for(lambda: gauges(folder).get("svincolo_queued") == 1)
                    held = gauges(folder)
                    self.assertGreater(held["svincolo_queued_bytes"], 0)
                    self.assertEqual(held["svincolo_connections"], 2)
                    # Only durable mode receives requests outside the active slots.
                    self.assertEqual(held["svincolo_submissions"], 0)
                finally:
                    gate.set()
                self.assertEqual([result.result()[0] for result in results], [200, 200])
            wait_for(lambda: gauges(folder)["svincolo_queued_bytes"] == 0)
            first, second = [row["queue_ms"] for row in logged(folder, "destination")]
            self.assertLess(first, 50)
            self.assertGreaterEqual(second, 100)

    def test_refused_connections_are_counted_and_logged(self):
        with router(server="max_in_flight=1\nmax_connections=2") as (_, _calls, folder, proc, _mock):
            assert proc.stderr is not None
            port = folder / "port"
            address = ("127.0.0.1", int(port.read_text()))
            sockets = [socket.create_connection(address) for _ in range(2)]
            try:
                for _ in range(2):
                    with socket.create_connection(address, timeout=2) as extra:
                        self.assertEqual(extra.recv(1), b"")
                wait_for(lambda: gauges(folder).get("svincolo_connections_refused_total") == 2)
                self.assertEqual(gauges(folder)["svincolo_connections"], 2)
            finally:
                for held in sockets:
                    held.close()
            proc.terminate()
            lines = [line for line in proc.stderr if "refusing connections" in line]
            self.assertEqual(lines, ["svincolo: refusing connections above server.max_connections = 2\n"])

    def test_configuration_warnings_reach_the_log(self):
        with router(upstream="queue_limit=2\nmax_wait_ms=0") as (_, _calls, folder, proc, _mock):
            assert proc.stderr is not None
            status = folder / "status.json"
            wait_for(status.is_file)
            config = folder / "test.toml"
            config.write_text(config.read_text().replace('routes=["*"]\n', ""))
            proc.send_signal(signal.SIGHUP)
            wait_for(lambda: json.loads(status.read_text())["generation"] == 2)
            proc.terminate()
            lines = proc.stderr.read().splitlines()
            reload = lines.index("svincolo: configuration reloaded")
            for printed, omitted in [(lines[:reload], False), (lines[reload + 1:], True)]:
                warnings = " ".join(line for line in printed if line.startswith("warning: "))
                self.assertIn("max_wait_ms", warnings)
                self.assertEqual("omits routes" in warnings, omitted)

    def test_media_bounds_methods_and_limits(self):
        with router() as (call, calls, _, _, _):
            status, _, headers = call(method="GET")
            self.assertEqual((status, headers["Allow"]), (405, "POST"))
            self.assertEqual(call("/v1/models")[2]["Allow"], "GET")
            self.assertEqual(call("/absent")[0], 404)
            self.assertEqual(call(headers={"x-svincolo-timeout-ms": "0"})[0], 400)
            for n, size in [(3, "512x512"), (1, "other")]:
                self.assertEqual(call(IMAGE, {"model": "chat", "n": n, "size": size})[0], 400)
            for payload, code in [(b"12345", 413), (b"1234", 200)]:
                data = (b'--form\r\nContent-Disposition: form-data; name="model"\r\n\r\nchat\r\n'
                        b'--form\r\nContent-Disposition: form-data; name="file"; filename="clip.wav"\r\n\r\n'
                        + payload + b'\r\n--form--\r\n')
                self.assertEqual(call("/v1/audio/transcriptions", data,
                                      headers={"Content-Type": "multipart/form-data; boundary=form"})[0], code)
            self.assertEqual(call(IMAGE, {"model": "chat", "n": 2, "size": "512x512"})[0], 200)
            self.assertEqual(calls, ["/v1/audio/transcriptions", IMAGE])

    def test_reload_status_terminal_events_and_fixed_cardinality(self):
        with router() as (call, _, folder, proc, mock):
            path = folder / "status.json"
            config = folder / "test.toml"
            def state():
                return json.loads(path.read_text())
            wait_for(path.is_file)
            valid = config.read_bytes()
            self.assertEqual(state()["applied_config_sha256"], hashlib.sha256(valid).hexdigest())
            config.write_text("version = 100")
            proc.send_signal(signal.SIGHUP)
            wait_for(lambda: state()["rejection_reason"])
            self.assertEqual(state()["generation"], 1)
            self.assertEqual(state()["rejected_config_sha256"], hashlib.sha256(config.read_bytes()).hexdigest())
            mock.scenario = "late-error"
            self.assertEqual(call()[0], 200)
            config.write_bytes(valid + b"\n")
            proc.send_signal(signal.SIGHUP)
            wait_for(lambda: state()["generation"] == 2)
            self.assertIsNone(state()["rejection_reason"])
            mock.scenario = "success"
            self.assertEqual(call()[0], 200)
            metrics = folder / "metrics.prom"
            wait_for(lambda: "svincolo_attempts_total 2\n" in metrics.read_text())
            self.assertNotIn("example", metrics.read_text())
            events = [json.loads(row) for row in (folder / "events.log").read_text().splitlines()]
            self.assertEqual([row["outcome"] for row in events if row["event"] == "response_end"],
                             ["protocol_error", "complete"])

    def test_each_requested_reload_is_answered(self):
        with router() as (_, _calls, folder, proc, _mock):
            assert proc.stderr is not None
            wait_for((folder / "status.json").is_file)
            def reload():
                proc.send_signal(signal.SIGHUP)
                assert proc.stderr is not None
                return proc.stderr.readline()
            self.assertEqual(reload(), "svincolo: configuration unchanged\n")
            (folder / "test.toml").write_text("version = 100")
            rejected = reload()
            self.assertIn("configuration reload rejected", rejected)
            self.assertEqual(reload(), rejected)

    def test_a_lasting_write_failure_is_logged_once(self):
        with router(metrics="late/metrics.prom") as (_, _calls, folder, proc, _mock):
            assert proc.stderr is not None
            time.sleep(2.5)
            (folder / "late").mkdir()
            wait_for((folder / "late/metrics.prom").is_file)
            proc.terminate()
            lines = [line for line in proc.stderr if "operational snapshot" in line]
            self.assertEqual(len(lines), 2, lines)
            self.assertIn("unavailable", lines[0])
            self.assertIn("written again", lines[1])

    def test_reload_refuses_settings_that_need_a_database(self):
        for setting, place in [("tokens_per_minute=1000", 'key_file="provider.key"'),
                               ('chat_fallbacks={strict="reserve"}', "grace_s=2")]:
            with self.subTest(setting), router() as (call, _, folder, proc, mock):
                config = folder / "test.toml"
                path = folder / "status.json"
                wait_for(path.is_file)
                backup = f'''
[[upstream]]
name="backup"
kind="openai_compatible"
managed_profile="prompt"
base_url="http://127.0.0.1:{mock.server_port}/v1"
[[route]]
name="reserve"
upstream="backup"
locality="local"
surfaces={{chat="managed"}}
'''
                config.write_text(config.read_text().replace(place, f"{place}\n{setting}", 1) + backup)
                proc.send_signal(signal.SIGHUP)
                wait_for(lambda: json.loads(path.read_text())["rejection_reason"])
                status = json.loads(path.read_text())
                self.assertEqual(status["rejection_reason"],
                                 setting.split("=")[0] + " requires SVINCOLO_DATABASE_URL")
                self.assertEqual(status["generation"], 1)
                self.assertEqual(call()[0], 200)

    def test_deadline_and_retry_budget(self):
        with router(on_call=lambda: time.sleep(.35)) as (call, calls, *rest):
            status, _, headers = call(headers={"x-svincolo-timeout-ms": "120"})
            self.assertEqual(status, 504)
            self.assertEqual(headers["x-svincolo-provider-reached"], "unknown")
            self.assertEqual(calls, [CHAT])
        with router(upstream="max_concurrent_retries=0") as (call, calls, _, _, mock):
            mock.scenario = "format-refusal"
            format_ = {"type": "json_schema", "json_schema": {"name": "sample", "strict": True,
                        "schema": {"type": "object", "properties": {}, "additionalProperties": False}}}
            status, data, headers = call(data=dict(BASIC, model="strict", response_format=format_))
            self.assertEqual(status, 429, data)
            self.assertEqual(headers["x-svincolo-attempts"], "1")
            self.assertEqual(json.loads(data)["error"]["code"], "retry_concurrency_limit")
            self.assertEqual(calls, [CHAT])

    def test_slow_output_bounds_dispatch_and_recovers(self):
        events = []
        with router(buffered=True) as (call, calls, folder, proc, _):
            pipe = proc.stdout
            assert pipe is not None
            for _ in range(1500):
                status, data, _headers = call()
                if status == 503:
                    self.assertEqual(json.loads(data)["error"]["code"], "accounting_backpressure")
                    break
                self.assertEqual(status, 200)
            else:
                self.fail("expected bounded accounting backpressure")
            before = len(calls)
            # Metrics are published atomically once a second. Keep the pipe
            # blocked until the writer has reported both pressure signals.
            path = folder / "metrics.prom"
            def pressure_reported():
                if not path.exists():
                    return False
                text = path.read_text()
                return all(re.search(rf"svincolo_log_{key}_total [1-9]", text)
                           for key in ("refused", "dropped"))
            wait_for(pressure_reported)
            self.assertEqual(call()[0], 503)
            self.assertEqual(len(calls), before)
            metrics = (folder / "metrics.prom").read_text()
            self.assertRegex(metrics, r"svincolo_log_refused_total [1-9]")
            self.assertRegex(metrics, r"svincolo_log_dropped_total [1-9]")
            def collect():
                for line in pipe:
                    event = json.loads(line)
                    if event["event"] == "native_usage":
                        events.append(event["request_id"])
            reader = threading.Thread(target=collect, daemon=True)
            reader.start()
            wait_for(lambda: len(events) == before)
            self.assertEqual(call()[0], 200)
            start = time.monotonic()
            proc.terminate()
            proc.wait(timeout=3)
            reader.join(1)
            self.assertLess(time.monotonic() - start, 2)
            self.assertFalse(reader.is_alive())
            self.assertEqual(len(events), len(calls))
            self.assertEqual(len(set(events)), len(calls))

    @staticmethod
    def structured():
        schema = {"type": "json_schema", "json_schema": {"name": "sample", "strict": True,
                  "schema": {"type": "object", "additionalProperties": False, "properties": {
                      "tags": {"type": "array", "items": {"type": "string"}, "maxItems": 3}}}}}
        return dict(BASIC, model="strict", response_format=schema)

    def test_format_fallback_shares_initial_deadline(self):
        with router(on_call=lambda: time.sleep(.8)) as (call, calls, _, _, mock):
            mock.scenario = "format-refusal"
            start = time.monotonic()
            status, _, headers = call(data=self.structured(), headers={"x-svincolo-timeout-ms": "1000"})
            self.assertEqual(status, 504)
            self.assertLess(time.monotonic() - start, 1.5)
            self.assertEqual(headers["x-svincolo-attempts"], "2")
            self.assertEqual(len(calls), 2)

    def test_concurrent_retry_ceiling(self):
        gate = threading.Event()
        with router(upstream="max_concurrent_retries=2") as (call, calls, _, _, mock):
            mock.scenario = "format-refusal"
            def observe(path, raw):
                if json.loads(raw).get("response_format", {}).get("type") == "json_schema":
                    calls.append("initial")
                else:
                    calls.append("repeat")
                    gate.wait(3)
            mock.on_call = observe
            with ThreadPoolExecutor(max_workers=20) as pool:
                results = [pool.submit(call, data=self.structured()) for _ in range(20)]
                try:
                    # The 18 refusals can arrive before both admitted retries
                    # reach the mock. Observe both events before opening the gate.
                    wait_for(lambda: calls.count("repeat") >= 2 and sum(f.done() for f in results) >= 18)
                    self.assertEqual(sum(f.done() for f in results), 18)
                    self.assertEqual(calls.count("repeat"), 2)
                    self.assertEqual(calls.count("initial"), 20)
                finally:
                    gate.set()
                replies = [future.result() for future in results]
                self.assertEqual(sum(r[0] == 429 for r in replies), 18)
                self.assertEqual(sum(r[2]["x-svincolo-attempts"] == "2" for r in replies), 2)

    def test_constraints(self):
        size = "max_body_bytes=1048576\nmax_buffered_bytes=1048576"
        for reason, server, upstream in [
            ("active_slots", "max_in_flight=1", ""),
            ("queued_bytes", size, "max_concurrent=1\nqueue_limit=3"),
            ("managed_work_bytes", size, ""),
        ]:
            gate = threading.Event()
            with router(server=server, upstream=upstream, on_call=lambda: gate.wait(3)) as (call, calls, root, *_):
                with ThreadPoolExecutor(max_workers=1) as pool:
                    if reason == "managed_work_bytes":
                        self.assertEqual(call(data=dict(BASIC, model="strict"))[0], 429)
                        self.assertFalse(calls)
                    else:
                        first = pool.submit(call)
                        try:
                            wait_for(lambda: len(calls) == 1)
                            self.assertEqual(call()[0], 429)
                            self.assertEqual(len(calls), 1)
                        finally:
                            gate.set()
                        self.assertEqual(first.result()[0], 200)
                rows = (root / "events.log").read_text()
                self.assertNotIn("synthetic input", rows)
                [event] = logged(root, "admission_refused")
                self.assertEqual(event["constraint"], reason)
                self.assertEqual(event["caller"], "example")
                # A full server refuses before it reads which model is meant.
                route = {"active_slots": None, "managed_work_bytes": "strict"}.get(reason, "chat")
                self.assertEqual((event["route"], event["provider"]), (route, route and "provider"))

    def test_shutdown_summaries(self):
        for trigger in ("drained", "second_signal", "grace_expired"):
            gate = threading.Event()
            with router(on_call=lambda: gate.wait(4)) as (call, calls, _, proc, _mock):
                with ThreadPoolExecutor(max_workers=1) as pool:
                    if trigger != "drained":
                        pool.submit(call)
                        wait_for(lambda: len(calls) == 1)
                    proc.terminate()
                    if trigger == "second_signal":
                        time.sleep(.15)
                        proc.send_signal(signal.SIGINT)
                    try:
                        proc.wait(timeout=3)
                        assert proc.stderr is not None
                        summary = [json.loads(row) for row in proc.stderr if row.startswith("{")]
                        self.assertEqual(len(summary), 1)
                        self.assertEqual(summary[0]["trigger"], trigger)
                        if trigger == "drained":
                            self.assertEqual((summary[0]["active"], summary[0]["queued"]), (0, 0))
                    finally:
                        gate.set()

    def test_cut_requests_keep_their_usage_record(self):
        for second_signal in (False, True):
            gate = threading.Event()
            with self.subTest(second_signal=second_signal), \
                    router(buffered=True, on_call=lambda: gate.wait(6)) as (call, calls, _, proc, _mock):
                with ThreadPoolExecutor(max_workers=3) as pool:
                    try:
                        for _ in range(3):
                            pool.submit(call)
                        wait_for(lambda: len(calls) == 3)
                        proc.terminate()
                        if second_signal:
                            time.sleep(.15)
                            proc.send_signal(signal.SIGINT)
                        proc.wait(timeout=4)
                        assert proc.stdout is not None
                        events = [json.loads(row) for row in proc.stdout]
                        self.assertEqual([row["attempts"] for row in events if row["event"] == "native_usage"],
                                         [1, 1, 1])
                    finally:
                        gate.set()

    def test_unknown_reservation_reconciles_and_restart_is_process_local(self):
        def enable(folder):
            (folder / "limits.json").write_text(json.dumps({
                "app": {"example": {"period": "day", "hard": 10, "reserve_micro_usd": 6}},
                "provider": {}}))
            now = int(time.time())
            path = folder / "usage.json"
            state = {"recorded_at": now, "periods": {
                "day": {"start": now - 60, "end": now + 60, "app": {}, "provider": {}}}}
            path.write_text(json.dumps(state))
            return path, state

        with router() as (call, calls, folder, _, _mock):
            path, state = enable(folder)
            status, _, headers = call()
            self.assertEqual(status, 200)
            self.assertEqual(call()[0], 402)
            self.assertEqual(len(calls), 1)
            state["priced_request_ids"] = [headers["x-svincolo-request-id"]]
            state["periods"]["day"]["app"]["example"] = 4
            path.write_text(json.dumps(state))
            self.assertEqual(call()[0], 200)
            self.assertEqual(call()[0], 402)
        with router() as (call, _calls, folder, _, _mock):
            path, _empty = enable(folder)
            path.write_text(json.dumps(state))
            self.assertEqual(call()[0], 200)
