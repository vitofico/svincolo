"""Integration test. Use a disposable PostgreSQL database exclusively for this run."""
import concurrent.futures
import http.client
import http.server
import json
import os
import pathlib
import signal
import socket
import subprocess
import tempfile
import threading
import time
import unittest
import uuid


DATABASE = os.environ.get("SVINCOLO_TEST_DATABASE_URL", "")


def command(config):
    return ["target/debug/svincolo", "serve", "--config", str(config)]


@unittest.skipUnless(DATABASE, "requires disposable PostgreSQL")
class Gateway(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = pathlib.Path(tmp.name)
        self.tag = uuid.uuid4().hex
        for caller in ["alice", "bob"]:
            (self.root / caller).write_text(caller + self.tag)

    def request(self, port, path, body=None, actor="alice", **headers):
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
        try:
            conn.request("GET" if body is None else "POST", path, body, {
                "Authorization": "Bearer " + actor + self.tag,
                "Content-Type": "application/json", **headers})
            res = conn.getresponse()
            return res.status, res.read(), res.headers
        finally:
            conn.close()

    def launch(self, config, **env):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        path = self.root / str(port)
        path.write_text(config.replace("{listen}", f"127.0.0.1:{port}"))
        output = (self.root / "events").open("ab")
        self.addCleanup(output.close)
        errors = (self.root / "errors").open("ab")
        self.addCleanup(errors.close)
        process = subprocess.Popen(
            command(path), stdout=output, stderr=errors,
            env={**os.environ, "SVINCOLO_DATABASE_URL": DATABASE,
                 "SVINCOLO_METRICS_FILE": str(self.root / "metrics"), **env})
        self.addCleanup(process.wait)
        self.addCleanup(process.kill)
        for _ in range(100):
            self.assertIsNone(process.poll(), self.errors())
            try:
                if self.request(port, "/readyz")[0] == 200:
                    return port, process
            except ConnectionError:
                pass
            time.sleep(.05)
        self.fail("gateway did not start")

    def errors(self):
        return (self.root / "errors").read_text()

    def logged(self, kind, job=None):
        rows = [json.loads(line) for line in (self.root / "events").read_text().splitlines(keepends=True)
                if line.endswith("\n")]
        return [row for row in rows if row["event"] == kind and job in (None, row["request_id"])]

    def eventually(self, check, seconds=5):
        end = time.monotonic() + seconds
        while not (result := check()):
            self.assertLess(time.monotonic(), end, "condition not reached")
            time.sleep(.05)
        return result


class Durable(Gateway):
    def test_recovery_and_shared_admission(self):
        calls = []
        gate = threading.Event()
        started = threading.Event()
        streamed = threading.Event()

        class Mock(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                if data["model"] in ("low", "reserve"):
                    calls.append(data["model"])
                    status = int(data["messages"][0]["content"]) if data["model"] == "low" else 200
                    self.send_response(status)
                    self.send_header("Content-Type", "application/json")
                    self.end_headers()
                    self.wfile.write(json.dumps({"id":"mock","model":data["model"],"choices":[{"message":{
                        "role":"assistant","content":"ok"},"finish_reason":"stop"}]}).encode())
                    return
                name = data["input"]
                calls.append(name)
                if name == "hold":
                    started.set()
                    gate.wait(15)
                    return
                if name == "stream":
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.end_headers()
                    self.wfile.write(b"data: start\n\n")
                    self.wfile.flush()
                    streamed.wait(5)
                    self.wfile.write(b"data: [DONE]\n\n")
                    return
                if name == "throttle" and calls.count(name) == 1:
                    self.send_response(429)
                else:
                    self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps({"value": name}).encode())

            def log_message(self, *args):
                pass

        mock = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Mock)
        threading.Thread(target=mock.serve_forever, daemon=True).start()
        self.addCleanup(mock.server_close)
        self.addCleanup(mock.shutdown)
        self.addCleanup(gate.set)
        root, tag, request = self.root, self.tag, self.request

        def launch():
            return self.launch(f'''version = 1
[server]
chat_fallbacks = {{ low = "reserve" }}
listen = "{{listen}}"
[[upstream]]
name = "mock{tag}"
kind = "openai_compatible"
managed_profile = "prompt"
base_url = "http://127.0.0.1:{mock.server_port}/v1"
max_concurrent = 1
tokens_per_minute = 10000
queue_limit = 10
max_wait_ms = 30000
[[upstream]]
name = "backup{tag}"
kind = "openai_compatible"
managed_profile = "prompt"
base_url = "http://127.0.0.1:{mock.server_port}/v1"
[[route]]
name = "low"
upstream = "mock{tag}"
locality = "local"
surfaces = {{ chat = "managed" }}
[[route]]
name = "reserve"
upstream = "backup{tag}"
locality = "local"
surfaces = {{ chat = "managed" }}
[[route]]
name = "test"
upstream = "mock{tag}"
locality = "local"
surfaces = {{ chat = "raw" }}
''' + "".join(f'''
[[caller]]
name = "{name}{tag}"
key_file = "{name}"
routes = ["test", "low"]

durable_queue_limit = 1
''' for name in ["alice", "bob"]))

        def post(port, name, key, sync=False, **headers):
            return request(port, "/v1/chat/completions",
                        json.dumps({"model": "test", "input": name}),
                        **{"Idempotency-Key": key, "Prefer": "" if sync else "respond-async",
                           **headers})

        port, process = launch()
        status, _, first = post(port, "hold", "one")
        self.assertEqual(status, 202)
        self.assertTrue(started.wait(5))
        status, body, second = post(port, "pending", "two")
        self.assertEqual(status, 202)
        self.assertEqual(json.loads(body)["state"], "queued")
        path = second["Location"]
        spec = json.loads(pathlib.Path("docs/tools-openapi.json").read_text())["components"]
        job = json.loads(body)
        schema = spec["schemas"]["Job"]
        self.assertEqual(set(job), set(schema["required"]))
        self.assertEqual(set(job), set(schema["properties"]))
        self.assertIn(job["state"], schema["properties"]["state"]["enum"])
        self.assertEqual(job["result"], path + "/result")
        for name in spec["responses"]["PendingJob"]["headers"]:
            self.assertIn(name, second)
        self.assertEqual(request(port, path, actor="bob")[0], 404)
        self.assertEqual(post(port, "changed", "two")[0], 409)
        self.assertEqual(post(port, "pending", "two")[2]["Location"], path)
        self.assertEqual(post(port, "overflow", "extra")[0], 429)
        status, body, headers = post(port, "x" * 45000, "oversize", actor="bob")
        self.assertEqual((status, json.loads(body)["error"]["code"]), (413, "token_limit"))
        self.assertIn("tokens_per_minute", json.loads(body)["error"]["message"])
        self.assertNotIn("Retry-After", headers)
        status, _, expired = post(port, "expire", "short", True, actor="bob",
                                  **{"x-svincolo-max-wait-ms": "50"})
        self.assertEqual(status, 429)
        expired = expired["x-svincolo-job-id"]
        self.assertEqual(len(self.logged("job_expired", expired)), 1)

        def rejections():
            time.sleep(1.5)
            text = (root / "metrics").read_text()
            return int(text.split("svincolo_rejections_total ")[1].split()[0])
        before = rejections()
        for _ in range(5):
            status, _, headers = request(port, f"/v1/jobs/{expired}/result", actor="bob")
            self.assertEqual((status, headers["x-svincolo-request-id"]), (429, expired))
        self.assertEqual(rejections(), before)
        refusal, = self.logged("admission_refused", expired)
        self.assertEqual(refusal["caller"], "bob" + tag)
        process.kill()
        process.wait()
        gate.set()
        port, _ = launch()
        other, _ = launch()
        status, body, _ = post(other, "pending", "two", True)
        self.assertEqual((status, json.loads(body)), (200, {"value": "pending"}))
        self.assertEqual(request(port, path + "/result")[1], body)
        self.assertEqual(request(port, first["Location"] + "/result")[0], 409)
        # An aborted earlier run can leave jobs in the same database.
        lost = [row for row in self.logged("job_uncertain") if row["caller"].endswith(tag)]
        self.assertEqual([row["request_id"] for row in lost], [first["x-svincolo-job-id"]])
        self.assertEqual((lost[0]["caller"], lost[0]["upstream"]), ("alice" + tag, "mock" + tag))
        with concurrent.futures.ThreadPoolExecutor(8) as pool:
            results = list(pool.map(lambda p: post(p, "race", "race", True),
                                    [port, other] * 4))
        self.assertTrue(all(r[0] == 200 for r in results))
        status, _, headers = post(port, "throttle", "retry", True)
        self.assertEqual(status, 200)
        job = headers["x-svincolo-job-id"]
        # The two replicas may drain their output queues in either order.
        for _ in range(100):
            attempt_ids = []
            for line in (root / "events").read_bytes().splitlines(keepends=True):
                if not line.endswith(b"\n") or b'"native_usage"' not in line:
                    continue
                request_id = json.loads(line)["request_id"]
                if request_id.startswith(job):
                    attempt_ids.append(request_id)
            if len(attempt_ids) >= 2:
                break
            time.sleep(.02)
        self.assertCountEqual(attempt_ids, [job, job + "-2"])
        for kind in ["destination", "response_end"]:
            self.assertCountEqual([row["dispatch_id"] for row in self.logged(kind, job)], attempt_ids)
        retry, = self.logged("job_retry", job)
        self.assertEqual((retry["attempts"], retry["status"], retry["delay_s"]), (1, 429, 1))
        self.assertEqual(calls, ["hold", "pending", "race", "throttle", "throttle"])
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
        self.addCleanup(conn.close)
        conn.request("POST", "/v1/chat/completions",
                     json.dumps({"model": "test", "input": "stream"}),
                     {"Authorization": "Bearer alice" + tag, "Content-Type": "application/json"})
        res = conn.getresponse()
        self.assertEqual(res.status, 200)
        self.assertEqual(res.readline(), b"data: start\n")
        streamed.set()
        self.assertEqual(res.read(), b"\ndata: [DONE]\n\n")
        stream_path = "/v1/jobs/" + res.headers["x-svincolo-job-id"] + "/result"
        self.assertEqual(request(other, stream_path)[1], b"data: start\n\ndata: [DONE]\n\n")
        self.assertIn("svincolo_durable_mean_wait_seconds", (root / "metrics").read_text())

        # Waiting readers are woken by the worker. Missing a wake costs a second.
        begin = time.monotonic()
        for index in range(10):
            self.assertEqual(post(port, f"wake-{index}", f"wake-{index}", True)[0], 200)
        self.assertLess(time.monotonic() - begin, 8)

        def chat(code, actor="alice", **headers):
            calls.clear()
            body = json.dumps({"model":"low", "messages":[{"role":"user","content":str(code)}]})
            return request(port, "/v1/chat/completions", body, actor, **headers)

        self.assertEqual(chat(503, "bob")[0], 200)
        self.assertEqual(calls, ["low", "reserve"])
        self.assertEqual(request(port, "/v1/chat/completions",
            json.dumps({"model":"reserve","messages":[{"role":"user","content":"200"}]}))[0], 403)
        self.assertEqual(chat(503, **{"X-Svincolo-No-Retry":"true"})[0], 503)
        self.assertEqual(calls, ["low"])
        self.assertEqual(chat(400)[0], 400)
        self.assertEqual(calls, ["low"])
        status, _, first = chat(200)
        self.assertEqual(status, 200)
        self.assertEqual(calls, ["low"])
        self.assertEqual(chat(503, **{"X-Svincolo-Expect-Route-Revision":first["x-svincolo-route-revision"]})[0],503)
        self.assertEqual(calls, ["low"])
        for code in (402, 503, 529, 429):
            key = {"Idempotency-Key":f"fallback-{code}"}
            status, body, result = chat(code, **key)
            self.assertEqual(status, 200, body)
            self.assertEqual(calls, ["low", "reserve"])
            self.assertEqual(result["x-svincolo-requested-route"], "low")
            self.assertEqual(result["x-svincolo-route"], "low")
            self.assertEqual(result["x-svincolo-upstream-model"], "reserve")
            self.assertEqual(result["x-svincolo-fallback"], "true")
            switch, = self.logged("job_fallback", result["x-svincolo-job-id"])
            self.assertEqual((switch["provider"], switch["fallback_provider"]),
                             ("mock" + tag, "backup" + tag))
            self.assertEqual(chat(code, **key)[1], body)
            self.assertEqual(calls, [])


class Policy(Gateway):
    """Retry, waiting and reporting rules against one scripted provider."""

    def setUp(self):
        super().setUp()
        self.calls = []
        self.script = {}
        self.barrier = None
        test = self

        class Mock(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                name = data.get("input", data["model"])
                test.calls.append(name)
                if name == "pieces":
                    return self.stream_pieces()
                if test.barrier:
                    test.barrier.wait(10)
                steps = test.script.get(name)
                status, delay, headers = steps.pop(0) if steps else (200, 0, {})
                time.sleep(delay)
                body = json.dumps({"id": "mock", "model": data["model"], "choices": [{"message": {
                    "role": "assistant", "content": name}, "finish_reason": "stop"}]}).encode()
                try:
                    self.send_response(status)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    for item in headers.items():
                        self.send_header(*item)
                    self.end_headers()
                    self.wfile.write(body)
                except OSError:
                    pass

            def stream_pieces(self):
                """Sends one piece, waits, then sends the rest as fast as it can."""
                self.protocol_version = "HTTP/1.1"
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Transfer-Encoding", "chunked")
                self.end_headers()
                for part in [test.pieces[:1], test.pieces[1:]]:
                    self.wfile.write(b"".join(b"%x\r\n%s\r\n" % (len(p), p) for p in part))
                    self.wfile.flush()
                    test.released.wait(10)
                self.wfile.write(b"0\r\n\r\n")

            def log_message(self, format, *args):
                pass

        self.mock = Mock
        self.provider = self.serve(0)

    def serve(self, port):
        class Server(http.server.ThreadingHTTPServer):
            request_queue_size = 32
        server = Server(("127.0.0.1", port), self.mock)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return server.server_port

    def config(self, upstream="", caller="", server="", port=None):
        blocks = [f'''version = 1
[server]
listen = "{{listen}}"
{server}''']
        for name, options in [("main", upstream), ("backup", "")]:
            blocks.append(f'''[[upstream]]
name = "{name}{self.tag}"
kind = "openai_compatible"
managed_profile = "prompt"
base_url = "http://127.0.0.1:{port or self.provider}/v1"
{options}''')
        for name, target, surface in [
                ("test", "main", "raw"), ("low", "main", "managed"), ("reserve", "backup", "managed")]:
            blocks.append(f'''[[route]]
name = "{name}"
upstream = "{target}{self.tag}"
locality = "local"
surfaces = {{ chat = "{surface}" }}''')
        for name in ["alice", "bob"]:
            blocks.append(f'''[[caller]]
name = "{name}{self.tag}"
key_file = "{name}"
{caller}''')
        return "\n".join(blocks)

    def post(self, port, name, actor="alice", **headers):
        return self.request(port, "/v1/chat/completions",
                            json.dumps({"model": "test", "input": name}), actor, **headers)

    def chat(self, port, **headers):
        return self.request(port, "/v1/chat/completions", json.dumps(
            {"model": "low", "messages": [{"role": "user", "content": "hello"}]}), **headers)

    def attempts(self, port, headers):
        return json.loads(self.request(port, "/v1/jobs/" + headers["x-svincolo-job-id"])[1])["attempts"]

    def code(self, response):
        return response[0], json.loads(response[1])["error"]["code"]

    def sql(self, query):
        return subprocess.run(
            ["psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-d", DATABASE, "-c", query],
            check=True, capture_output=True, text=True).stdout.strip()

    def trigger(self, event, action, table="sv_jobs"):
        """Runs action in every row change to stage a race or a fault."""
        name = "sv_test_" + uuid.uuid4().hex
        self.sql(f"""CREATE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN {action} RETURN coalesce(NEW,OLD); END $$;
            CREATE TRIGGER {name} BEFORE {event} ON {table} FOR EACH ROW EXECUTE FUNCTION {name}()""")
        remove = f"DROP FUNCTION IF EXISTS {name}() CASCADE"
        self.addCleanup(self.sql, remove)
        return remove

    def capacity(self):
        return self.sql(f"SELECT capacity FROM sv_limits WHERE upstream='main{self.tag}'")

    no_retry = {"x-svincolo-no-retry": "true"}

    def test_provider_overload_and_throttling(self):
        port, _ = self.launch(self.config("max_concurrent = 8"))
        self.script = {"overload": [(529, 0, {})], "busy": [(503, 0, {"Retry-After": "1"})],
                       "broken": [(503, 0, {})], "final": [(529, 0, {})]}
        for name in ["overload", "busy"]:
            status, _, headers = self.post(port, name)
            self.assertEqual((status, self.attempts(port, headers)), (200, 2))
        self.assertEqual(self.post(port, "broken")[0], 503)
        self.assertEqual(self.post(port, "final", **self.no_retry)[0], 529)
        self.assertEqual(self.calls, ["overload"] * 2 + ["busy"] * 2 + ["broken", "final"])
        self.assertEqual(self.capacity(), "8")

        # Eight calls in flight report one throttling event.
        time.sleep(1.1)
        self.script = {"throttle": [(429, 0, {})] * 9}
        self.barrier = threading.Barrier(8)
        with concurrent.futures.ThreadPoolExecutor(8) as pool:
            results = list(pool.map(lambda _: self.post(port, "throttle", **self.no_retry)[0], range(8)))
        self.assertEqual(results, [429] * 8)
        self.assertEqual(self.capacity(), "4")
        self.barrier = None
        time.sleep(1.1)
        self.assertEqual(self.post(port, "throttle", **self.no_retry)[0], 429)
        self.assertEqual(self.capacity(), "2")

    def test_unreachable_provider_is_retried(self):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            closed = sock.getsockname()[1]
        port, _ = self.launch(self.config(port=closed))
        self.assertEqual(self.code(self.post(port, "never", **self.no_retry)),
                         (502, "upstream_unreachable"))
        with concurrent.futures.ThreadPoolExecutor(1) as pool:
            pending = pool.submit(self.post, port, "restart")
            time.sleep(1.5)
            self.serve(closed)
            status, _, headers = pending.result()
        self.assertEqual(status, 200)
        self.assertGreater(self.attempts(port, headers), 1)

    def test_fallback_costs_the_caller_one_request(self):
        fallback = 'chat_fallbacks = { low = "reserve" }'
        charges = (f"SELECT count(*),count(actor) FROM sv_charges WHERE upstream LIKE '%{self.tag}'")
        config = self.config(caller="requests_per_minute = 1", server=fallback)
        port, process = self.launch(config)
        self.script = {"low": [(503, 0, {})]}
        begin = time.monotonic()
        status, _, headers = self.chat(port)
        self.assertEqual((status, headers["x-svincolo-fallback"]), (200, "true"))
        self.assertLess(time.monotonic() - begin, 5)
        self.assertEqual(self.sql(charges), "2|1")
        process.kill()
        self.sql("DELETE FROM sv_charges")

        # A spending cap stops the first attempt before it costs anything.
        now = int(time.time())
        (self.root / "limits.json").write_text(json.dumps(
            {"app": {}, "provider": {"main" + self.tag: {"period": "day", "hard": 1}}}))
        (self.root / "usage.json").write_text(json.dumps({"recorded_at": now, "periods": {"day": {
            "start": now - 60, "end": now + 3600, "app": {}, "provider": {"main" + self.tag: 1}}}}))
        port, process = self.launch(config, SVINCOLO_SPEND_DIR=str(self.root))
        status, _, headers = self.chat(port)
        self.assertEqual((status, headers["x-svincolo-fallback"]), (200, "true"))
        self.assertEqual(self.attempts(port, headers), 1)
        self.assertEqual(self.sql(charges), "1|1")
        process.kill()

        # A job that starts on the alternate keeps its retries. A switched one
        # has used its second chance.
        port, process = self.launch(self.config("disabled = true", server=fallback))
        self.script = {"reserve": [(429, 0, {})]}
        self.calls.clear()
        status, _, headers = self.chat(port)
        self.assertEqual((status, self.attempts(port, headers)), (200, 2))
        self.assertEqual(self.calls, ["reserve"] * 2)
        process.kill()
        port, _ = self.launch(self.config(server=fallback))
        self.script = {"low": [(503, 0, {})], "reserve": [(429, 0, {})]}
        self.calls.clear()
        self.assertEqual(self.chat(port)[0], 429)
        self.assertEqual(self.calls, ["low", "reserve"])

    def test_local_limits_only_delay_jobs(self):
        port, _ = self.launch(self.config("requests_per_minute = 60\nburst = 1"))
        with concurrent.futures.ThreadPoolExecutor(10) as pool:
            results = list(pool.map(lambda i: self.post(port, f"bulk-{i}"), range(10)))
        self.assertEqual([r[0] for r in results], [200] * 10)
        self.assertEqual({self.attempts(port, r[2]) for r in results}, {1})
        jobs = {r[2]["x-svincolo-job-id"] for r in results}

        def recorded():
            rows = [json.loads(line) for line in (self.root / "events").read_text().splitlines()
                    if '"native_usage"' in line]
            return len(rows) == 10 and rows
        self.assertEqual({row["request_id"] for row in self.eventually(recorded)}, jobs)

    def test_refusals_name_their_cause(self):
        port, _ = self.launch(self.config("max_concurrent = 1\nqueue_limit = 3",
                                          "durable_queue_limit = 2"))
        for headers, param, text in [
                ({"Idempotency-Key": "x" * 300}, "Idempotency-Key", "1 to 256 bytes"),
                ({"x-svincolo-max-wait-ms": "0"}, "x-svincolo-max-wait-ms", "must be positive")]:
            status, body, _ = self.post(port, "invalid", **headers)
            error = json.loads(body)["error"]
            self.assertEqual((status, error["code"], error["param"]), (400, "invalid_job", param))
            self.assertIn(text, error["message"])

        # The deadline passes between the claim and the send.
        slow = self.trigger("UPDATE", "IF NEW.state='running' THEN PERFORM pg_sleep(.6); END IF;")
        late = self.post(port, "late", **{"x-svincolo-max-wait-ms": "300"})
        self.assertEqual(self.code(late), (429, "queue_timeout"))
        self.assertNotIn("late", self.calls)
        self.sql(slow)

        self.script = {"hold": [(200, 3, {})]}
        background = {"Prefer": "respond-async"}
        self.post(port, "hold", **background)
        self.eventually(lambda: "hold" in self.calls)
        for name, actor in [("a", "alice"), ("b", "alice"), ("c", "alice"), ("d", "bob"), ("e", "bob")]:
            self.post(port, name, actor, **background)
        self.assertEqual(self.post(port, "f", "bob", **{"x-svincolo-max-wait-ms": "0"})[0], 400)
        refused = self.eventually(lambda: len(rows := [
            json.loads(line)["constraint"] for line in (self.root / "events").read_text().splitlines()
            if '"queue_full"' in line]) == 2 and rows)
        self.assertEqual(refused, ["caller_queue_slots", "queue_slots"])

        def gauges():
            """The shared gauges as a gateway that just started reports them."""
            path = self.root / uuid.uuid4().hex
            _, observer = self.launch(self.config(), SVINCOLO_METRICS_FILE=str(path))
            lines = self.eventually(lambda: path.exists() and path.read_text()).splitlines()
            observer.kill()
            return {line.split("{")[0].removeprefix("svincolo_durable_"): float(line.split()[-1])
                    for line in lines if line.startswith("svincolo_durable_") and "main" + self.tag in line}
        time.sleep(1.1)
        self.assertGreater(gauges()["oldest_queued_seconds"], 1)
        self.eventually(lambda: self.sql(
            f"SELECT count(*) FROM sv_jobs WHERE state='completed' AND upstream='main{self.tag}'") == "4", 10)
        idle = gauges()
        self.assertEqual((idle["completed"], idle["failed"], idle["oldest_queued_seconds"]), (4, 1, 0))
        self.assertNotIn("capacity", idle)

        # A pollable delay, then a pause that outlasts every deadline.
        self.script = {"later": [(429, 0, {"Retry-After": "20"})]}
        location = self.post(port, "later", **background)[2]["Location"]
        self.eventually(lambda: "later" in self.calls)
        delay = self.eventually(lambda: int(
            self.request(port, location)[2]["Retry-After"]) > 1 and self.request(port, location))
        self.assertIn(int(delay[2]["Retry-After"]), range(15, 21))
        paused = gauges()
        self.assertGreater(paused["cooldown_seconds"], 10)
        self.assertEqual(paused["capacity"], 1)
        begin = time.monotonic()
        refused = self.post(port, "impossible", "bob", **{"x-svincolo-max-wait-ms": "5000"})
        self.assertEqual(self.code(refused), (429, "upstream_cooldown"))
        self.assertIn(int(refused[2]["Retry-After"]), range(10, 21))
        self.assertLess(time.monotonic() - begin, 1)

    def test_long_streams_complete_and_start_at_once(self):
        self.pieces = [f"data: {n}\n\n".encode() for n in range(70_000)]
        self.released = threading.Event()
        whole = b"".join(self.pieces)
        port, _ = self.launch(self.config())
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
        self.addCleanup(conn.close)
        conn.request("POST", "/v1/chat/completions", json.dumps({"model": "test", "input": "pieces"}),
                     {"Authorization": "Bearer alice" + self.tag, "Content-Type": "application/json"})
        response = conn.getresponse()
        self.assertEqual(response.readline(), b"data: 0\n")
        self.released.set()
        self.assertEqual(b"data: 0\n" + response.read(), whole)
        job = response.headers["x-svincolo-job-id"]
        self.assertEqual(self.sql(f"SELECT state FROM sv_jobs WHERE id='{job}'"), "completed")
        self.assertEqual(self.request(port, f"/v1/jobs/{job}/result")[1], whole)

        # The previous release stored a row per piece, and also empty or large ones.
        old = "old-" + self.tag
        columns = "actor,fingerprint,upstream,model,deadline,promote,concurrency,actor_cap,tokens,status,headers"
        self.sql(f"""INSERT INTO sv_jobs(id,state,finished,{columns})
            SELECT '{old}','completed',now(),{columns} FROM sv_jobs WHERE id='{job}';
            INSERT INTO sv_chunks SELECT '{old}',n,CASE WHEN n BETWEEN 1000 AND 1300 THEN ''::bytea
             WHEN n<10 THEN convert_to(repeat(n::text,300000),'UTF8') ELSE convert_to(n||',','UTF8') END
             FROM generate_series(0,2000) n""")
        expected = b"".join(b"" if 1000 <= n <= 1300 else b"%d" % n * 300_000 if n < 10 else b"%d," % n
                            for n in range(2001))
        self.assertEqual(self.request(port, f"/v1/jobs/{old}/result")[1], expected)

    def test_slow_databases_store_fewer_rows(self):
        self.pieces = [f"data: {n}\n\n".encode() for n in range(500)]
        self.released = threading.Event()
        self.released.set()
        port, _ = self.launch(self.config())
        self.trigger("INSERT", "PERFORM pg_sleep(0.04);", "sv_chunks")
        status, body, headers = self.post(port, "pieces")
        self.assertEqual((status, body), (200, b"".join(self.pieces)))
        rows = self.sql(f"SELECT count(*) FROM sv_chunks WHERE job='{headers['x-svincolo-job-id']}'")
        self.assertLess(int(rows), 50)

    def test_idle_workers_rarely_ask_and_miss_nothing(self):
        config = self.config("requests_per_minute = 1")
        port, process = self.launch(config)
        self.assertEqual(self.post(port, "first")[0], 200)

        def transactions():
            return int(self.sql("SELECT xact_commit FROM pg_stat_database WHERE datname=current_database()"))
        time.sleep(1.5)  # Sessions report their counts with a delay.
        begin = transactions()
        time.sleep(4)
        self.assertLess(transactions() - begin, 45)

        # The shared rate window moves on without any announcement. A new
        # process has not spent its own allowance.
        process.kill()
        port, _ = self.launch(config)
        self.sql(f"""UPDATE sv_charges SET at=clock_timestamp()-interval '57.6 seconds'
            WHERE upstream='main{self.tag}'""")
        begin = time.monotonic()
        self.assertEqual(self.post(port, "second")[0], 200)
        self.assertTrue(2 < time.monotonic() - begin < 3)

        # Another replica queues a job without any announcement here.
        self.sql(f"DELETE FROM sv_charges WHERE upstream='main{self.tag}'")
        first = self.sql(f"SELECT id FROM sv_jobs WHERE upstream='main{self.tag}' LIMIT 1")
        columns = "actor,fingerprint,upstream,model,promote,concurrency,actor_cap,tokens"
        self.sql(f"""INSERT INTO sv_jobs(id,deadline,request,payload,{columns}) SELECT 'foreign-{self.tag}',
            now()+interval '1 minute','{{}}','',{columns} FROM sv_jobs WHERE id='{first}'""")
        begin = time.monotonic()
        self.eventually(lambda: self.sql(
            f"SELECT started IS NOT NULL FROM sv_jobs WHERE id='foreign-{self.tag}'") == "t")
        self.assertLess(time.monotonic() - begin, 1.5)

    def test_unsendable_managed_requests_never_queue(self):
        port, _ = self.launch(self.config("max_concurrent = 1"))
        self.script = {"hold": [(200, 3, {})]}
        background = {"Prefer": "respond-async"}
        self.post(port, "hold", **background)
        self.eventually(lambda: "hold" in self.calls)
        jobs = f"SELECT count(*) FROM sv_jobs WHERE upstream='main{self.tag}'"
        messages = [{"role": "user", "content": "hello"}]
        begin = time.monotonic()
        for fields, headers, expected in [
                ({"tools": []}, {}, (404, "capability_unavailable")),
                ({"tools": []}, background, (404, "capability_unavailable")),
                ({"max_tokens": 0}, background, (415, "unsupported_content")),
                ({}, {"x-svincolo-no-retry": "maybe"}, (415, "unsupported_content"))]:
            body = json.dumps({"model": "low", "messages": messages, **fields})
            self.assertEqual(self.code(self.request(port, "/v1/chat/completions", body, **headers)), expected)
        self.assertLess(time.monotonic() - begin, 1)
        self.assertEqual(self.sql(jobs), "1")

    def test_drain_releases_callers_of_queued_jobs(self):
        port, process = self.launch(self.config("max_concurrent = 1"))
        self.script = {"hold": [(200, 3, {})]}
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            running = pool.submit(self.post, port, "hold")
            self.eventually(lambda: "hold" in self.calls)
            queued = pool.submit(self.post, port, "queued")
            self.eventually(lambda: self.sql(
                f"SELECT count(*) FROM sv_jobs WHERE state='queued' AND upstream='main{self.tag}'") == "1")
            begin = time.monotonic()
            process.send_signal(signal.SIGTERM)
            refused = queued.result()
            self.assertLess(time.monotonic() - begin, 1)
            self.assertEqual(self.code(refused), (503, "draining"))
            self.assertEqual(running.result()[0], 200)
        self.assertEqual(process.wait(5), 0)
        port, _ = self.launch(self.config("max_concurrent = 1"))
        path = "/v1/jobs/" + refused[2]["x-svincolo-job-id"]
        self.eventually(lambda: json.loads(self.request(port, path)[1])["state"] == "completed")

    def test_jobs_cut_at_shutdown_keep_their_usage_record(self):
        port, process = self.launch(self.config(server="drain_delay_s = 0\ngrace_s = 1"), SVINCOLO_BUFFER_LOGS="1")
        self.script = {name: [(200, 6, {})] for name in ["one", "two"]}
        for name in self.script:
            self.post(port, name, **{"Prefer": "respond-async"})
        self.eventually(lambda: len(self.calls) == 2)
        process.send_signal(signal.SIGTERM)
        self.assertEqual(process.wait(4), 0)
        self.assertIn('"trigger":"grace_expired"', self.errors())
        self.assertEqual([row["attempts"] for row in self.logged("native_usage")], [1, 1])

    def test_jobs_without_a_task_release_their_slot(self):
        port, _ = self.launch(self.config("max_concurrent = 1"))
        first = self.post(port, "first")[2]["x-svincolo-job-id"]
        self.eventually(lambda: self.sql(f"SELECT state FROM sv_jobs WHERE id='{first}'") == "completed")
        orphan = f"orphan-{self.tag}"
        columns = "actor,fingerprint,upstream,model,deadline,promote,concurrency,actor_cap,tokens,worker,session_start"
        self.sql(f"""INSERT INTO sv_jobs(id,state,sent,{columns})
            SELECT '{orphan}','running',true,{columns} FROM sv_jobs WHERE id='{first}'""")
        self.assertEqual(self.post(port, "next")[0], 200)
        self.assertEqual(self.sql(f"SELECT state FROM sv_jobs WHERE id='{orphan}'"), "uncertain")
        self.assertEqual(len(self.logged("job_uncertain", orphan)), 1)

        # A call that cannot record its answer ends as uncertain too.
        broken = self.trigger("UPDATE", "IF NEW.status IS NOT NULL AND NEW.state='running' "
                              "THEN RAISE EXCEPTION 'blocked'; END IF;")
        result = self.post(port, "lost")
        self.assertEqual(self.code(result), (409, "outcome_unknown"))
        self.sql(broken)
        self.assertEqual(self.post(port, "after")[0], 200)

    def test_timeouts_and_mapping_changes_keep_the_recorded_answer(self):
        port, process = self.launch(self.config("request_timeout_ms = 200"))
        self.script = {"slow": [(200, .6, {})] * 10}
        for _ in range(10):
            result = self.post(port, "slow")
            self.assertEqual(self.code(result), (504, "upstream_timeout"))
            self.assertEqual(result[2]["x-svincolo-provider-reached"], "unknown")
            path = "/v1/jobs/" + result[2]["x-svincolo-job-id"]
            self.eventually(lambda: json.loads(self.request(port, path)[1])["state"] == "uncertain")
            self.assertEqual(self.request(port, path + "/result")[:2], result[:2])

        key = {"Idempotency-Key": "mapping"}
        original = self.chat(port, **key)
        self.assertEqual(original[0], 200)
        process.kill()
        port, _ = self.launch(self.config(server='chat_fallbacks = { low = "reserve" }'))
        self.calls.clear()
        replay = self.chat(port, **key)
        self.assertEqual((replay[1], self.calls), (original[1], []))

    def test_retention_and_lasting_faults(self):
        port, process = self.launch(self.config())
        process.kill()
        blocked = self.trigger("DELETE", "RAISE EXCEPTION 'blocked';")
        columns = "id,actor,fingerprint,upstream,model,deadline,promote,concurrency,actor_cap,tokens,state,finished"
        self.sql(f"""INSERT INTO sv_jobs({columns}) SELECT '{self.tag}-'||n,'old','','old','test',now(),now(),1,1,0,
            'completed',now()-interval '2 days' FROM generate_series(1,120) n;
            INSERT INTO sv_chunks SELECT '{self.tag}-'||n,0,'x' FROM generate_series(1,120) n;
            INSERT INTO sv_jobs({columns}) VALUES('{self.tag}-late','old','','old','test',now(),now(),1,1,0,
            'queued',NULL)""")
        port, process = self.launch(self.config())
        self.eventually(lambda: self.sql(
            f"SELECT state FROM sv_jobs WHERE id='{self.tag}-late'") == "expired")
        remaining = f"SELECT count(*) FROM sv_jobs WHERE id LIKE '{self.tag}-%'"
        self.assertEqual(self.sql(remaining), "121")
        self.assertIn("svincolo: durable retention failed (SQLSTATE P0001)", self.errors())
        process.kill()
        self.sql(blocked)
        port, process = self.launch(self.config())
        self.eventually(lambda: self.sql(remaining) == "1")

        self.addCleanup(self.sql, "ALTER TABLE IF EXISTS sv_limits_off RENAME TO sv_limits")
        self.sql("ALTER TABLE sv_limits RENAME TO sv_limits_off")
        time.sleep(3)
        self.assertEqual(self.errors().count("durable claim"), 1)
        self.assertIn("svincolo: durable claim failed (SQLSTATE 42P01)", self.errors())
        self.sql("ALTER TABLE sv_limits_off RENAME TO sv_limits")
        self.assertEqual(self.post(port, "after")[0], 200)
        self.assertRegex(self.errors(), "durable claim recovered after [3-9] failures")

    def test_lost_sessions_are_explained(self):
        config = self.root / "startup"
        config.write_text(self.config().replace("{listen}", "127.0.0.1:0"))
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            closed = sock.getsockname()[1]
        role = "sv_test_" + self.tag
        self.sql(f"CREATE ROLE {role} LOGIN")
        self.addCleanup(self.sql, f"DROP ROLE {role}")
        for url, expected in [
                (f"host=127.0.0.1 port={closed} user=someone password=hidden", "connection refused"),
                (f"{DATABASE} user=missing{self.tag}", "SQLSTATE 28000"),
                (f"{DATABASE} user={role}", "schema setup failed (SQLSTATE 42501)"),
                ("host=127.0.0.1 secret=hidden", "invalid connection string")]:
            result = subprocess.run(command(config), capture_output=True, text=True, timeout=10,
                                    env=dict(os.environ, SVINCOLO_DATABASE_URL=url))
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(expected, result.stderr)
            self.assertNotIn("hidden", result.stderr)

        # A server that accepts connections and never answers.
        with socket.create_server(("127.0.0.1", 0)) as silent:
            url = f"host=127.0.0.1 port={silent.getsockname()[1]} user=someone"
            for stop in [True, False]:
                begin = time.monotonic()
                process = subprocess.Popen(command(config), stderr=subprocess.PIPE, text=True,
                                           env=dict(os.environ, SVINCOLO_DATABASE_URL=url))
                self.addCleanup(process.kill)
                with silent.accept()[0]:
                    if stop:
                        process.terminate()
                    errors = process.communicate(timeout=15)[1]
                elapsed = time.monotonic() - begin
                self.assertEqual(process.returncode == 0, stop, errors)
                self.assertIn("stopped before" if stop else "did not answer within 10 seconds", errors)
                self.assertTrue(elapsed < 5 if stop else 9 < elapsed < 12, elapsed)

        def session(port):
            job = self.post(port, "session")[2]["x-svincolo-job-id"]
            return int(self.sql(f"SELECT worker FROM sv_jobs WHERE id='{job}'"))
        port, process = self.launch(self.config())
        self.sql(f"SELECT pg_terminate_backend({session(port)})")
        self.assertNotEqual(process.wait(5), 0)
        self.assertIn("svincolo: durable session failed (SQLSTATE 57P01)", self.errors())

        # A server that stops answering without closing the connection.
        port, process = self.launch(self.config())
        backend = session(port)
        os.kill(backend, signal.SIGSTOP)
        self.addCleanup(os.kill, backend, signal.SIGCONT)
        begin = time.monotonic()
        self.eventually(lambda: self.request(port, "/readyz")[0] == 503, 15)
        self.assertGreater(time.monotonic() - begin, 5)
        self.assertNotEqual(process.wait(15), 0)
        self.assertIn("durable database stopped answering", self.errors())
