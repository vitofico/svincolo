"""Integration test. Use a disposable PostgreSQL database exclusively for this run."""
import concurrent.futures
import http.client
import http.server
import json
import os
import pathlib
import socket
import subprocess
import tempfile
import threading
import time
import unittest
import uuid


@unittest.skipUnless(os.environ.get("SVINCOLO_TEST_DATABASE_URL"), "requires disposable PostgreSQL")
class Durable(unittest.TestCase):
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
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = pathlib.Path(tmp.name)
        tag = uuid.uuid4().hex
        for caller in ["alice", "bob"]:
            (root / caller).write_text(caller + tag)

        def request(port, path, body=None, actor="alice", **headers):
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=12)
            try:
                conn.request("GET" if body is None else "POST", path, body, {
                    "Authorization": "Bearer " + actor + tag,
                    "Content-Type": "application/json", **headers})
                res = conn.getresponse()
                return res.status, res.read(), res.headers
            finally:
                conn.close()

        def launch():
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
                port = sock.getsockname()[1]
            path = root / str(port)
            path.write_text(f'''version = 1
[server]
chat_fallbacks = {{ low = "reserve" }}
listen = "127.0.0.1:{port}"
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
            output = (root / "events").open("ab")
            self.addCleanup(output.close)
            process = subprocess.Popen(
                ["target/debug/svincolo", "serve", "--config", str(path)],
                stdout=output, env=dict(os.environ, SVINCOLO_DATABASE_URL=os.environ["SVINCOLO_TEST_DATABASE_URL"],
                         SVINCOLO_METRICS_FILE=str(root / "metrics")))
            self.addCleanup(process.wait)
            self.addCleanup(process.kill)
            for _ in range(100):
                self.assertIsNone(process.poll())
                try:
                    if request(port, "/readyz")[0] == 200:
                        return port, process
                except ConnectionError:
                    pass
                time.sleep(.05)
            self.fail("gateway did not start")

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
        self.assertEqual(request(port, path, actor="bob")[0], 404)
        self.assertEqual(post(port, "changed", "two")[0], 409)
        self.assertEqual(post(port, "pending", "two")[2]["Location"], path)
        self.assertEqual(post(port, "overflow", "extra")[0], 429)
        self.assertEqual(post(port, "x" * 45000, "oversize", actor="bob")[0], 429)
        self.assertEqual(post(port, "expire", "short", True, actor="bob",
                              **{"x-svincolo-max-wait-ms": "50"})[0], 429)
        process.kill()
        process.wait()
        gate.set()
        port, _ = launch()
        other, _ = launch()
        status, body, _ = post(other, "pending", "two", True)
        self.assertEqual((status, json.loads(body)), (200, {"value": "pending"}))
        self.assertEqual(request(port, path + "/result")[1], body)
        self.assertEqual(request(port, first["Location"] + "/result")[0], 409)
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
            self.assertEqual(chat(code, **key)[1], body)
            self.assertEqual(calls, [])
