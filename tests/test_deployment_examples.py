"""Smoke examples against local infrastructure. No external provider is contacted."""
import contextlib
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import runpy
import select
import shutil
import signal
import socket
import subprocess
import tempfile
import threading
import time
import unittest

ROOT = Path(__file__).resolve().parents[1]
K8S = ROOT / "deploy/k8s"
CONFIG = (K8S / "svincolo.toml").read_text()
MANIFEST = (K8S / "canary.yaml").read_text()
CHECK = runpy.run_path(str(ROOT / "scripts/check-canary.py"))["check"]
BINARY = Path(os.environ.get("SVINCOLO_TEST_BIN", ROOT / "target/debug/svincolo")).resolve()


def local_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=8)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


class Stream(BaseHTTPRequestHandler):
    finished = threading.Event()
    release = threading.Event()

    def log_message(self, format, *args):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        assert body["model"] == "llama3.2:3b"
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        self.wfile.write(b"data: start\n\n")
        self.wfile.flush()
        # A disconnected proxy closes the provider socket before the second event.
        deadline = time.monotonic() + 10
        while not self.release.is_set() and time.monotonic() < deadline:
            if select.select([self.connection], [], [], 0.05)[0]:
                if self.connection.recv(1) == b"":
                    self.finished.set()
                    return
        self.wfile.write(b"data: [DONE]\n\n")


class DeploymentExamples(unittest.TestCase):
    @unittest.skipUnless(BINARY.is_file() or os.environ.get("SVINCOLO_TEST_IMAGE"), "Gateway required")
    def test_first_container(self):
        # Use the exact first-run TOML, changing only the two socket addresses.
        image = os.environ.get("SVINCOLO_TEST_IMAGE")
        example = (ROOT / "docs/operations.md").read_text().split("<<'TOML'\n", 1)[1].split("\nTOML\n", 1)[0]
        fixture = runpy.run_path(str(ROOT / "scripts/mock-clients.py"))
        with tempfile.TemporaryDirectory() as tmp, fixture["Mock"](0) as mock:
            worker = threading.Thread(target=mock.serve_forever, kwargs={"poll_interval": .025}, daemon=True)
            worker.start()
            self.addCleanup(mock.shutdown)
            port = local_port()
            config = example.replace("0.0.0.0:8080", f"127.0.0.1:{port}").replace(
                "host.docker.internal:11434", f"127.0.0.1:{mock.server_port}")
            folder = Path(tmp)
            folder.chmod(0o755)
            settings = folder / "svincolo.toml"
            settings.write_text(config)
            (folder / "demo.key").write_text("synthetic-only\n")
            for path in folder.iterdir():
                path.chmod(0o644)
            if image:
                # The native Linux image job shares only loopback endpoints with the fixture.
                container = subprocess.check_output(
                    ["docker", "run", "-d", "--read-only", "--network", "host", "--cap-drop", "ALL",
                     "--stop-timeout", "10", "-v", f"{tmp}:/config:ro", image, "serve", "--config",
                     "/config/svincolo.toml"], text=True).strip()
                self.addCleanup(subprocess.run, ["docker", "rm", "-f", container], check=True)
            else:
                process = subprocess.Popen([str(BINARY), "serve", "--config", str(settings)], env={},
                                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                self.addCleanup(stop, process)
            with contextlib.closing(http.client.HTTPConnection("127.0.0.1", port, timeout=5)) as conn:
                headers = {"Authorization": "Bearer synthetic-only", "Content-Type": "application/json"}
                deadline = time.monotonic() + 10
                while True:
                    try:
                        conn.connect()
                        break
                    except ConnectionRefusedError:
                        self.assertLess(time.monotonic(), deadline)
                        time.sleep(0.05)
                conn.request("GET", "/v1/models", headers=headers)
                self.assertEqual([row["id"] for row in json.load(conn.getresponse())["data"]], ["low"])
                conn.request("POST", "/v1/chat/completions",
                             '{"model":"low","messages":[{"role":"user","content":"Hello"}]}', headers)
                self.assertEqual(json.load(conn.getresponse())["model"], "llama3.2:3b")
            if image:
                subprocess.run(["docker", "stop", container], check=True, timeout=15)
                code = subprocess.check_output(["docker", "inspect", "-f", "{{.State.ExitCode}}", container])
                self.assertEqual(code.strip(), b"0")
            else:
                process.terminate()
                self.assertEqual(process.wait(timeout=10), 0)

    def test_canary_budget_checks(self):
        CHECK(CONFIG, MANIFEST)
        for setting, oversize in (("30", "300"), ("33554432", "134217728"), ("max_in_flight = 8", "max_in_flight = 9")):
            with self.assertRaises(ValueError):
                CHECK(CONFIG.replace(setting, oversize), MANIFEST)

    def test_documented_usage_examples_decode(self):
        import re
        report = runpy.run_path(str(ROOT / "scripts/cost-report.py"))
        samples = []
        for block in re.findall(r"```json\n(.*?)\n```", (ROOT / "docs/cost-report.md").read_text(), re.S):
            event = json.loads(block)
            if "request_id" in event:
                samples.append(event)
        self.assertTrue(any(event.get("surface") == "images" and event["known_attempts"] == 1 for event in samples))
        self.assertTrue(any(event.get("surface") == "images" and event["known_attempts"] == 0 for event in samples))
        groups, _, _ = report["summarize"]([[json.dumps(event) for event in samples]], None, {})
        self.assertEqual(sum(row.requests for row in groups.values()), len(samples))

    def start_gateway(self, config=CONFIG):
        Stream.release.clear()
        Stream.finished.clear()
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder = Path(tmp.name)
        mock = ThreadingHTTPServer(("127.0.0.1", 0), Stream)
        self.addCleanup(mock.server_close)
        self.addCleanup(mock.shutdown)
        threading.Thread(target=mock.serve_forever, kwargs={"poll_interval": .025}, daemon=True).start()
        (self.folder / "canary.key").write_text("sample-only\n")
        settings = self.folder / "svincolo.toml"
        settings.write_text(config.replace("0.0.0.0:8080", "127.0.0.1:0")
                            .replace("ollama.svincolo.svc.cluster.local:11434", f"127.0.0.1:{mock.server_port}")
                            .replace("max_concurrent = 4", "max_concurrent = 1"))
        process = subprocess.Popen([str(BINARY), "serve", "--config", str(settings)], env={},
                                   stderr=subprocess.PIPE, stdout=subprocess.DEVNULL, text=True)
        assert process.stderr is not None
        self.addCleanup(process.stderr.close)
        self.addCleanup(stop, process)
        self.addCleanup(Stream.release.set)
        self.assertTrue(select.select([process.stderr], [], [], 8)[0])
        line = process.stderr.readline()
        self.assertIn("listening on 127.0.0.1:", line)
        self.port = int(line.rsplit(":", 1)[1])
        return process

    def chat(self):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        self.addCleanup(conn.close)
        conn.request("POST", "/v1/chat/completions", '{"model":"low","messages":[],"stream":true}',
                     {"Content-Type": "application/json", "Authorization": "Bearer sample-only"})
        response = conn.getresponse()
        self.addCleanup(response.close)
        self.assertEqual(response.status, 200)
        self.assertEqual(response.readline(), b"data: start\n")
        return conn, response

    @unittest.skipUnless(BINARY.is_file(), "Build the gateway or set SVINCOLO_TEST_BIN")
    def test_canary_drains_stream(self):
        gateway = self.start_gateway()
        _, reply = self.chat()
        began = time.monotonic()
        gateway.send_signal(signal.SIGTERM)
        Stream.release.set()
        self.assertTrue(reply.read().endswith(b"data: [DONE]\n\n"))
        self.assertEqual(gateway.wait(timeout=39), 0)
        self.assertLess(time.monotonic() - began, 40)

    @unittest.skipUnless(BINARY.is_file() and shutil.which("nginx"), "Local nginx and gateway required")
    def test_nginx_stream_abort(self):
        # Only the canary drain test needs the deployment shutdown delay.
        self.start_gateway(CONFIG.replace("drain_delay_s = 5", "drain_delay_s = 0"))
        port = local_port()
        template = (ROOT / "deploy/nginx/svincolo.conf").read_text()
        server = template.replace("127.0.0.1:8080", f"127.0.0.1:{self.port}").replace(
            "127.0.0.1:18080", f"127.0.0.1:{port}")
        (self.folder / "logs").mkdir()
        dirs = "".join(f"{part}_temp_path {part};\n" for part in ("client_body", "proxy", "fastcgi", "uwsgi", "scgi"))
        conf = self.folder / "nginx.conf"
        conf.write_text("daemon off; pid gateway.pid; error_log stderr; events {} http {\n" + dirs + server + "}\n")
        proxy = subprocess.Popen(["nginx", "-p", str(self.folder), "-c", str(conf)])
        self.addCleanup(stop, proxy)
        deadline = time.monotonic() + 5
        while True:
            try:
                with contextlib.closing(socket.create_connection(("127.0.0.1", port), timeout=1)):
                    break
            except OSError:
                self.assertIsNone(proxy.poll())
                self.assertLess(time.monotonic(), deadline)
                time.sleep(0.01)
        self.port = port
        conn, reply = self.chat()
        reply.close()
        conn.close()
        self.assertTrue(Stream.finished.wait(3))
        Stream.release.set()
        _, next_reply = self.chat()
        self.assertTrue(next_reply.read().endswith(b"data: [DONE]\n\n"))


if __name__ == "__main__":
    unittest.main()
