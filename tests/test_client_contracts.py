"""Client-shaped contracts against the compiled router and the shared loopback fixture."""
import base64
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import runpy
import shutil
import signal
import subprocess
import tempfile
import threading
import time
import tomllib
import unittest


ROOT = Path(__file__).resolve().parents[1]
APP_EXAMPLE = ROOT / "deploy/examples/four-apps"
BINARY = Path(os.environ.get("SVINCOLO_TEST_BIN", ROOT / "target/debug/svincolo")).resolve()
SPEC = json.loads((ROOT / "docs/tools-openapi.json").read_text())
MOCK = runpy.run_path(str(ROOT / "scripts/mock-clients.py"))
CHAT = "/v1/chat/completions"
IMAGE = "/v1/images/generations"
EMBED = "/v1/embeddings"
LOCAL = {"x-svincolo-require-locality": "local"}
TEXT = [{"role": "user", "content": "synthetic input"}]


def fixture_config(port):
    """Extend the four-app example with the provider-specific variants used below."""
    text = (APP_EXAMPLE / "svincolo.toml").read_text()
    text = text.replace("127.0.0.1:8080", "127.0.0.1:0").replace("local_only = true", "local_only = false")
    text = text.replace('["writing", "cover", "legacy"]', '["writing", "cover", "legacy", "strict"]')
    text = text.replace('["writing", "search", "voice"]', '["writing", "search", "voice", "dual", "remote"]')
    text = text.replace('["vision"]', '["vision", "strict"]')
    text = text.replace('["agent", "search", "cover"]', '["agent", "search", "cover", "strict", "remote"]')
    for kind in ("anthropic", "openai"):
        text += f"""
[[upstream]]
name = "{kind}"
kind = "{kind}"
base_url = "http://127.0.0.1:11435/{kind}/v1"
key_file = "synthetic.key"
allow_plain_http = true
"""
    text += """
[[route]]
name = "dual"
upstream = "anthropic"
upstream_model = "dual-v1"
locality = "local"
surfaces = { chat = "managed", messages = "raw" }

[[route]]
name = "strict"
upstream = "openai"
upstream_model = "strict-v1"
locality = "local"
surfaces = { chat = "managed" }

[[route]]
name = "remote"
upstream = "openai"
upstream_model = "remote-v1"
locality = "cloud"
surfaces = { embeddings = "raw" }
"""
    text = text.replace("127.0.0.1:11435", f"127.0.0.1:{port}")
    cfg = tomllib.loads(text)
    if cfg["server"]["listen"] != "127.0.0.1:0" or any(
        not u["base_url"].startswith(f"http://127.0.0.1:{port}/") for u in cfg["upstream"]
    ):
        raise ValueError("the contract suite requires an isolated loopback fixture")
    return text


def image_bytes(body):
    return base64.b64decode(body["data"][0]["b64_json"], validate=True)


def accapo_roles(rows):
    roles = {}
    for row in rows:
        surfaces = row["surfaces"]
        if any(surfaces.get(s) == "raw" for s in ("responses", "chat", "messages")):
            roles["agent"] = row["id"]
        if surfaces.get("images") == "raw":
            roles["image"] = row["id"]
        if row["locality"] == "local" and surfaces.get("embeddings") == "raw":
            roles["embed"] = row["id"]
    return roles


class OpenApiContract(unittest.TestCase):
    def test_all_refs_resolve_and_operations_are_unique(self):
        def visit(item):
            if isinstance(item, list):
                for part in item:
                    visit(part)
            if isinstance(item, dict):
                if "$ref" in item:
                    current = SPEC
                    for segment in item["$ref"].removeprefix("#/").split("/"):
                        current = current[segment]
                for part in item.values():
                    visit(part)
        visit(SPEC)
        ids = [op["operationId"] for path in SPEC["paths"].values() for op in path.values()]
        self.assertEqual(len(ids), len(set(ids)))


@unittest.skipUnless(BINARY.is_file(), "build the gateway or set SVINCOLO_TEST_BIN to run loopback clients")
class ClientContracts(unittest.TestCase):
    def setUp(self):
        self.calls = []
        mock = self.mock = MOCK["Mock"](0, on_call=lambda path, body: self.calls.append((path, body)))
        thread = threading.Thread(target=mock.serve_forever, kwargs={"poll_interval": .025}, daemon=True)
        thread.start()
        self.addCleanup(mock.server_close)
        self.addCleanup(mock.shutdown)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        directory = Path(temp.name)
        for key in APP_EXAMPLE.glob("*.key"):
            shutil.copyfile(key, directory / key.name)
        (directory / "synthetic.key").write_text("only-a-test\n")
        self.config = directory / "svincolo.toml"
        self.config.write_text(fixture_config(mock.server_port))
        proc = self.router = subprocess.Popen(
            [str(BINARY), "serve", "--config", str(self.config)], stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE, text=True, env={},
        )
        self.addCleanup(self.stop)
        assert proc.stderr is not None
        startup = proc.stderr.readline().strip()
        self.assertTrue(startup.startswith("svincolo: listening on 127.0.0.1:"), startup)
        self.port = int(startup.rsplit(":", 1)[1])

    def stop(self):
        try:
            self.router.terminate()
            self.router.wait(timeout=6)
        except subprocess.TimeoutExpired:
            self.router.kill()
            self.router.wait()
            raise
        finally:
            if self.router.stderr is not None:
                self.router.stderr.close()

    def request(self, app, path, body=None, headers=None, status=200, method=None):
        client = HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            wire = body if isinstance(body, bytes) or body is None else json.dumps(body).encode()
            client.request(method or ("GET" if body is None else "POST"), path, wire, {
                "Accept": "*/*", "Authorization": f"Bearer example-{app}",
                "Content-Type": "application/json", **(headers or {})})
            response = client.getresponse()
            raw = response.read()
            self.assertEqual(response.status, status, (path, raw[:220]))
            data = json.loads(raw) if raw and "application/json" in response.getheader("content-type", "") else raw
            return data, response.headers
        finally:
            client.close()

    def catalog(self, app, headers=None):
        rows = {}
        for path in ("/v1/models", "/anthropic/v1/models"):
            after = ""
            for _ in range(20):
                page, _ = self.request(app, path + "?limit=1" + after, headers=headers)
                self.assertLessEqual(len(page["data"]), 1)
                for row in page["data"]:
                    if row["id"] in rows:
                        self.assertEqual(row["route_revision"], rows[row["id"]]["route_revision"])
                    rows[row["id"]] = row
                if not page["svincolo"]["partial"]:
                    break
                after = "&after_id=" + page["svincolo"]["next_after_id"]
            else:
                self.fail("catalog did not terminate")
        return rows

    def test_quinio_one_retry_owner_and_cover(self):
        rows = self.catalog("quinio")
        self.assertNotIn("legacy", rows)
        self.assertEqual(rows["strict"]["upstream_model"], "strict-v1")
        self.mock.scenario = "format-refusal"
        schema = {"type": "object", "properties": {"items": {"type": "array", "items": {"type": "string"}}},
                  "required": ["items"], "additionalProperties": False}
        body = {"model": "strict", "messages": TEXT, "response_format": {
            "type": "json_schema", "json_schema": {"name": "card", "strict": True, "schema": schema}}}
        _, headers = self.request("quinio", CHAT, body, {"x-svincolo-no-retry": "true"}, 400)
        self.assertEqual(headers["x-svincolo-attempts"], "1")
        body["response_format"] = {"type": "json_object"}
        reply, _ = self.request("quinio", CHAT, body, {"x-svincolo-no-retry": "true"})
        self.assertEqual(len(self.calls), 2)
        self.assertEqual(json.loads(reply["choices"][0]["message"]["content"]), {"items": []})
        cover = {"model": "cover", "prompt": "synthetic", "n": 1}
        self.assertTrue(image_bytes(self.request("quinio", IMAGE, cover)[0]).startswith(b"\x89PNG"))
        self.mock.scenario = "url-only"
        with self.assertRaises(KeyError):
            image_bytes(self.request("quinio", IMAGE, cover)[0])

    def test_spunto_dual_catalog_vectors_and_audio(self):
        rows = self.catalog("spunto", LOCAL)
        self.assertEqual(set(rows), {"writing", "dual", "search", "voice"})
        self.assertEqual(rows["dual"]["surfaces"], {"messages": "raw", "chat": "managed"})
        self.request("spunto", EMBED, {"model": "remote", "input": ["a"]}, LOCAL, 403)
        self.assertEqual(len(self.calls), 0)
        data, _ = self.request("spunto", EMBED, {"model": "search", "input": ["a", "b"]}, LOCAL)
        self.assertEqual([x["embedding"] for x in sorted(data["data"], key=lambda x: x["index"])],
                         [[1, 0], [0, 1]])
        audio = (b'--clip\r\nContent-Disposition: form-data; name="model"\r\n\r\nvoice\r\n'
                 b'--clip\r\nContent-Disposition: form-data; name="file"; filename="audio"\r\n'
                 b'Content-Type: audio/ogg\r\n\r\nsynthetic-bytes\r\n--clip--\r\n')
        clip, _ = self.request("spunto", "/v1/audio/transcriptions", audio,
                               {**LOCAL, "Content-Type": "multipart/form-data; boundary=clip"})
        self.assertEqual(clip["text"], "Synthetic transcript")
        self.assertIn(b"voice-v1", self.calls[-1][1])
        self.assertIn(b"synthetic-bytes", self.calls[-1][1])

    def test_usuals_vision_input(self):
        self.assertIn("vision", self.catalog("usuals"))
        for size in (32, 1_200_000):
            payload = {"model": "vision", "messages": [{"role": "user", "content": [
                {"type": "text", "text": "read"},
                {"type": "image_url", "image_url": {"url": "data:image/png;base64," + "A" * size}},
            ]}], "response_format": {"type": "json_object"}}
            self.request("usuals", CHAT, payload)
            if size > 1_048_576:
                self.request("usuals", CHAT, {**payload, "model": "strict"}, status=413)
        self.assertEqual([path for path, _ in self.calls], [CHAT, CHAT])

    @unittest.skipUnless(hasattr(signal, "SIGHUP"), "reload via SIGHUP requires Unix")
    def test_accapo_roles_and_repin(self):
        rows = self.catalog("accapo")
        self.assertIn("remote", rows)
        self.assertIn("strict", rows)
        self.assertEqual(accapo_roles(rows.values()), {"agent": "agent", "image": "cover", "embed": "search"})
        old = rows["search"]["route_revision"]
        repin = MOCK["SCENARIOS"]["repin"]
        self.config.write_text(self.config.read_text().replace(repin["old"], repin["new"]))
        self.router.send_signal(signal.SIGHUP)
        for _ in range(50):
            model, _ = self.request("accapo", "/v1/models/search")
            if model["route_revision"] != old:
                break
            time.sleep(.025)
        else:
            self.fail("repin did not apply")
        data, _ = self.request("accapo", EMBED, {"model": "search", "input": ["one"]},
                               {**LOCAL, "x-svincolo-expect-route-revision": old}, 409)
        self.assertEqual(data["error"]["code"], "route_revision_mismatch")
        self.assertEqual(len(self.calls), 0)

    def test_application_grants_and_single_dispatch_failures(self):
        self.request("quinio", CHAT, {"model": "vision", "messages": TEXT}, status=403)
        self.assertEqual(len(self.calls), 0)
        self.request("quinio", CHAT, {"model": "legacy", "messages": TEXT})
        self.mock.scenario = "late-error"
        data, _ = self.request("accapo", "/v1/responses", {"model": "agent", "input": "hello", "stream": True})
        self.assertEqual(data, "".join(MOCK["SCENARIOS"]["late-error"]).encode())
        self.mock.scenario = "no-usage"
        self.assertNotIn("usage", self.request("accapo", EMBED, {"model": "search", "input": ["q"]})[0])
        self.mock.scenario = "cap"
        data, _ = self.request("quinio", CHAT, {"model": "writing", "messages": TEXT}, status=402)
        self.assertEqual(data["error"]["code"], "spend_cap_reached")
        self.assertEqual(len(self.calls), 4)
        self.mock.scenario = "timeout"
        _, headers = self.request("quinio", CHAT, {"model": "writing", "messages": TEXT}, status=504)
        self.assertEqual(headers["x-svincolo-attempts"], "1")
        self.assertEqual(len(self.calls), 5)

    def test_successful_responses_stream(self):
        data, headers = self.request("accapo", "/v1/responses", {"model": "agent", "input": "Hello", "stream": True})
        self.assertEqual(headers["Content-Type"], "text/event-stream")
        events = [json.loads(line[6:]) for line in data.splitlines() if line.startswith(b"data: ")]
        self.assertEqual([e["type"] for e in events],
                         ["response.created", "response.output_text.delta", "response.completed"])
        self.assertEqual(events[1]["delta"], "synthetic")
        self.assertEqual(events[2]["response"], MOCK["SCENARIOS"]["success"]["responses"])
        self.assertEqual(len(self.calls), 1)

    def test_gateway_contract(self):
        requests = {
            CHAT: ("quinio", {"model": "writing", "messages": TEXT}),
            IMAGE: ("quinio", {"model": "cover", "prompt": "synthetic"}),
            EMBED: ("accapo", {"model": "search", "input": ["a", "b"]}),
            "/v1/responses": ("accapo", {"model": "agent", "input": "q"}),
            "/v1/messages": ("spunto", {"model": "dual", "messages": TEXT, "max_tokens": 10}),
            "/v1/audio/transcriptions": ("spunto", b'--a\r\nContent-Disposition: form-data; name="model"\r\n\r\nvoice\r\n'
                b'--a\r\nContent-Disposition: form-data; name="file"; filename="demo"\r\n\r\nclip\r\n--a--\r\n'),
        }
        requests["/anthropic/v1/messages"] = requests["/v1/messages"]
        paths = {path: "post" for path in requests}
        paths.update(dict.fromkeys(["/v1/models", "/anthropic/v1/models", "/v1/models/{id}",
                                    "/anthropic/v1/models/{id}", "/healthz", "/readyz"], "get"))
        # Jobs need a database. test_durable.py checks their responses.
        jobs = {"/v1/jobs/{id}": "get", "/v1/jobs/{id}/result": "get"}
        self.assertEqual({k: list(v) for k, v in SPEC["paths"].items()}, {k: [v] for k, v in {**paths, **jobs}.items()})
        for path, method in paths.items():
            endpoint = path.replace("{id}", "dual")
            if method == "get":
                data, _ = self.request("spunto", endpoint)
                if "/models" in path:
                    name = "Model" if "{id}" in path else "Catalog"
                    self.assertTrue(set(SPEC["components"]["schemas"][name]["required"]) <= data.keys())
                continue
            app, request = requests[path]
            options = {"Content-Type": "multipart/form-data; boundary=a"} if isinstance(request, bytes) else {}
            data, metadata = self.request(app, path, request, options)
            self.assertIsInstance(data, dict)
            self.assertEqual(metadata["x-svincolo-attempts"], "1")
            self.assertEqual(metadata["x-svincolo-origin"], "upstream")
            before = len(self.calls)
            error, headers = self.request("unknown", path, request, options, 401)
            self.assertEqual(headers["x-svincolo-origin"], "router")
            self.assertEqual(headers["x-svincolo-provider-reached"], "false")
            schema = SPEC["components"]["schemas"]["GatewayError"]
            self.assertTrue(set(schema["required"]) <= error.keys())
            self.assertTrue(set(schema["properties"]["error"]["required"]) <= error["error"].keys())
            self.assertEqual(len(self.calls), before)
        _, meta = self.request("spunto", CHAT, status=405)
        self.assertEqual(meta["Allow"], "POST")
