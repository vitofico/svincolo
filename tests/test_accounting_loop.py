"""Router stdout -> local collector -> exact charge -> router admission."""
from contextlib import ExitStack, closing
from datetime import datetime, timezone
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import subprocess
import tempfile
from threading import Thread
import time
import unittest
from unittest.mock import patch

from test_cost_collector import collector, FakeAPI
from test_cost_report import SCRIPT, TOKEN_FIELDS


BINARY = Path(os.environ.get("SVINCOLO_TEST_BIN", SCRIPT.parents[1] / "target/debug/svincolo"))
spend = collector.spend


def configuration(port):
    text = f"""version = 1
[server]
listen = "127.0.0.1:0"
drain_delay_s = 0
grace_s = 1

[[caller]]
name = "fixture"
key_file = "caller"
routes = ["*"]

[[upstream]]
name = "mock"
kind = "openai"
base_url = "http://127.0.0.1:{port}/v1"
key_file = "mock"

[[upstream]]
name = "other"
provider = "mock"
kind = "anthropic"
base_url = "http://127.0.0.1:{port}/v1"
key_file = "mock"
"""
    for surface in ("chat", "managed", "responses", "embeddings", "transcriptions", "images", "messages"):
        upstream = "other" if surface == "messages" else "mock"
        field = 'chat = "managed"' if surface == "managed" else f'{surface} = "raw"'
        text += f"""
[[route]]
name = "{surface}"
upstream = "{upstream}"
locality = "local"
surfaces = {{ {field} }}
"""
    return text


class Provider(BaseHTTPRequestHandler):
    calls: list[str] = []

    def log_message(self, format, *args):
        pass

    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        self.calls.append(self.path)
        if self.path == "/v1/chat/completions":
            tokens = json.loads(body).get("max_completion_tokens", 7)
            response: dict = dict(id="mock", model="chat", created=1,
                            choices=[dict(message=dict(role="assistant", content="ok"), finish_reason="stop")])
            if tokens:
                response["usage"] = dict(prompt_tokens=5, completion_tokens=2, total_tokens=7)
        elif self.path == "/v1/audio/transcriptions":
            response = dict(text="ok", usage=dict(type="duration", seconds=1))
        elif self.path == "/v1/embeddings":
            response = dict(data=[], usage=dict(prompt_tokens=0, total_tokens=0))
        elif self.path == "/v1/images/generations":
            response = dict(data=[{"b64_json": "YWJj"}], usage=dict(input_tokens=2, output_tokens=3, total_tokens=5))
        else:
            response = dict(usage=dict(input_tokens=4, output_tokens=2))
        answer = json.dumps(response).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(answer)))
        self.end_headers()
        self.wfile.write(answer)


@unittest.skipUnless(BINARY.is_file(), "build svincolo or set SVINCOLO_TEST_BIN for the loopback integration")
class AccountingLoop(unittest.TestCase):
    def test_all_surfaces_to_budget_rejection(self):
        with ExitStack() as stack:
            root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
            stack.enter_context(patch.object(spend, "DIR", root / "spend"))
            spend.initialize()
            mock = stack.enter_context(ThreadingHTTPServer(("127.0.0.1", 0), Provider))
            Provider.calls.clear()
            Thread(target=mock.serve_forever, kwargs={"poll_interval": .025}, daemon=True).start()
            stack.callback(mock.shutdown)
            config = root / "config.toml"
            config.write_text(configuration(mock.server_port))
            (root / "mock").write_text("only-a-mock")
            (root / "caller").write_text("only-a-test")
            events = root / "events.jsonl"
            logs = stack.enter_context(events.open("wb"))
            process = stack.enter_context(subprocess.Popen(
                [str(BINARY.resolve()), "serve", "--config", str(config)],
                env={"SVINCOLO_SPEND_DIR": str(spend.DIR)}, stdout=logs, stderr=subprocess.PIPE, text=True,
            ))
            stack.callback(process.terminate)
            assert process.stderr is not None
            banner = process.stderr.readline()
            self.assertIn("listening on 127.0.0.1:", banner, banner)
            client = stack.enter_context(closing(HTTPConnection("127.0.0.1", int(banner.strip().split(":")[-1]), timeout=4)))

            def request(path, body, content_type="application/json"):
                client.request("POST", "/v1/" + path, json.dumps(body) if isinstance(body, dict) else body,
                               {"authorization": "Bearer only-a-test", "content-type": content_type})
                response = client.getresponse()
                result = json.loads(response.read())
                return response.status, result

            for model in ("managed", "chat", "unknown"):
                item: dict = dict(model="chat" if model == "unknown" else model, messages=[{"role": "user", "content": "ok"}])
                if model == "unknown":
                    item["max_completion_tokens"] = 0
                self.assertEqual(request("chat/completions", item)[0], 200)
            for path, model in (("responses", "responses"), ("images/generations", "images"),
                                ("messages", "messages"), ("embeddings", "embeddings")):
                self.assertEqual(request(path, dict(model=model))[0], 200)
            form = (b'--clip\r\nContent-Disposition: form-data; name="model"\r\n\r\ntranscriptions\r\n'
                    b'--clip\r\nContent-Disposition: form-data; name="file"; filename="clip"\r\n\r\naudio\r\n--clip--\r\n')
            self.assertEqual(request("audio/transcriptions", form, "multipart/form-data; boundary=clip")[0], 200)
            self.assertEqual(len(Provider.calls), 8)
            for _ in range(100):
                captured = events.read_bytes().splitlines()
                if sum(b'_usage"' in row for row in captured) >= 8:
                    break
                time.sleep(0.01)
            now = datetime.now(timezone.utc)
            fake = FakeAPI()
            fake.current = b"".join(now.isoformat().encode() + b" " + value + b"\n" for value in captured)
            db = stack.enter_context(closing(collector.connect(root / "usage.sqlite3")))
            for _ in range(2):
                self.assertEqual(collector.collect(db, fake), [])
            self.assertEqual(collector.open_issues(db, now), {})
            self.assertEqual(db.execute("SELECT COUNT(*) FROM usage").fetchone()[0], 8)
            pricing = collector.load_renderer(SCRIPT)
            models: dict = {name: dict.fromkeys(TOKEN_FIELDS, 1)
                      for name in ("managed", "chat", "responses", "messages", "images", "embeddings")}
            models["images"].update(image_input_tokens=1, image_output_tokens=1)
            models["transcriptions"] = {"audio_duration_usd_per_minute": "0.00006"}
            prices = root / "prices.json"
            prices.write_text(json.dumps({"mock": {k: {"2020-01-01": v} for k, v in models.items()}}))
            rates = pricing.read_prices(prices)
            spend.atomic("limits.json", dict(app={"fixture": dict(period="month", hard=100, reserve_micro_usd=1)},
                                             provider={}))
            collector.publish_usage(db, now, pricing, prices=rates)
            # Chat 2×7, Responses and Messages 2×6, images 5, audio 1, embedding 0.
            ledger = spend.read("usage.json")
            month = ledger["periods"]["month"]
            self.assertEqual(month["app"], {"fixture": 32})
            self.assertEqual(month["app_unknown"], {"fixture": 1})
            self.assertEqual(month["app_tokens"], {"fixture": 31})
            self.assertEqual(len(ledger["priced_request_ids"]), 7)
            spend.save(spend.revision(spend.read("limits.json")), "app", "fixture", "month", "", "0.000032")
            status, rejection = request("embeddings", {"model": "embeddings"})
            self.assertEqual(status, 402)
            self.assertEqual(rejection["error"]["code"], "spend_cap_reached")
            self.assertEqual(len(Provider.calls), 8)
            # Exercise UTC rollover on the same ledger without changing the host clock.
            next_month = spend.windows(now)["month"][1]
            collector.publish_usage(db, next_month, pricing, prices=rates)
            self.assertEqual(spend.read("usage.json")["periods"]["month"]["app"], {})
            # Return to the current period with only a token quota.
            collector.publish_usage(db, now, pricing, prices=rates)
            spend.save(spend.revision(spend.read("limits.json")), "app", "fixture", "month", "", "", token_hard="31")
            status, rejection = request("embeddings", {"model": "embeddings"})
            self.assertEqual(status, 402)
            self.assertEqual(rejection["error"]["code"], "token_cap_reached")
            self.assertEqual(len(Provider.calls), 8)

            # Exercise admission against the real host clock with the same
            # measurements moved to the prior month. Keep both caps active.
            spend.save(spend.revision(spend.read("limits.json")), "app", "fixture", "month", "", "0.000032",
                       token_hard="31")
            prior = int(spend.windows(now)["month"][0].timestamp()) - 1
            with db:
                for key, body in db.execute("SELECT request_id, event FROM usage").fetchall():
                    event = json.loads(body)
                    event["timestamp_s"] = prior
                    for part in event.get("attempt_usage", []):
                        part["timestamp_s"] = prior
                    db.execute("UPDATE usage SET timestamp_s = ?, event = ? WHERE request_id = ?",
                               (prior, json.dumps(event), key))
            collector.publish_usage(db, now, pricing, prices=rates)
            self.assertEqual(request("embeddings", {"model": "embeddings"})[0], 200)
            self.assertEqual(len(Provider.calls), 9)
