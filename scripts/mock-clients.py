#!/usr/bin/env python3
"""Loopback-only fixture server. Never calls a real provider or saves request bodies."""
import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from urllib.parse import urlsplit


FIXTURE = Path(__file__).resolve().parents[1] / "tests/fixtures/clients.json"
BUNDLE = json.loads(FIXTURE.read_text(encoding="utf-8"))
SCENARIOS = BUNDLE["scenarios"]


class Mock(ThreadingHTTPServer):
    def __init__(self, port, scenario="success", on_call=None):
        self.scenario = scenario
        self.on_call = on_call
        super().__init__(("127.0.0.1", port), Handler)


class Handler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def send(self, code, body, content_type="application/json"):
        parts = body if content_type == "text/event-stream" else [json.dumps(body)]
        payload = [part.encode() for part in parts]
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(sum(map(len, payload))))
        self.end_headers()
        for part in payload:
            self.wfile.write(part)
            self.wfile.flush()

    def do_GET(self):
        if self.path != "/v1/models":
            self.send_error(404)
            return
        assert isinstance(self.server, Mock)
        model = SCENARIOS["repin"]["new" if self.server.scenario == "repin" else "old"]
        self.send(200, {"object": "list", "data": [{"id": model, "object": "model"}]})

    def do_POST(self):
        path = urlsplit(self.path).path
        endpoint = path.partition("/v1/")[2]
        if endpoint not in SCENARIOS["success"]:
            self.send_error(404)
            return
        length = self.headers.get("Content-Length", "")
        if not length.isdecimal() or not 0 < int(length) <= 32 * 1024 * 1024:
            self.send_error(413)
            return
        raw = self.rfile.read(int(length))
        assert isinstance(self.server, Mock)
        if self.server.on_call:
            self.server.on_call(path, raw)
        try:
            request = {} if endpoint == "audio/transcriptions" else json.loads(raw)
            if not isinstance(request, dict):
                raise ValueError
        except ValueError:
            self.send_error(400)
            return
        scenario = self.server.scenario
        if scenario == "late-error":
            self.send(200, SCENARIOS[scenario], "text/event-stream")
        elif scenario == "timeout":
            self.send(504, SCENARIOS[scenario])
        elif scenario == "cap":
            self.send(402, SCENARIOS[scenario])
        elif (scenario == "format-refusal" and isinstance(request.get("response_format"), dict)
              and request["response_format"].get("type") == "json_schema"):
            self.send(400, SCENARIOS[scenario])
        elif scenario == "url-only" and endpoint == "images/generations":
            self.send(200, SCENARIOS[scenario])
        elif scenario == "no-usage" and endpoint == "embeddings":
            self.send(200, SCENARIOS[scenario])
        else:
            body = SCENARIOS["success"][endpoint].copy()
            if "model" in body:
                body["model"] = request.get("model", body["model"])
            if endpoint == "responses" and request.get("stream") is True:
                text = body["output"][0]["content"][0]["text"]
                events = [
                    {"type": "response.created", "sequence_number": 0,
                     "response": dict(body, output=[], status="in_progress", usage=None)},
                    {"type": "response.output_text.delta", "sequence_number": 1,
                     "output_index": 0, "content_index": 0, "delta": text},
                    {"type": "response.completed", "sequence_number": 2, "response": body},
                ]
                self.send(200, [f"event: {e['type']}\ndata: {json.dumps(e)}\n\n" for e in events],
                          "text/event-stream")
            else:
                self.send(200, body)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=11435)
    parser.add_argument("--scenario", choices=SCENARIOS.keys(), default="success")
    args = parser.parse_args()
    with Mock(args.port, args.scenario) as server:
        print(f"Fixture v{BUNDLE['version']} on http://127.0.0.1:{server.server_port}/v1", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
