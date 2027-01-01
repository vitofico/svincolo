"""Svincolo's agent Chat Completions listener. All dispatches go through its native router."""
import contextlib
import http.client
import json
import os
import socket
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from events import Answer, Incomplete
from portable import Invalid, encode, messages, parse, require, responses

ROUTER = os.environ.get("SVINCOLO_ROUTER", "svincolo:8080")
MAX_BODY = 4 * 1024 * 1024
TIERS = ("high", "medium", "low")
PATHS = {"messages": "/anthropic/v1/messages", "responses": "/v1/responses",
         "chat": "/v1/chat/completions"}


class Refused(Exception):
    def __init__(self, status, code, retry=False):
        self.status, self.code, self.retry = status, code, retry


@contextlib.contextmanager
def request(headers, path, body=None):
    connection = http.client.HTTPConnection(ROUTER, timeout=5)
    try:
        connection.connect()
        connection.sock.settimeout(180 if body else 5)
        connection.request("POST" if body else "GET", path, body=body, headers=headers)
        reply = connection.getresponse()
        if reply.status != 200:
            try:
                code = json.loads(reply.read(65536))["error"]["code"]
            except (ValueError, KeyError, TypeError):
                code = None
            upstream = reply.getheader("x-svincolo-origin") == "upstream"
            refused = reply.getheader("x-svincolo-provider-reached") == "false"
            switch = (upstream and reply.status in (402, 429, 503, 529)) or (refused and (
                reply.getheader("x-svincolo-failure") in ("provider_spend_cap_reached", "upstream_unreachable")
                or code in ("upstream_cooldown", "capability_unavailable", "route_revision_mismatch",
                            "model_not_found", "route_not_found")))
            if not body and reply.status == 404:
                switch = True
            safe = code if not upstream and isinstance(code, str) and code.isidentifier() else "provider_error"
            reply.close()
            raise Refused(reply.status, safe, switch)
        with reply:
            yield reply
    finally:
        connection.close()


def catalog(headers, tier):
    for prefix in ("/v1/models/", "/anthropic/v1/models/"):
        try:
            with request(headers, prefix + tier) as reply:
                row = json.loads(reply.read(65536))
            if row["id"] != tier or not row.get("route_revision"):
                raise Refused(502, "invalid_catalog")
            for api in PATHS:
                features = row["capabilities"].get(api, {})
                if row["surfaces"].get(api) == "raw" and all(
                    features.get(k) is not False for k in ("tools", "streaming")
                ):
                    return row, api
            raise Refused(404, "capability_unavailable", True)
        except Refused as e:
            if e.status != 404 or prefix.startswith("/anthropic"):
                raise
    raise Refused(404, "model_not_found", True)


def prepare(api, tier, parsed, data):
    parallel = data.get("parallel_tool_calls")
    if api == "messages":
        return messages(tier, parsed, parallel)
    if api == "responses":
        return responses(tier, parsed, parallel)
    # A raw Chat backend speaks the public wire already. Strip private extensions.
    clean = {k: data[k] for k in ("tool_choice", "tools", "parallel_tool_calls", "max_tokens",
                                   "max_completion_tokens", "temperature", "top_p") if k in data}
    clean["messages"] = [{k: m[k] for k in ("role", "content", "tool_calls", "tool_call_id", "name")
                          if k in m} for m in data["messages"]]
    return dict(clean, model=tier, stream=True)


def dispatch(headers, data, stack):
    model = data["model"]
    require(model in TIERS, "Unknown tier")
    parsed = parse(data)
    pinned = headers.get("x-svincolo-expect-route-revision")
    no_retry = headers.get("x-svincolo-no-retry", "false")
    require(no_retry in ("true", "false"))
    tiers = (model,) if pinned or no_retry == "true" else tuple(dict.fromkeys((model, "medium", "low")))
    for tier in tiers:
        for attempt in range(2):
            try:
                row, api = catalog(headers, tier)
                if pinned and pinned != row["route_revision"]:
                    raise Refused(409, "route_revision_mismatch")
                payload = encode(prepare(api, tier, parsed, data))
                outgoing = dict(headers, **{"Content-Type": "application/json",
                                            "Accept": "text/event-stream",
                                            "x-svincolo-expect-route-revision": row["route_revision"]})
                reply = stack.enter_context(request(outgoing, PATHS[api], payload))
                if reply.headers.get_content_type() != "text/event-stream":
                    reply.close()
                    raise Refused(502, "unexpected_stream_format")
                return tier, api, reply
            except Refused as e:
                if not e.retry or pinned or no_retry == "true":
                    raise
                if attempt == 0 and e.code == "route_revision_mismatch":
                    continue
                if tier == tiers[-1]:
                    raise
                print(f"svincolo-chat refused tier={tier} status={e.status} switching=true", flush=True)
                break
    raise Refused(503, "no_compatible_route")


class Handler(BaseHTTPRequestHandler):
    server_version = "svincolo-chat"
    sys_version = ""
    committed = False

    def log_message(self, *args):
        pass  # No credentials, URLs, prompts, tool arguments or model text in logs.

    def start(self, status, mime, size=None, extra=None):
        self.committed = True
        self.send_response(status)
        self.send_header("Content-Type", mime)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Connection", "close")
        if size is not None:
            self.send_header("Content-Length", str(size))
        for key, value in (extra or {}).items():
            self.send_header(key, value)
        self.end_headers()

    def send_json(self, status, obj, extra=None):
        payload = encode(obj)
        self.start(status, "application/json", len(payload), extra)
        self.wfile.write(payload)

    def error(self, status, code):
        if not self.committed:
            self.send_json(status, {"error": {"message": code, "type": "agent_chat_error",
                                              "code": code}}, {"x-should-retry": "false"})
        elif getattr(self, "streaming", False):
            self.wfile.write(b'data: {"error":{"message":"Incomplete model stream"}}\n\n')

    def handle_api(self):
        if self.command == "GET" and self.path == "/healthz":
            self.send_json(200, {"ok": True})
            return
        if not self.server.slots.acquire(blocking=False):
            self.error(429, "busy")
            return
        try:
            headers = {}
            for key in ("authorization", "x-svincolo-expect-route-revision", "x-svincolo-require-locality",
                        "x-svincolo-no-retry", "x-svincolo-priority", "x-svincolo-max-wait-ms"):
                values = self.headers.get_all(key, [])
                require(len(values) <= 1)
                if values:
                    headers[key] = values[0]
            if not headers.get("authorization", "").startswith("Bearer "):
                raise Refused(401, "missing_token")
            if self.command == "GET":
                self.models(headers)
            else:
                self.chat(headers)
        except Refused as e:
            self.error(e.status, e.code)
        except Invalid as e:
            self.error(400, str(e))
        except (ValueError, TypeError, AttributeError, KeyError, RecursionError):
            self.error(502 if getattr(self, "dispatched", False) else 400, "invalid_payload")
        except (OSError, Incomplete, http.client.HTTPException):
            self.error(502, "upstream_interrupted")
        finally:
            self.server.slots.release()

    do_GET = do_POST = handle_api

    def models(self, headers):
        listing = self.path == "/v1/models"
        wanted = self.path.removeprefix("/v1/models/")
        if not listing and wanted not in TIERS:
            raise Refused(404, "model_not_found")
        rows = []
        for tier in TIERS if listing else (wanted,):
            try:
                row, _ = catalog(headers, tier)
                rows.append(dict(id=tier, object="model", created=0, owned_by="svincolo",
                                 route_revision=row["route_revision"], surfaces={"chat": "raw"},
                                 capabilities={"chat": {"streaming": True, "tools": True}}))
            except Refused as e:
                if not listing or e.status != 404:
                    raise
        self.send_json(200, dict(object="list", data=rows) if listing else rows[0])

    def chat(self, headers):
        if self.path != "/v1/chat/completions":
            raise Refused(404, "unknown_path")
        require(not self.headers.get("Transfer-Encoding") and len(self.headers.get_all("Content-Length", [])) == 1)
        require(self.headers.get_content_type() == "application/json")
        size = int(self.headers["Content-Length"])
        if not 0 < size <= MAX_BODY:
            raise Refused(413, "body_size")
        raw = self.rfile.read(size)
        require(len(raw) == size)
        data = json.loads(raw)
        require(isinstance(data, dict))
        usage = (data.get("stream_options") or {}).get("include_usage")
        with contextlib.ExitStack() as stack:
            tier, api, reply = dispatch(headers, data, stack)
            self.dispatched = True
            answer = Answer(data["model"])
            extra = {"x-svincolo-tier": tier, "x-svincolo-fallback": str(tier != data["model"]).lower()}
            print(f"svincolo-chat requested={data['model']} tier={tier} api={api} stream={bool(data.get('stream'))}",
                  flush=True)
            if data.get("stream"):
                self.streaming = True
                self.start(200, "text/event-stream", extra=extra)
                for chunk in answer.stream(reply, api, usage):
                    self.wfile.write(chunk)
            else:
                self.send_json(200, answer.full(reply, api), extra)


class Server(ThreadingHTTPServer):
    request_queue_size = 32
    slots = threading.BoundedSemaphore(6)

    # Do not let a slow reader occupy unbounded handler threads.
    connections = threading.BoundedSemaphore(16)

    def process_request(self, request, client_address):
        if not self.connections.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except Exception:
            self.connections.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.connections.release()

    def get_request(self):
        sock, addr = super().get_request()
        sock.settimeout(30)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        return sock, addr

    def handle_error(self, request, client_address):
        print("svincolo-chat client disconnected or handler failed", flush=True)


if __name__ == "__main__":
    Server(("0.0.0.0", 8080), Handler).serve_forever()
