"""Contract tests for the Svincolo agent listener, using synthetic model streams."""
import contextlib
import http.client
import io
import json
from pathlib import Path
import sys
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "deploy/agent-chat"))
import events
import portable
import server
sys.path.pop(0)


def stream(*items):
    return b"".join(b"data: " + portable.encode(item) + b"\r\n\r\n" for item in items)


def answer(api):
    if api == "messages":
        return stream(dict(type="message_start", message=dict(usage=dict(input_tokens=2))),
                      dict(type="content_block_delta", delta=dict(type="text_delta", text="hello")),
                      dict(type="message_delta", delta=dict(stop_reason="end_turn"), usage=dict(output_tokens=1)),
                      dict(type="message_stop"))
    return stream(dict(type="response.output_text.delta", delta="hello"),
                  dict(type="response.completed", response=dict(output=[], usage=dict(input_tokens=2, output_tokens=1))))


def conversation():
    return dict(model="high", messages=[dict(role="system", content="system"),
                dict(role="user", content="lookup"),
                dict(role="assistant", content=None, reasoning="PRIVATE",
                     tool_calls=[dict(id="call_a", type="function",
                                      function=dict(name="read", arguments='{"id":2}'))]),
                dict(role="tool", tool_call_id="call_a", content="found")],
                tools=[dict(type="function", function=dict(name="read", parameters={"type": "object"}))])


class Translation(unittest.TestCase):
    def test_portable_history(self):
        data = conversation()
        data["tool_choice"] = {"type": "function", "function": {"name": "read"}}
        parsed = portable.parse(data)
        a = portable.messages("high", parsed, False)
        b = portable.responses("high", parsed, False)
        self.assertNotIn("PRIVATE", str([a, b]))
        self.assertEqual(a["messages"][-1]["content"][0]["tool_use_id"], "call_a")
        self.assertEqual(a["messages"][-2]["content"][0]["input"], {"id": 2})
        self.assertEqual(b["input"][-1]["call_id"], b["input"][-2]["call_id"])
        self.assertEqual(b["input"][-1]["output"], "found")
        self.assertTrue(a["tool_choice"]["disable_parallel_tool_use"])
        self.assertFalse(b["parallel_tool_calls"])
        self.assertFalse(b["store"])

    def test_no_incomplete_or_unmatched_history(self):
        data = conversation()
        data["messages"][-1]["tool_call_id"] = "other"
        with self.assertRaises(portable.Invalid):
            portable.parse(data)
        data["messages"].pop()
        with self.assertRaises(portable.Invalid):
            portable.parse(data)

    def test_no_remote_images(self):
        data = conversation()
        data["messages"][1]["content"] = [{"type": "image_url", "image_url": {"url": "https://example.test/"}}]
        with self.assertRaises(portable.Invalid):
            portable.parse(data)

    def test_parallel_fragmented_tool_calls(self):
        fragments = []
        for i in [1, 3]:
            fragments.append(dict(type="content_block_start", index=i,
                                  content_block=dict(type="tool_use", name="read", id=f"c{i}")))
            for piece in ('{"id":', str(i), '}'):
                fragments.append(dict(type="content_block_delta", index=i,
                                      delta=dict(type="input_json_delta", partial_json=piece)))
            fragments.append(dict(type="content_block_stop", index=i))
        fragments += [dict(type="message_delta", delta=dict(stop_reason="tool_use")), dict(type="message_stop")]
        raw = io.BytesIO(stream(*fragments))
        obj = events.Answer("high").full(raw, "messages")["choices"][0]
        self.assertEqual(obj["finish_reason"], "tool_calls")
        self.assertEqual([x["function"]["arguments"] for x in obj["message"]["tool_calls"]],
                         ['{"id":1}', '{"id":3}'])

    def test_responses_call_and_usage(self):
        output = [dict(type="reasoning", content="PRIVATE"),
                  dict(type="function_call", call_id="c", name="read", arguments="{}")]
        raw = stream(dict(type="response.completed", response=dict(output=output, usage={"input_tokens": 3})))
        chunks = list(events.Answer("high").stream(io.BytesIO(raw), "responses", True))
        self.assertNotIn(b"PRIVATE", b"".join(chunks))
        self.assertIn(b'"finish_reason":"tool_calls"', chunks[-3])
        self.assertIn(b'"prompt_tokens":3', chunks[-2])
        self.assertEqual(chunks[-1], b"data: [DONE]\n\n")

    def test_interrupted_tool_never_published(self):
        raw = stream(dict(type="content_block_start", index=0, content_block=dict(type="tool_use", name="read", id="x")))
        chunks = events.Answer("high").stream(io.BytesIO(raw), "messages", False)
        self.assertNotIn(b"tool_calls", next(chunks))
        with self.assertRaises(events.Incomplete):
            next(chunks)


class Router(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def send(self, value, status=200, **headers):
        self.send_response(status)
        self.send_header("Content-Type", "application/json" if isinstance(value, dict) else "text/event-stream")
        for key, val in headers.items():
            self.send_header(key, val)
        self.end_headers()
        self.wfile.write(portable.encode(value) if isinstance(value, dict) else value)

    def do_GET(self):
        tier = self.path.split("/")[-1]
        api = self.server.routes[tier]
        self.send(dict(id=tier, route_revision=api, surfaces={"chat": "managed", api: "raw"},
                       capabilities={api: {"streaming": True, "tools": True}}))

    def do_POST(self):
        data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        tier = data["model"]
        self.server.calls.append((tier, self.path, self.headers, data))
        if self.server.failures:
            response = self.server.failures.pop(0)
            if response == "switch":
                self.server.routes[tier] = "responses"
                self.send(dict(error=dict(code="route_revision_mismatch")), 409,
                          **{"x-svincolo-provider-reached": "false"})
            elif response == "cut":
                self.send(stream(dict(type="content_block_delta", delta=dict(type="text_delta", text="partial"))))
            else:
                status, origin = response
                self.send(dict(error=dict(code="refused")), status, **{"x-svincolo-origin": origin})
        else:
            self.send(answer(self.server.routes[tier]))


@contextlib.contextmanager
def serve(cls, handler):
    with cls(("127.0.0.1", 0), handler) as s:
        thread = threading.Thread(target=s.serve_forever, args=(.02,), daemon=True)
        thread.start()
        try:
            yield s
        finally:
            s.shutdown()
            thread.join()


class Listener(unittest.TestCase):
    def setUp(self):
        self.router = self.enterContext(serve(ThreadingHTTPServer, Router))
        self.router.routes = {"high": "messages", "medium": "responses", "low": "messages"}
        self.router.calls = []
        self.router.failures = []
        self.enterContext(patch.object(server, "ROUTER", "127.0.0.1:%s" % self.router.server_port))
        self.listener = self.enterContext(serve(server.Server, server.Handler))

    def chat(self, stream=False, model="high", **headers):
        conn = http.client.HTTPConnection(*self.listener.server_address, timeout=3)
        try:
            conn.request("POST", "/v1/chat/completions", portable.encode(dict(conversation(), stream=stream, model=model)),
                         {"Authorization": "Bearer test", "Content-Type": "application/json", **headers})
            with conn.getresponse() as reply:
                return reply.status, reply.headers, reply.read()
        finally:
            conn.close()

    def test_switch_behind_one_tier(self):
        for api in ("messages", "responses", "messages"):
            self.router.routes["high"] = api
            code, headers, raw = self.chat()
            self.assertEqual(code, 200)
            self.assertEqual(json.loads(raw)["usage"]["total_tokens"], 3)
            _, path, sent, data = self.router.calls[-1]
            self.assertEqual(sent["Authorization"], "Bearer test")
            self.assertEqual(sent["x-svincolo-expect-route-revision"], api)
            self.assertEqual(path, server.PATHS[api])
            self.assertEqual(data["model"], "high")

    def test_race_refreshes_before_dispatch(self):
        self.router.failures = ["switch"]
        self.assertEqual(self.chat()[0], 200)
        self.assertEqual([x[1] for x in self.router.calls], ["/anthropic/v1/messages", "/v1/responses"])

    def test_two_refusals_then_success(self):
        self.router.failures = [(429, "upstream"), (503, "upstream")]
        code, headers, body = self.chat(stream=True)
        self.assertEqual(code, 200)
        self.assertEqual(headers["x-svincolo-tier"], "low")
        self.assertIn(b'"model":"high"', body)
        self.assertTrue(body.endswith(b"data: [DONE]\n\n"))
        self.assertEqual([x[0] for x in self.router.calls], ["high", "medium", "low"])

    def test_alert_backup(self):
        self.router.failures = [(429, "upstream")]
        code, headers, body = self.chat(model="low")
        self.assertEqual((code, headers["x-svincolo-tier"]), (200, "medium"))
        self.assertEqual(json.loads(body)["model"], "low")

    def test_uncertain_timeout_no_replay(self):
        self.router.failures = [(504, "router")]
        self.assertEqual(self.chat()[0], 504)
        self.assertEqual(len(self.router.calls), 1)

    def test_no_retry_after_output(self):
        self.router.failures = ["cut"]
        _, _, body = self.chat(stream=True)
        self.assertIn(b'partial', body)
        self.assertNotIn(b'[DONE]', body)
        self.assertEqual(len(self.router.calls), 1)

    def test_no_switch_on_caller_limits_or_pins(self):
        for origin, headers in [("router", {}), ("upstream", {"x-svincolo-no-retry": "true"}),
                                ("upstream", {"x-svincolo-expect-route-revision": "messages"})]:
            self.router.failures = [(429, origin)]
            self.assertEqual(self.chat(**headers)[0], 429)
        self.assertEqual(len(self.router.calls), 3)


if __name__ == "__main__":
    unittest.main()
