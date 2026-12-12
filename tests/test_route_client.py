"""One-shot application-side routing, with synthetic and real gateway transports."""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import runpy
from threading import Event
import time
import unittest
from unittest.mock import Mock, patch

from scripts.route_client import NoRoute, RouteClient, classify


HERE = Path(__file__).parent
HARNESS = runpy.run_path(str(HERE / "test_client_contracts.py"))


class Selection(unittest.TestCase):
    def setUp(self):
        spec = json.loads((HERE / "fixtures/plan.json").read_text())
        self.rows = {c["model"]["id"]: c["model"] for c in spec["candidates"]}
        self.pins = {name: (spec["approved"][name], name + "-host") for name in self.rows}
        self.args = dict(catalog=self.rows, recorded_at_s=int(time.time()), available=set(self.rows),
                         spend_allowed=set(self.rows))
        self.now = 10
        clock = patch("scripts.route_client.monotonic", side_effect=lambda: self.now)
        clock.start()
        self.addCleanup(clock.stop)

    def client(self, **kw):
        return RouteClient("reader", self.pins, surface="chat", mode="raw", requires=["vision"], **kw)

    @staticmethod
    def success(alias, headers):
        return "success", alias

    def test_order_and_constraints(self):
        client = self.client()
        send = Mock(side_effect=self.success)
        self.args["available"] = {"lab"}
        self.assertEqual(client.dispatch("reader", **self.args, send=send), "lab")
        send.assert_called_once_with("lab", {"x-svincolo-no-retry": "true", "x-svincolo-require-locality": "local",
                                            "x-svincolo-expect-route-revision": "b" * 64})
        send.reset_mock()
        with self.assertRaises(NoRoute):
            client.dispatch("writer", **self.args, send=send)
        for kwargs in ({"spend_allowed": set()}, {"catalog": {}}, {"recorded_at_s": 0},
                       {"recorded_at_s": int(time.time()) + 500}, {"available": set()}):
            with self.assertRaises(NoRoute):
                client.dispatch("reader", **{**self.args, **kwargs}, send=send)
        for change in ({"locality": "cloud"}, {"surfaces": {"messages": "raw"}}, {"surfaces": {"chat": "managed"}},
                       {"capabilities": {"chat": {"vision": None}}}, {"id": "desk"}, {"route_revision": "a" * 64}):
            catalog = dict(self.rows, lab={**self.rows["lab"], **change})
            with self.assertRaises(NoRoute):
                client.dispatch("reader", **{**self.args, "catalog": catalog}, send=send)
        # A stale approved first pin blocks the whole group, even if a fresh second exists.
        self.rows["desk"]["route_revision"] = "0" * 64
        with self.assertRaises(NoRoute):
            client.dispatch("reader", **self.args, send=send)
        send.assert_not_called()

    def test_observe_only_ignores_client_errors_and_keeps_forwarding(self):
        client = self.client()
        for outcome in ("client_error", "input_error") * 6:
            client.dispatch("reader", **self.args, send=lambda *_: (outcome, None))
        self.assertEqual(client.health()["desk-host"]["failures"], 0)
        send = Mock(side_effect=TimeoutError)
        for _ in range(5):
            with self.assertRaises(TimeoutError):
                client.dispatch("reader", **self.args, send=send)
        self.assertEqual(send.call_count, 5)
        self.assertTrue(client.health()["desk-host"]["cooldown"])
        self.assertEqual(client.dispatch("reader", **self.args, send=self.success), "desk")
        self.assertIsNone(client.health()["desk-host"]["reason"])

    def test_one_concurrent_recovery_and_stale_result(self):
        client = self.client(enforce=True)
        started, release, late = Event(), Event(), Event()

        def pending(alias, headers):
            started.set()
            self.assertTrue(release.wait(5))
            return "success", alias

        def earlier(alias, headers):
            started.set()
            self.assertTrue(late.wait(5))
            return "success", alias

        with ThreadPoolExecutor(max_workers=8) as pool:
            try:
                first = pool.submit(client.dispatch, "reader", **self.args, send=earlier)
                self.assertTrue(started.wait(5))
                started.clear()
                for _ in range(5):
                    client.dispatch("reader", **self.args, send=lambda *_: ("transport", None))
                self.assertEqual(client.health()["desk-host"]["retry_after_s"], 30)
                self.assertEqual(client.dispatch("reader", **self.args, send=self.success), "lab")
                self.now += 30
                probe = pool.submit(client.dispatch, "reader", **self.args, send=pending)
                self.assertTrue(started.wait(5))
                late.set()
                self.assertEqual(first.result(timeout=5), "desk")
                self.assertTrue(client.health()["desk-host"]["recovering"])
                others = [pool.submit(client.dispatch, "reader", **self.args, send=self.success) for _ in range(20)]
                self.assertEqual([x.result(timeout=5) for x in others], ["lab"] * 20)
            finally:
                late.set()
                release.set()
            self.assertEqual(probe.result(timeout=5), "desk")
        self.assertIsNone(client.health()["desk-host"]["reason"])
        self.assertEqual(client.dispatch("reader", **self.args, send=self.success), "desk")

    def test_same_upstream_shares_window_and_failed_probe_reopens(self):
        self.pins["lab"] = ("b" * 64, "desk-host")
        client = self.client(enforce=True, window_s=2, threshold=2)
        send = lambda *_: ("overload", None)
        client.dispatch("reader", **self.args, send=send)
        self.now += 3
        client.dispatch("reader", **self.args, send=send)
        client.dispatch("reader", **self.args, send=send)
        self.assertEqual(client.health()["desk-host"]["reason"], "overload")
        with self.assertRaises(NoRoute):
            client.dispatch("reader", **self.args, send=self.success)
        self.now += 40
        with self.assertRaises(TimeoutError):
            client.dispatch("reader", **self.args, send=Mock(side_effect=TimeoutError))
        self.assertTrue(client.health()["desk-host"]["cooldown"])

    def test_classification(self):
        upstream, router = {"x-svincolo-origin": "upstream"}, {"x-svincolo-origin": "router"}
        self.assertEqual(classify(429, upstream), "overload")
        self.assertEqual(classify(429, router), "client_error")
        self.assertEqual(classify(400, upstream), "client_error")
        self.assertEqual(classify(503, router), "client_error")
        self.assertEqual(classify(502, router, "upstream_unreachable"), "transport")
        self.assertEqual(classify(504, {**router, "x-svincolo-provider-reached": "false"},
                                  "upstream_timeout"), "client_error")


@unittest.skipUnless(HARNESS["BINARY"].is_file(), "build Svincolo for the loopback integration")
class Loopback(unittest.TestCase):
    def test_current_catalog_single_dispatch_and_recovery(self):
        fx = HARNESS["ClientContracts"]()
        self.addCleanup(fx.doCleanups)
        fx.setUp()
        rows = fx.catalog("accapo")
        pins = {k: (rows[k]["route_revision"], k + "-host") for k in ("search", "remote")}
        client = RouteClient("accapo", pins, surface="embeddings", mode="raw", enforce=True, locality="any")
        seen = []

        def send(alias, headers):
            seen.append(alias)
            status = 504 if fx.mock.scenario == "timeout" else 200
            answer, metadata = fx.request("accapo", HARNESS["EMBED"], {"model": alias, "input": ["a", "b"]},
                                          headers, status)
            self.assertEqual(metadata["x-svincolo-attempts"], "1")
            self.assertEqual(metadata["x-svincolo-route-revision"], pins[alias][0])
            return classify(status, metadata), answer

        args = dict(catalog=rows, recorded_at_s=int(time.time()), spend_allowed=set(pins), available=set(pins), send=send)
        fx.mock.scenario = "timeout"
        for i in range(5):
            client.dispatch("accapo", **args)
            self.assertEqual(len(fx.calls), i + 1)
        self.assertEqual(seen, ["search"] * 5)
        self.assertEqual(client.health()["search-host"]["reason"], "transport")
        fx.mock.scenario = "success"
        self.assertEqual(client.dispatch("accapo", **args)["model"], "remote-v1")
        self.assertEqual(len(fx.calls), 6)
        self.assertEqual(seen[-1], "remote")
        with patch("scripts.route_client.monotonic", return_value=time.monotonic() + 31):
            self.assertEqual(client.dispatch("accapo", **args)["model"], "search-v1")
            self.assertIsNone(client.health()["search-host"]["reason"])
        self.assertEqual(seen[-1], "search")
        rows["search"]["route_revision"] = "a" * 64
        with self.assertRaises(NoRoute):
            client.dispatch("accapo", **args)
        self.assertEqual(len(fx.calls), 7)
