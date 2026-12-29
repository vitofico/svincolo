"""Offline-only checks for the CLI and its simulations."""
import json
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]
TOOLS = runpy.run_path(str(ROOT / "scripts/evaluate.py"))["COMMANDS"]


def fixture():
    return json.loads((ROOT / "tests/fixtures/plan.json").read_text())


class OfflineChecks(unittest.TestCase):
    def test_receipt_is_destination_only(self):
        headers = {"Authorization": "omitted", "body": "omitted", "Location": "https://example.invalid",
                   "X-Svincolo-Route": "writing", "X-Svincolo-Upstream-Model": "writing-v1",
                   "X-Svincolo-Provider": "mock", "X-Svincolo-Locality": "local",
                   "X-Svincolo-Route-Revision": "a" * 64}
        old = TOOLS["receipt"](headers)
        self.assertNotIn("omitted", str(old))
        self.assertNotIn("https:", str(old))
        headers["X-Svincolo-Route-Revision"] = "b" * 64
        new = TOOLS["receipt"](headers)
        self.assertEqual(TOOLS["compare"]({"old": old, "new": new}),
                         {"route_revision": {"old": "a" * 64, "new": "b" * 64}})

    @patch("socket.socket", side_effect=AssertionError("network"))
    def test_shadow_is_reproducible_and_never_switches_after_send(self, _):
        spec = fixture()
        def batch():
            return [TOOLS["plan"]({**spec, "now_s": 100 + i % 20}) for i in range(100)]
        first = batch()
        self.assertEqual(first, batch())
        self.assertEqual(first[0]["decision"]["id"], "desk")
        self.assertEqual(first[0]["shadow"][0]["id"], "lab")
        spec["candidates"][0]["available"] = False
        self.assertEqual(TOOLS["plan"](spec)["decision"]["id"], "lab")
        spec["attempts"] = 1
        self.assertIsNone(TOOLS["plan"](spec)["decision"])

    def test_each_gate_and_unknown_price(self):
        for reason in ("caller", "locality", "capability", "consent", "spending", "unknown_cost", "stale_health"):
            with self.subTest(reason=reason):
                spec = fixture()
                candidate, _ = spec["candidates"]
                spec["candidates"] = [candidate]
                if reason == "caller":
                    spec["permitted"] = []
                if reason == "locality":
                    candidate["model"]["locality"] = "cloud"
                if reason == "capability":
                    spec["requires"] = ["tools"]
                if reason == "consent":
                    spec["approved"]["desk"] = "c" * 64
                if reason == "spending":
                    candidate["spend_allowed"] = False
                if reason == "unknown_cost":
                    candidate.pop("estimate_micro_usd")
                if reason == "stale_health":
                    spec["history"]["desktop"][0]["at_s"] = 1
                result = TOOLS["plan"](spec)
                self.assertIsNone(result["decision"])
                self.assertEqual(result["rejected"], {"desk": reason})
        self.assertEqual(TOOLS["plan"]({**fixture(), "recorded_at_s": 0})["reason"], "stale_snapshot")

    def test_passive_health_observation_and_recovery(self):
        spec = fixture()
        history = spec["history"]["desktop"]
        history.extend({"at_s": i, "outcome": "client_error", "latency_ms": 1} for i in range(90, 95))
        self.assertFalse(TOOLS["health"](spec)["desktop"]["cooldown"])
        history.extend({"at_s": i, "outcome": "transport", "latency_ms": 10} for i in range(95, 100))
        self.assertTrue(TOOLS["health"](spec)["desktop"]["cooldown"])
        self.assertEqual(TOOLS["plan"](spec)["decision"]["id"], "desk")
        spec["respect_cooldown"] = True
        self.assertEqual(TOOLS["plan"](spec)["decision"]["id"], "lab")
        history.append({"at_s": 100, "outcome": "success", "latency_ms": 10})
        self.assertEqual(TOOLS["plan"](spec)["decision"]["id"], "desk")

    def test_inventory_uses_only_declared_successors(self):
        spec = {"routes": [{"id": name, "provider": "p", "upstream_model": name} for name in ("v1","v2","old")],
                "providers": {"p": {"available": ["v1", "v2"], "successors": {"v1": "v2"}}}}
        result = TOOLS["inventory"](spec)
        self.assertEqual([(r["reason"], r["proposed"]) for r in result], [("successor", "v2"), ("removed", None)])

    def test_deterministic_queue_and_deadline_tie(self):
        spec = {"slots": 1, "queue_limit": 2, "max_wait_ms": 10,
                "jobs": [{"caller": "a", "priority": "interactive", "arrival_ms": 0, "service_ms": 9},
                         {"caller": "b", "priority": "background", "arrival_ms": 1, "service_ms": 1},
                         {"caller": "c", "priority": "interactive", "arrival_ms": 2, "service_ms": 2},
                         {"caller": "d", "priority": "interactive", "arrival_ms": 3, "service_ms": 1}]}
        result = TOOLS["queue"](spec)
        self.assertEqual(result, TOOLS["queue"](spec))
        self.assertEqual([(r["outcome"], r["wait_ms"]) for r in result["jobs"]],
                         [("admitted", 0), ("timeout", 10), ("admitted", 7), ("refused", 0)])
        self.assertEqual(TOOLS["queue"]({**spec, "slots": 4})["outcomes"], {"admitted": 4})

    @patch("socket.socket", side_effect=AssertionError("network"))
    def test_invoice_and_fixed_unit_what_if(self, _):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            log = directory / "log"
            event = dict(event="native_usage", timestamp_s=1796083200, surface="chat",
                         caller="a", provider="p", upstream_model="m", request_id="1", route="writing",
                         attempts=1, known_attempts=1, input_tokens=1000000, cache_read_input_tokens=0,
                         cache_creation_input_tokens=0, output_tokens=0)
            missing = dict(event, request_id="2", input_tokens=0)
            del missing["route"]
            rows = [event, event, missing, dict(event, request_id="3", known_attempts=0, input_tokens=0),
                    dict(event, request_id="4", input_tokens=0, surface="embeddings")]
            log.write_text("\n".join(map(json.dumps, rows)))
            def prices(rate):
                path = directory / str(rate)
                path.write_text(json.dumps({"p": {"m": {"2026-01-01": {
                    "input_tokens": rate, "output_tokens": 0, "cache_read_input_tokens": 0,
                    "cache_creation_input_tokens": 0}}}}))
                return str(path)
            common = {"month": "2026-12", "prices": prices(10), "log": str(log)}
            result = TOOLS["reconcile"]({**common, "invoice": [{"provider": "p", "model": "m", "usd": "13"}]})
            self.assertEqual(result["rows"][0]["unattributed_usd"], "3")
            proposal = TOOLS["what-if"]({**common, "proposed_prices": prices(20),
                                         "pins": {"writing": {"provider": "p", "model": "m", "surfaces": ["chat"]}}})
            self.assertEqual(proposal["counts"], {"comparable": 1, "missing_route": 1,
                                                  "incompatible": 1, "unknown_usage": 1})
            self.assertEqual((proposal["baseline_usd"], proposal["proposed_usd"]), ("10", "20"))

    def test_bad_log_rows_are_named_by_line(self):
        event = dict(event="managed_chat_usage", timestamp_s=1796083200, caller="a", provider="p", upstream_model="m",
                     request_id="1", attempts=1, known_attempts=1, input_tokens=1, cache_read_input_tokens=0,
                     cache_creation_input_tokens=0, output_tokens=0)
        with tempfile.TemporaryDirectory() as tmp:
            log, prices = Path(tmp) / "usage.jsonl", Path(tmp) / "prices"
            prices.write_text("{}")
            spec = json.dumps({"month": "2026-12", "prices": str(prices), "log": str(log), "invoice": []})
            for row, reason in [("svincolo: listening on 127.0.0.1", "invalid JSON"),
                                (json.dumps(dict(event, input_tokens=-1)), "input_tokens must be"),
                                (json.dumps(dict(event, input_tokens=2)), "conflicting usage")]:
                log.write_text(json.dumps(event) + "\n\n" + row + "\n")
                result = subprocess.run([sys.executable, "-B", str(ROOT / "scripts/evaluate.py"), "reconcile"], input=spec, text=True, capture_output=True)
                self.assertEqual(result.returncode, 2)
                self.assertIn(f"reconcile: {log}:3: {reason}", result.stderr)
