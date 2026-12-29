"""Exercise usage collection, replay, and local rendering without a cluster."""

import base64
from datetime import datetime, timedelta, timezone
import hashlib
from http.client import HTTPMessage, IncompleteRead
import importlib.util
import io
import json
from pathlib import Path
import re
import socket
import subprocess
import sys
import tempfile
from threading import BoundedSemaphore, Thread
from types import SimpleNamespace
from typing import Any
import unittest
from unittest.mock import patch
from urllib.error import HTTPError


ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("collector", ROOT / "deploy/cost-ui/collector.py")
collector = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = collector
SPEC.loader.exec_module(collector)
NOW = datetime(2026, 11, 19, tzinfo=timezone.utc)


def line(request_id, stamp=NOW, **fields):
    event = {
        "event": "managed_chat_usage",
        "timestamp_s": int(stamp.timestamp()),
        "request_id": request_id,
        "caller": "editor",
        "provider": "cloud",
        "upstream_model": "model",
        "attempts": 1,
        "known_attempts": 1,
        "input_tokens": 1000,
        "cache_read_input_tokens": 0,
        "cache_creation_input_tokens": 0,
        "output_tokens": 0,
        "unexpected": "this field is never persisted",
        **fields,
    }
    return f"{stamp.isoformat()} {json.dumps(event)}\n".encode()


class FakeAPI:
    container = "svincolo"

    def __init__(self):
        self.restart = 0
        self.current: Any = b""
        self.previous: Any = b""
        self.created = None
        self.evicted: Any = None  # The log of a second pod that is no longer running.
        self.calls = []

    def pods(self):
        def pod(uid, name, state, restart):
            return {
                "metadata": {"uid": uid, "name": name, **({"creationTimestamp": self.created} if self.created else {})},
                "status": {"containerStatuses": [{"name": self.container, "state": {state: {}}, "restartCount": restart}]},
            }
        return [pod("uid", "router", "running", self.restart)] + (
            [pod("dead", "evicted", "terminated", 0)] if self.evicted is not None else [])

    def logs(self, name, previous, since):
        self.calls.append((name, previous, since))
        body = self.evicted if name == "evicted" else self.previous if previous else self.current
        if isinstance(body, Exception):
            raise body
        return io.BytesIO(body)


class CollectorTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        self.database = self.directory / "usage.sqlite3"
        self.db = collector.connect(self.database)
        self.addCleanup(self.db.close)

    def test_log_gaps_and_malformed_prefix(self):
        api = FakeAPI()
        api.current = b"bad-date " + line("one").split(b" ", 1)[1]
        collector.collect(self.db, api)
        self.assertEqual(self.db.execute("SELECT request_id FROM usage").fetchone(), ("one",))
        api.restart = 3
        collector.collect(self.db, api)
        self.assertIn("skipped container logs", collector.open_issues(self.db, datetime.now(timezone.utc)))

    def test_issue_dates_follow_occurrences_and_historical_records(self):
        later = NOW + timedelta(days=40)
        for day in (NOW, later):
            collector.ingest(self.db, b'{"event":"native_usage",', day)
            self.assertTrue(collector.coverage(self.db, day, day + timedelta(seconds=1)))
        raw = self.directory / "past"
        raw.write_bytes(line("old", NOW, known_attempts=99).split(b" ", 1)[1])
        collector.import_logs(self.db, [raw], later)
        self.assertEqual(sum(collector.coverage(self.db, NOW, NOW + timedelta(seconds=1)).values()), 2)

    def test_overlap_restart_replay_and_minimal_storage(self):
        api = FakeAPI()
        api.current = b"startup\n" + line("one")
        self.assertEqual(collector.collect(self.db, api), [])
        api.current += line("two", NOW + timedelta(seconds=25))
        with collector.connect(self.database) as reopened:
            self.assertEqual(collector.collect(reopened, api), [])
        api.restart = 1
        api.previous = api.current + line("last-before-restart")
        api.current = line("one") + line("one-after-restart")
        self.assertEqual(collector.collect(self.db, api), [])
        self.assertEqual(collector.collect(self.db, api), [])
        self.assertEqual(api.calls, [
            ("router", False, None),
            ("router", False, "2026-11-18T23:58:00+00:00"),
            ("router", True, None),
            ("router", False, None),
            ("router", False, "2026-11-18T23:58:00+00:00"),
        ])
        rows = [json.loads(value) for value, in self.db.execute("SELECT event FROM usage")]
        self.assertCountEqual([event["request_id"] for event in rows],
                              ["one", "two", "last-before-restart", "one-after-restart"])
        self.assertTrue(all("unexpected" not in event for event in rows))

    def test_collect_keeps_native_surface_and_legacy_history(self):
        api = FakeAPI()
        api.current = line("old")
        self.assertEqual(collector.collect(self.db, api), [])
        api.current += (
            line("messages", event="native_usage", surface="messages")
            + line("responses", event="native_usage", surface="responses")
            + line("invalid", event="native_usage", surface="raw_chat")
        )
        self.assertEqual(collector.collect(self.db, api), [])
        rows = {request: json.loads(event) for request, event in
                self.db.execute("SELECT request_id, event FROM usage")}
        self.assertEqual(set(rows), {"old", "messages", "responses"})
        self.assertEqual(rows["old"]["event"], "managed_chat_usage")
        self.assertNotIn("surface", rows["old"])
        self.assertEqual(rows["messages"]["surface"], "messages")
        self.assertEqual(rows["responses"]["surface"], "responses")
        self.assertNotIn("unexpected", rows["responses"])

    def test_collect_persists_allowed_audio_measurements_and_explicit_zero(self):
        api = FakeAPI()
        api.current = (
            line("embed", event="native_usage", surface="embeddings")
            + line("tokens", event="native_usage", surface="transcriptions",
                   audio_input_tokens=0, uploaded_audio_duration_ms=1000)
            + line("seconds", event="native_usage", surface="transcriptions",
                   input_tokens=0, audio_duration_ms=0)
            + line("unknown", event="native_usage", surface="transcriptions",
                   input_tokens=0, known_attempts=0)
            + line("invalid", event="native_usage", surface="embeddings",
                   audio_input_tokens=0)
            + line("image", event="native_usage", surface="images",
                   image_input_tokens=0, image_output_tokens=1040)
            + line("image-missing", event="native_usage", surface="images",
                   image_input_tokens=0)
            + line("image-misplaced", event="native_usage", surface="embeddings",
                   image_output_tokens=1)
        )
        self.assertEqual(collector.collect(self.db, api), [])
        rows = {request: json.loads(event) for request, event in
                self.db.execute("SELECT request_id, event FROM usage")}
        self.assertEqual(set(rows), {"embed", "tokens", "seconds", "unknown", "image"})
        self.assertEqual(rows["image"]["image_output_tokens"], 1040)
        self.assertEqual(rows["tokens"]["audio_input_tokens"], 0)
        self.assertEqual(rows["tokens"]["uploaded_audio_duration_ms"], 1000)
        self.assertEqual(rows["seconds"]["audio_duration_ms"], 0)
        self.assertNotIn("audio_duration_ms", rows["unknown"])
        self.assertNotIn("unexpected", rows["tokens"])

    def test_transient_error_keeps_previous_successes_and_retries(self):
        api = FakeAPI()
        api.restart = 1
        api.current = line("current")
        api.previous = HTTPError("https://irrelevant", 503, "private details", HTTPMessage(), None)
        self.assertEqual(collector.collect(self.db, api), ["previous log read: HTTP 503"])
        api.previous = line("previous")
        api.current = IncompleteRead(b"incomplete")
        self.assertEqual(
            collector.collect(self.db, api),
            ["current log read: IncompleteRead", "no current router logs"],
        )
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM usage").fetchone(), (2,))
        api.current = b""
        self.assertEqual(collector.collect(self.db, api), [])

    def test_previous_log_gone_after_node_reboot_is_not_an_error(self):
        api = FakeAPI()
        api.restart = 1
        api.current = line("current")
        api.previous = HTTPError("https://irrelevant", 400, "previous terminated container not found", HTTPMessage(), None)
        self.assertEqual(collector.collect(self.db, api), [])
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM usage").fetchone(), (1,))
        self.assertEqual(collector.collect(self.db, api), [])
        self.assertEqual([previous for _, previous, _ in api.calls].count(True), 1)
        api.current = HTTPError("https://irrelevant", 400, "bad request", HTTPMessage(), None)
        self.assertEqual(
            collector.collect(self.db, api),
            ["current log read: HTTP 400", "no current router logs"],
        )

    def test_evicted_pod_without_a_log_leaves_a_gap_and_not_an_error(self):
        api = FakeAPI()
        api.current = line("current")
        api.evicted = line("dying")
        self.assertEqual(collector.collect(self.db, api), [])
        api.evicted = HTTPError("https://irrelevant", 404, "pod deleted", HTTPMessage(), None)
        self.assertEqual(collector.collect(self.db, api), ["current log read: HTTP 404"])
        api.evicted = HTTPError("https://irrelevant", 400, "container not found", HTTPMessage(), None)
        for _ in range(2):
            self.assertEqual(collector.collect(self.db, api), [])
        problems = collector.open_issues(self.db, datetime.now(timezone.utc))
        self.assertEqual(problems, {"previous log unavailable": 1})
        self.assertFalse(collector.incomplete(problems))
        self.assertEqual([name for name, *_ in api.calls].count("evicted"), 3)
        # The gap starts at the last line that was read.
        self.assertEqual(self.db.execute("SELECT start_s FROM issues").fetchone(), (int(NOW.timestamp()),))
        api.current = HTTPError("https://irrelevant", 503, "unavailable", HTTPMessage(), None)
        self.assertIn("no current router logs", collector.collect(self.db, api))

    def test_missing_logs_only_affect_dates_after_the_pod_was_created(self):
        api = FakeAPI()
        api.created = "2026-11-10T00:00:00Z"
        api.restart = 1
        api.previous = HTTPError("https://irrelevant", 400, "previous terminated container not found", HTTPMessage(), None)
        self.assertEqual(collector.collect(self.db, api), [])
        api.restart = 5
        api.previous = b""
        self.assertEqual(collector.collect(self.db, api), [])
        created = datetime(2026, 11, 10, tzinfo=timezone.utc)
        self.assertEqual(collector.coverage(self.db, created - timedelta(days=9), created), {})
        self.assertEqual(collector.coverage(self.db, created, created + timedelta(days=1)),
                         {"previous log unavailable": 1, "skipped container logs": 1})

    def test_issues_are_listed_and_resolved_for_good(self):
        def command(*args):
            return subprocess.run([sys.executable, "-B", str(collector.__file__), "issues", "--data-dir", str(self.directory), *args],
                                  capture_output=True, text=True, timeout=20)

        row = b'{"event":"native_usage",'
        with self.db:
            self.assertEqual(collector.ingest(self.db, row, NOW), "invalid")
        self.assertTrue(collector.incomplete(collector.open_issues(self.db, NOW)))
        issue, = json.loads(command().stdout)
        self.assertEqual((issue["kind"], issue["start"], issue["end"]),
                         ("invalid usage · invalid JSON usage record", "2026-11-19T00:00:00+00:00", "2026-11-19T00:00:01+00:00"))
        self.assertEqual(json.loads(command("--resolve", issue["digest"]).stdout), [])
        with self.db:
            self.assertEqual(collector.ingest(self.db, row, NOW), "invalid")
        self.assertEqual(collector.open_issues(self.db, NOW), {})
        repeated = command("--resolve", issue["digest"])
        self.assertEqual((repeated.returncode, repeated.stderr), (2, "cost-ui: no open issue has this digest\n"))

    def test_price_errors_name_the_entry(self):
        pricing = collector.load_renderer(collector.RENDERER)
        table = self.directory / "prices.json"
        for text, parts in [('{"cloud": {"model": {"2026-13-01": {}}}}', ["cloud/model", "2026-13-01"]),
                            ('{\n"cloud": oops}', ["price table", "line 2"]), ('{"cloud": []}', ["price table"])]:
            table.write_text(text)
            with self.assertRaises(ValueError) as caught:
                pricing.read_prices(table)
            for part in parts:
                self.assertIn(part, collector.error_kind(caught.exception))
        # Other messages may repeat logged values.
        self.assertEqual(collector.error_kind(ValueError("private")), "ValueError")
        failed = subprocess.CalledProcessError(1, "render", stderr=b"Traceback\nKeyError: 'private'\n")
        self.assertEqual(collector.error_kind(failed), "renderer exit 1")

    def test_silent_clients_are_disconnected(self):
        with patch.object(collector.Handler, "timeout", .2), \
                collector.Dashboard(("127.0.0.1", 0), collector.Handler) as server:
            Thread(target=server.serve_forever, daemon=True).start()
            try:
                for request, answer in [(b"", b""), (b"GET /missing HTTP/1.0\r\n\r\n", b"HTTP/1.0 404")]:
                    with socket.create_connection(server.server_address, timeout=5) as link:
                        link.sendall(request)
                        with link.makefile("rb") as stream:
                            self.assertEqual(stream.read()[:12], answer)
            finally:
                server.shutdown()

    def test_render_filters_month_and_preserves_snapshot_on_failure(self):
        api = FakeAPI()
        api.current = line("current") + line("last-month", NOW - timedelta(days=30))
        self.assertEqual(collector.collect(self.db, api), [])
        report = self.directory / "index.html"
        pricing = collector.load_renderer(ROOT / "scripts/cost-report.py")
        rate_path = self.directory / "prices.json"
        rate_path.write_text(json.dumps({"cloud": {"model": {
            "2026-11-01": dict.fromkeys(collector.COUNTS[3:], 2),
        }}}))
        cache = collector.LiveUsage()
        cache.refresh(self.db, pricing, pricing.read_prices(rate_path), NOW)
        with patch.object(collector, "REPORT", report):
            collector.render_cache(cache, pricing, NOW)
            first = report.read_text()
            self.assertIn('<div class="amount">$0.002</div>', first)
            self.assertIn("1 request · 1 attempt", first)
            with (patch.object(pricing, "write_html", side_effect=RuntimeError),
                  self.assertRaises(RuntimeError)):
                collector.render_cache(cache, pricing, NOW)
            self.assertEqual(report.read_text(), first)
            self.assertEqual(sorted(path.name for path in self.directory.iterdir()),
                             ["index.html", "prices.json", "usage.sqlite3"])

    def test_http_distinguishes_ready_incomplete_stale_and_unavailable(self):
        report = self.directory / "index.html"
        report.write_text("<main>Report</main>")

        prices = self.directory / "prices.json"
        prices.write_text("{}")

        errors = io.StringIO()

        def fetch(refresh, path="/"):
            handler = object.__new__(collector.Handler)
            handler.server = SimpleNamespace(refresh=refresh)
            handler.path = path
            handler.command = "GET"
            handler.wfile = io.BytesIO()
            response = []
            headers = {}
            handler.send_response = response.append
            handler.send_header = headers.__setitem__
            handler.end_headers = lambda: None
            with patch.multiple(collector, REPORT=report, DATA=self.directory, PRICE_TABLE=prices,
                                RENDERER=ROOT / "scripts/cost-report.py"), patch("sys.stderr", errors):
                handler.do_GET()
            return response[0], handler.wfile.getvalue().decode(), headers

        now = datetime.now(timezone.utc)
        ready = fetch(collector.Refresh(now, True))
        self.assertEqual(ready[0], 200)
        self.assertIn("Last refreshed", ready[1])
        api = FakeAPI()
        api.current = line("inside") + line("day-after", NOW + timedelta(days=1))
        self.assertEqual(collector.collect(self.db, api), [])
        day = NOW.date().isoformat()
        response, body, _ = fetch(collector.Refresh(now, True), f"/?start={day}&end={day}")
        self.assertEqual(response, 200)
        self.assertIn("1 request · 1 attempt", body)
        _, body, _ = fetch(collector.Refresh(), f"/?start={day}&end={day}")
        self.assertIn("The first collection has not finished yet.", body)
        self.assertNotIn("<time data-local", body)

        # Without a usable range the page keeps the current figures and the submitted dates.
        report.write_text("<main><!--live-status-->Report<!--live-dates--></main>")
        for query, values in [("start=2026-12-20&end=2026-12-01", ("2026-12-20", "2026-12-01")),
                              ('start="><b>&end=2026-12-01', ("&quot;&gt;&lt;b&gt;", "2026-12-01"))]:
            response, body, headers = fetch(collector.Refresh(now, True), "/?" + query)
            self.assertEqual(response, 400)
            for part in ("<aside>Choose a valid start date", "Report", 'class="report-dates"', *(f'value="{v}"' for v in values)):
                self.assertIn(part, body)
            self.assertNotIn("Retry-After", headers)
        with patch.object(collector, "RANGE_SLOTS", BoundedSemaphore(1)) as slots:
            slots.acquire()
            response, body, headers = fetch(collector.Refresh(now, True), f"/?start={day}&end={day}")
        self.assertEqual((response, headers["Retry-After"]), (503, "5"))
        self.assertIn(f'value="{day}"', body)
        self.assertEqual(errors.getvalue(), "")
        prices.write_text('{"cloud": {"model": {"2026-13-01": {}}}}')
        response, body, _ = fetch(collector.Refresh(now, True), f"/?start={day}&end={day}")
        self.assertEqual(response, 503)
        self.assertIn("could not be generated", body)
        self.assertEqual(errors.getvalue(), "cost-ui: range report failed (renderer exit 2, "
                                            "invalid rates for cloud/model on 2026-13-01)\n")
        report.write_text("<main>Report</main>")
        for refresh in (collector.Refresh(now, False),
                        collector.Refresh(now - collector.STALE_AFTER - timedelta(seconds=1), True)):
            response, body, _ = fetch(refresh)
            self.assertEqual(response, 503)
            self.assertIn("Collection is stale or incomplete", body)
            self.assertIn('class="period stale"', body)
            self.assertIn("Report", body)
        _, body, _ = fetch(collector.Refresh(now - timedelta(hours=3), True))
        self.assertEqual(re.findall(r"[0-9,]+ [a-z]+ ago", body), ["3 h ago"])
        response, body, headers = fetch(collector.Refresh())
        self.assertEqual(response, 503)
        self.assertIn("API costs unavailable", body)
        scripts = re.findall(r'<script id="appearance-script">(.*?)</script>', body, re.S)
        self.assertEqual(len(scripts), 1)
        digest = base64.b64encode(hashlib.sha256(scripts[0].encode()).digest()).decode()
        policy = headers["Content-Security-Policy"]
        for part in (f"script-src 'sha256-{digest}'", "form-action 'self'", "frame-ancestors 'none'", "base-uri 'none'"):
            self.assertIn(part, policy)
        self.assertIn('class="appearance"', body)
