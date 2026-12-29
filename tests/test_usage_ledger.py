"""Cross-consumer accounting checks. Only synthetic measurements and local files."""
import json
from email.message import Message
from datetime import timedelta
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

from test_cost_collector import NOW, FakeAPI, collector, line
from test_cost_report import SCRIPT, TOKEN_FIELDS, jsonl, usage


report = collector.load_renderer(SCRIPT)
spend = collector.spend


def rates(base=1):
    return dict.fromkeys(TOKEN_FIELDS, base)


def read_prices(row):
    return {("cloud", "model"): ([NOW.date().replace(day=1)], [report.parse_price(row)])}


class AccountingTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.db = collector.connect(self.root / "usage.sqlite3")
        self.addCleanup(self.db.close)
        directory = patch.object(spend, "DIR", self.root / "spend")
        directory.start()
        self.addCleanup(directory.stop)
        spend.initialize()

    def test_surface_pricing_and_per_unit_gap_counts(self):
        prices = read_prices({**rates(0), "image_input_tokens": 0, "image_output_tokens": 1})
        config = self.root / "router.toml"
        config.write_text('[[upstream]]\nname="cloud"\n[[route]]\nname="model"\n'
                          'upstream="cloud"\nsurfaces={chat="raw",images="raw"}\n')
        rows = list(report.preflight(config, prices, NOW.date()))
        self.assertEqual([r["status"] for r in rows], ["free", "priced"])
        units = usage("one", surface="images", event="native_usage", known_attempts=0, image_count=3)
        tokens = usage("two", surface="images", event="native_usage", image_input_tokens=2, image_output_tokens=3)
        row = report.price_event(units, {})
        row.add(report.price_event(tokens, {}))
        cards = report.price_repairs({("editor", "cloud", "model", "images"): row})
        self.assertEqual(cards.count("1 request with pricing gaps"), 2)

    def test_conflicts_and_invalid_usage_distinguished_from_noise(self):
        api = FakeAPI()
        api.current = b"startup\n" + line("ok", input_tokens=3) * 2 + line("ok", input_tokens=9)
        api.current += line("bad", known_attempts=5) + line("good")
        for _ in range(2):
            self.assertEqual(collector.collect(self.db, api), [])
            problems = collector.open_issues(self.db, NOW)
            self.assertTrue(collector.incomplete(problems))
            self.assertEqual(problems["conflicting usage"], 1)
            self.assertEqual(sum(problems.values()), 2)
        stored = [json.loads(e) for e, in self.db.execute("SELECT event FROM usage")]
        self.assertEqual([r["input_tokens"] for r in stored], [3, 1000])
        self.assertTrue(all("unexpected" not in e for e in stored))
        matching = [usage("ok", input_tokens=v) for v in (3, 3, 9)]
        with self.assertRaisesRegex(ValueError, "conflicting events"):
            report.summarize([[json.dumps(e) for e in matching]], None, {})
        for row in [usage("bad", known_attempts=5), usage("future", schema_version=97),
                    usage("bad split", cache_creation_5m_input_tokens=1, cache_creation_1h_input_tokens=0)]:
            with self.assertRaises(ValueError):
                report.summarize([[json.dumps(row)]], None, {})
            self.assertEqual(collector.ingest(self.db, json.dumps(row).encode(), NOW), "invalid")

    def test_upgrade_enriches_only_matching_legacy_projection(self):
        cache = collector.LiveUsage()
        base = usage("rollout", input_tokens=120, attempts=2, known_attempts=2)
        with self.db:
            self.db.execute("INSERT INTO usage VALUES (?, ?, ?)", ("rollout", base["timestamp_s"], json.dumps(base)))
        prices = read_prices({**rates(), "long_context": {"input_tokens_over": 100, **rates(2)}})
        collector.publish_usage(self.db, NOW, report, cache=cache, prices=prices)
        self.assertEqual(spend.read("usage.json")["periods"]["month"]["app"], {"editor": 0})
        part = dict(timestamp_s=base["timestamp_s"], **{**rates(0), "input_tokens": 60})
        full = dict(base, schema_version=2, route="low", attempt_usage=[part, part])
        def ingest(row):
            return collector.ingest(self.db, json.dumps(row).encode(), NOW)
        with self.db:
            self.assertEqual(ingest(dict(base, schema_version=2, input_tokens=130)), "conflict")
            self.assertEqual(ingest(full), "enriched")
            self.assertEqual(ingest(full), "duplicate")
            self.assertEqual(ingest(dict(full, route="changed")), "conflict")
        collector.publish_usage(self.db, NOW, report, cache=cache, prices=prices)
        self.assertEqual(spend.read("usage.json")["periods"]["month"]["app"], {"editor": 120})

    def test_unavailable_previous_log_annotates_history_once(self):
        api = FakeAPI()
        api.restart = 1
        setattr(api, "previous", HTTPError("https://example.invalid", 400, "no earlier log", Message(), None))
        api.current = line("new")
        clock = patch.object(collector, "datetime", wraps=collector.datetime)
        clock.start().now.return_value = NOW
        self.addCleanup(clock.stop)
        for _ in range(2):
            self.assertEqual(collector.collect(self.db, api), [])
            problems = collector.open_issues(self.db, NOW)
            self.assertFalse(collector.incomplete(problems))
            self.assertEqual(problems, {"previous log unavailable": 1})
        self.assertEqual(sum(prev for _, prev, _ in api.calls), 1)
        collector.publish_usage(self.db, NOW, report, prices=read_prices(rates()))
        self.assertEqual(spend.read("usage.json")["periods"]["month"]["app"], {"editor": 1000})

    def test_all_six_native_surfaces_and_managed_have_one_decoder(self):
        for i, surface in enumerate(["chat", "messages", "responses", "embeddings", "images", "transcriptions", "managed_chat"]):
            e = usage(str(i), schema_version=2, route="low", route_revision="a"*64, discarded="junk")
            if surface != "managed_chat":
                e.update(event="native_usage", surface=surface)
            if surface == "images":
                e.update(image_input_tokens=1, image_output_tokens=2)
            if surface == "transcriptions":
                e.update(audio_duration_ms=300)
            payload = json.dumps(e)
            decoded = report.decode_event(e)
            self.assertEqual(collector.ingest(self.db, payload.encode(), NOW), "accepted")
            stored, = self.db.execute("SELECT event FROM usage WHERE request_id = ?", (str(i),)).fetchone()
            self.assertEqual(json.loads(stored), decoded)
            self.assertNotIn("discarded", decoded)
            groups, _, _ = report.summarize([[payload]], None, {})
            self.assertEqual(list(groups)[0][-1], surface)

    def test_split_attempt_tiers_and_legacy_unknown(self):
        rate = read_prices({**rates(), "long_context": {"input_tokens_over": 100, **rates(2)}})
        for a, b, expected in [(60, 60, 120), (110, 10, 230)]:
            details = [dict(timestamp_s=int(NOW.timestamp()), mode="prompt",
                            **{**rates(0), "input_tokens": n}) for n in (a, b)]
            event = usage("two", attempts=2, known_attempts=2, input_tokens=a+b, attempt_usage=details)
            row = report.price_event(report.decode_event(event), rate)
            self.assertEqual(row.known_cost_usd * spend.UNIT, expected)
            self.assertEqual(row.unpriced_attempts, 0)
            event.pop("attempt_usage")
            self.assertEqual(report.price_event(report.decode_event(event), rate).unpriced_attempts, 2)
        with self.assertRaisesRegex(ValueError, "breakdown"):
            report.decode_event(usage("bad", attempt_usage=[{"timestamp_s": 0}]))
        item = usage("fallback", attempts=2, input_tokens=10,
                     attempt_usage=[{"timestamp_s": 0}, {"timestamp_s": int(NOW.timestamp()), **rates(0), "input_tokens": 10}])
        row = report.price_event(report.decode_event(item), rate)
        self.assertEqual(row.known_cost_usd * spend.UNIT, 10)
        self.assertEqual(row.unknown_usage_attempts, 1)

    def test_alias_grouping_reconciles(self):
        items = [json.dumps(usage(str(i), input_tokens=7, **labels))
                 for i, labels in enumerate([{}, dict(route="a", route_revision="first"),
                                             dict(route="a", route_revision="later"), dict(route="b")])]
        combined, _, _ = report.summarize([items], None, read_prices(rates()))
        split, _, _ = report.summarize([items], None, read_prices(rates()), by_route=True)
        self.assertEqual(len(combined), 1)
        self.assertEqual(len(split), 4)
        self.assertEqual(sum(x.known_cost_usd for x in split.values()),
                         sum(x.known_cost_usd for x in combined.values()))

    def test_flat_image_count_cannot_mix_with_token_pricing(self):
        rate = read_prices({"image_usd_per_unit": [{"size": "1024x1024", "quality": "high", "usd": "0.12"}]})
        event = usage("image", event="native_usage", surface="images", known_attempts=0,
                      image_count=2, image_quality="high", image_size="1024x1024")
        row = report.price_event(report.decode_event(event), rate)
        self.assertEqual(row.known_cost_usd * spend.UNIT, 240000)
        self.assertEqual(row.image_count, 2)
        self.assertEqual(row.unknown_usage_attempts, 0)
        self.assertEqual(report.price_event(report.decode_event(dict(event, image_quality="low")), rate).unpriced_attempts, 1)
        with self.assertRaises(ValueError):
            report.decode_event(dict(event, known_attempts=1, image_input_tokens=1, image_output_tokens=1))

    def test_lifetime_pricing_and_dimensions(self):
        price = read_prices(dict(rates(), cache_creation_5m_input_tokens=2, cache_creation_1h_input_tokens=5))
        e = usage("lifetime", cache_creation_input_tokens=7)
        self.assertEqual(report.price_event(report.decode_event(e), price).known_cost_usd * spend.UNIT, 7)
        e.update(cache_creation_5m_input_tokens=5, cache_creation_1h_input_tokens=2)
        self.assertEqual(report.price_event(report.decode_event(e), price).known_cost_usd * spend.UNIT, 20)
        variants = [dict(region=f"zone{n//2}", service_tier=str(n%2), rates=rates(n)) for n in range(4)]
        prices = read_prices({"variants": variants})
        for i, variant in enumerate(variants):
            event = report.decode_event(dict(e, **variant))
            self.assertEqual(report.price_event(event, prices).known_cost_usd * spend.UNIT, 7*i)
        self.assertEqual(report.price_event(report.decode_event(e), prices).unpriced_attempts, 1)

    def test_preflight_selected_categories(self):
        config = self.root / "router.toml"
        table = self.root / "prices.json"
        config.write_text('[[upstream]]\nname="cloud"\n' + ''.join(
            f'[[route]]\nname="{name}"\nupstream="cloud"\nsurfaces={{ {surface}="raw" }}\n'
            for name, surface in (("local", "chat"), ("artist", "images"), ("pending", "chat"), ("none", "chat"))))
        table.write_text(json.dumps({"cloud": {"local": {"2026-01-01": rates(0)},
                                               "pending": {"2027-01-01": rates()},
                                               "artist": {"2026-01-01": rates()}}}))
        args = [sys.executable, "-B", SCRIPT, "--prices", table, "--preflight", config, "--as-of", "2026-11-19"]
        result = subprocess.run(args, capture_output=True, check=True)
        self.assertEqual([r["status"] for r in json.loads(result.stdout)], ["free", "incompatible", "future", "missing"])
        self.assertEqual(subprocess.run([*args, "--fail-on", "missing"], capture_output=True).returncode, 1)
        config.write_text('[[upstream]]\nname="cloud"\n[[route]]\nupstream="cloud"\n')
        invalid = subprocess.run(args, capture_output=True)
        self.assertEqual(invalid.returncode, 2)
        self.assertIn(b"invalid route configuration", invalid.stderr)

    def test_daily_cache_handles_late_events_reprice_and_delete(self):
        cache = collector.LiveUsage()
        def publish(amount):
            changed = collector.publish_usage(self.db, NOW, report, cache=cache, prices=read_prices(rates(amount)))
            return changed, spend.read("usage.json")
        with self.db:
            collector.ingest(self.db, line("new").split(b" ", 1)[1], NOW)
        changed, original = publish(1)
        self.assertTrue(changed)
        self.assertEqual(original["priced_request_ids"], [])
        spend.atomic("limits.json", dict(app={}, provider={"cloud": dict(period="day", hard=2000, reserve_micro_usd=1)}))
        self.assertEqual(publish(1)[1]["priced_request_ids"], ["new"])
        spend.atomic("limits.json", dict(app={}, provider={}))
        self.assertEqual(publish(1), (False, original))
        with self.db:
            collector.ingest(self.db, line("late", NOW-timedelta(days=1)).split(b" ", 1)[1], NOW)
        _, later = publish(1)
        self.assertEqual(later["periods"]["month"]["app"]["editor"], 2000)
        self.assertEqual(later["periods"]["day"]["app"]["editor"], 1000)
        self.assertEqual(publish(2)[1]["periods"]["month"]["app"]["editor"], 4000)
        with self.db:
            self.db.execute("DELETE FROM usage WHERE request_id='late'")
        self.assertEqual(publish(1)[1], original)

    def test_replay_rotation_and_retention(self):
        recent = usage("recent", int(NOW.timestamp()), input_tokens=15)
        stale = usage("old", int((NOW-timedelta(days=120)).timestamp()), input_tokens=99)
        logs = [self.root / name for name in ("log.1", "log")]
        logs[0].write_text(jsonl(stale, recent))
        logs[1].write_text(jsonl(recent))
        self.assertEqual(collector.import_logs(self.db, logs, NOW), {"accepted": 2, "duplicate": 1})
        self.assertEqual(collector.import_logs(self.db, logs, NOW), {"duplicate": 3})
        self.assertEqual(collector.retention(self.db, NOW, 1, False)["usage"], 1)
        self.assertEqual(collector.retention(self.db, NOW, 1, True)["usage"], 1)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM usage").fetchone()[0], 1)
        table = self.root / "prices.json"
        table.write_text(json.dumps({"cloud": {"model": {"2026-01-01": rates()}}}))
        args = [sys.executable, "-B", str(collector.__file__), "import-jsonl", "--prices", table,
                "--spend-dir", spend.DIR, "--data-dir", self.root, logs[1]]
        logs[1].write_text(jsonl(recent, usage("future", 4102444800)))
        subprocess.run(args, capture_output=True, check=True)
        self.assertEqual(spend.read("usage.json")["recorded_at"], recent["timestamp_s"])

    def test_offline_snapshot_excludes_later_same_day_usage(self):
        spend.atomic("limits.json", {"app": {"editor": {"reserve_micro_usd": 1}}, "provider": {}})
        stamp = int(NOW.timestamp())
        for event in (usage("now", stamp, input_tokens=20), usage("future", stamp + 90, input_tokens=40)):
            collector.ingest(self.db, json.dumps(event).encode(), NOW)
        collector.publish_usage(self.db, NOW, report, prices=read_prices(rates()), recorded_at=stamp)
        state = spend.read("usage.json")
        self.assertEqual(state["periods"]["day"]["app_tokens"], {"editor": 20})
        self.assertEqual(state["priced_request_ids"], ["now"])

    def test_free_models_track_token_caps_and_unknowns(self):
        api = FakeAPI()
        api.current = (line("a", caller="one") + line("b", caller="two", input_tokens=5)
                       + line("missing", known_attempts=0, input_tokens=0, caller="two"))
        collector.collect(self.db, api)
        collector.publish_usage(self.db, NOW, report, prices=read_prices(rates(0)))
        state = spend.read("usage.json")
        self.assertEqual(state["periods"]["day"]["app_tokens"], {"one": 1000, "two": 5})
        self.assertEqual(state["periods"]["day"]["app_unknown"], {"one": 0, "two": 1})
        for name in ("one", "two"):
            spend.save(spend.revision(spend.read("limits.json")), "app", name, "day", "", "",
                       token_soft="100", token_hard="1000")
        alerts = list(spend.alerts(spend.read("limits.json"), state))
        self.assertEqual(len(alerts), 2)
        self.assertIn("hard token cap", alerts[0][0])
        self.assertIn("unknown usage", alerts[1][0])
