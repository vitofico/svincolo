#!/usr/bin/env python3
"""Collect API usage from router pods and serve the monthly report locally."""

import argparse
import base64
import hashlib
import json
import importlib.util
import io
from contextlib import closing, redirect_stdout
from threading import BoundedSemaphore
import os
import signal
import sqlite3
import ssl
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from http.client import HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from urllib.error import HTTPError
from urllib.parse import parse_qs, quote, urlencode, urlsplit
from urllib.request import Request, urlopen


# Also support loading this script as a library from the source checkout.
if __name__ != "__main__" and str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))
import spend

SA = Path("/var/run/secrets/kubernetes.io/serviceaccount")
DATA = Path("/data")
REPORT = DATA / "index.html"
PRICE_TABLE = Path("/config/prices.json")
RENDERER = Path(__file__).with_name("cost-report.py")
if not RENDERER.exists():
    RENDERER = Path(__file__).resolve().parents[2] / "scripts" / "cost-report.py"
POLL_SECONDS = 30
OVERLAP = timedelta(minutes=2)
STALE_AFTER = timedelta(seconds=90)
# An existing snapshot may carry the previous fixed script until collection succeeds.
APPEARANCE_HASHES = (
    "eAtqB23/zxE4+3kwNPkM5UMH2IY18Ingq9j7OtGRE3I=",
    "IfqjIpuZCGjeAmvOHn7KmhtiyEhSe/fAz7r42wxTpZk=",
    "FNFS2xALCUle7VHXdIbUyciD6iceddR0v88le/QhoOc=",
)
EVENTS = ("managed_chat_usage", "native_usage")
EVENT_MARKERS = tuple(f'"{event}"'.encode() for event in EVENTS)
COUNTS = (
    "timestamp_s", "attempts", "known_attempts", "input_tokens",
    "cache_read_input_tokens", "cache_creation_input_tokens", "output_tokens",
)
PRUNED = "pruned history"  # Kind and digest of the one row that marks deleted usage.
UTC = timezone.utc


class Kubernetes:
    def __init__(self, namespace, selector, container):
        self.namespace = quote(namespace, safe="")
        self.selector = selector
        self.container = container
        host = os.environ["KUBERNETES_SERVICE_HOST"]
        if ":" in host:
            host = f"[{host}]"
        port = os.environ.get("KUBERNETES_SERVICE_PORT_HTTPS", "443")
        self.endpoint = f"https://{host}:{port}"
        self.tls = ssl.create_default_context(cafile=SA / "ca.crt")

    def get(self, path, **params):
        token = (SA / "token").read_text().strip()
        url = f"{self.endpoint}/api/v1/namespaces/{self.namespace}/{path}"
        request = Request(f"{url}?{urlencode(params)}",
                          headers={"Authorization": f"Bearer {token}"})
        return urlopen(request, context=self.tls, timeout=10)

    def pods(self):
        cursor = ""
        while True:
            query = {"labelSelector": self.selector, "limit": 100}
            if cursor:
                query["continue"] = cursor
            with self.get("pods", **query) as response:
                page = json.load(response)
            yield from page["items"]
            cursor = page.get("metadata", {}).get("continue")
            if not cursor:
                return

    def logs(self, name, previous, since):
        query = {
            "container": self.container,
            "timestamps": "true",
            "previous": "true" if previous else "false",
        }
        if since:
            query["sinceTime"] = since
        return self.get(f"pods/{quote(name, safe='')}/log", **query)


def connect(path):
    db = sqlite3.connect(path)
    db.executescript("""
        CREATE TABLE IF NOT EXISTS usage (
            request_id TEXT PRIMARY KEY,
            timestamp_s INTEGER NOT NULL,
            event TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS usage_timestamp ON usage(timestamp_s);
        CREATE TABLE IF NOT EXISTS issues (
            digest TEXT PRIMARY KEY,
            kind TEXT NOT NULL,
            start_s INTEGER NOT NULL,
            end_s INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS history_epoch (generation INTEGER NOT NULL);
        INSERT INTO history_epoch SELECT 0 WHERE NOT EXISTS (SELECT 1 FROM history_epoch);
        CREATE TRIGGER IF NOT EXISTS invalidate_after_delete AFTER DELETE ON usage
            BEGIN UPDATE history_epoch SET generation = generation + 1; END;
        CREATE TRIGGER IF NOT EXISTS invalidate_after_update AFTER UPDATE ON usage
            BEGIN UPDATE history_epoch SET generation = generation + 1; END;
        CREATE TABLE IF NOT EXISTS streams (
            uid TEXT NOT NULL,
            generation INTEGER NOT NULL,
            latest TEXT,
            previous_done INTEGER NOT NULL,
            PRIMARY KEY (uid, generation)
        );
    """)
    return db


def _normalized(body):
    if not any(marker in body for marker in EVENT_MARKERS):
        return None
    try:
        source = json.loads(body)
    except (ValueError, RecursionError) as error:
        raise ValueError("invalid JSON usage record") from error
    return load_renderer(RENDERER).decode_event(source)


def note_issue(db, kind, start, end, key):
    # A digest makes overlapping polls idempotent without keeping raw rejected data.
    digest = hashlib.sha256(key).hexdigest()
    db.execute("INSERT OR IGNORE INTO issues VALUES (?, ?, ?, ?)",
               (digest, kind, start, end))


def ingest(db, body, logged):
    try:
        event = _normalized(body)
    except ValueError as exc:
        # The decoder only raises fixed reason strings, never field values.
        stamp = int(logged.timestamp())
        note_issue(db, "invalid usage · " + str(exc), stamp, stamp + 1, f"invalid:{stamp}:".encode() + body)
        return "invalid"
    if event is None:
        return "ignored"
    canonical = json.dumps(event, sort_keys=True, separators=(",", ":"))
    inserted = db.execute("INSERT OR IGNORE INTO usage VALUES (?, ?, ?)",
                          (event["request_id"], event["timestamp_s"], canonical))
    if inserted.rowcount:
        return "accepted"
    previous, = db.execute("SELECT event FROM usage WHERE request_id = ?",
                           (event["request_id"],)).fetchone()
    if previous == canonical:
        return "duplicate"
    original = load_renderer(RENDERER).decode_event(json.loads(previous))
    if event == original:
        return "duplicate"
    # A previous collector could see a v2 log during a rolling upgrade and
    # retain only its v1 fields. Enrich that projection once, only when every
    # previously stored measurement and identity field is an exact match.
    if ("schema_version" not in original and event.get("schema_version") == 2
            and all(event.get(k) == v for k, v in original.items())):
        db.execute("UPDATE usage SET event = ? WHERE request_id = ?", (canonical, event["request_id"]))
        return "enriched"
    stamps = (event["timestamp_s"], original["timestamp_s"])
    note_issue(db, "conflicting usage", min(stamps), max(stamps) + 1, b"conflict:" + canonical.encode())
    return "conflict"


def coverage(db, start, end):
    return dict(db.execute("""
        SELECT kind, COUNT(*) FROM issues WHERE start_s < ? AND end_s > ? GROUP BY kind
    """, (int(end.timestamp()), int(start.timestamp()))))


def incomplete(problems):
    return any(kind not in ("previous log unavailable", PRUNED) for kind in problems)


def warnings(problems):
    texts = {"previous log unavailable": "Historical coverage uncertain · {} earlier container logs unavailable.",
             PRUNED: "Records from these dates were pruned. The totals are incomplete."}
    return [texts[k].format(n) if k in texts else f"Incomplete usage · {k} ({n})."
            for k, n in sorted(problems.items())]


def collect_stream(db, api, name, uid, generation, previous, *, created=0, terminated=False):
    """Read one container log. Return whether it was still there."""
    cursor, done = db.execute(
        "SELECT latest, previous_done FROM streams WHERE uid = ? AND generation = ?",
        (uid, generation),
    ).fetchone() or (None, False)
    if done:
        return False
    latest = datetime.fromisoformat(cursor) if cursor else None
    since = (latest - OVERLAP).isoformat() if latest and not previous else None
    gone = False
    try:
        response = api.logs(name, previous, since)
    except HTTPError as error:
        # The kubelet answers 400 once the earlier container's log is gone,
        # as after a node reboot or an eviction: nothing is left to read, now or later.
        if not ((previous or terminated) and error.code == 400):
            raise
        # Without a cursor the missing log can start as early as the pod.
        note_issue(db, "previous log unavailable", int(latest.timestamp()) if latest else created,
                   int(datetime.now(UTC).timestamp()) + 1, f"gap:{uid}:{generation}".encode())
        gone = True
        response = io.BytesIO()
    with db, response:
        for line in response:
            stamp, separator, body = line.partition(b" ")
            try:
                logged = datetime.fromisoformat(stamp.decode("ascii").replace("Z", "+00:00"))
                if not separator or logged.tzinfo is None:
                    raise ValueError
            except ValueError:
                # Recover the embedded usage time without moving the stream cursor.
                ingest(db, line if line.lstrip().startswith(b"{") else body, datetime.now(UTC))
                continue
            if latest is None or logged > latest:
                latest = logged
            ingest(db, body, logged)
        db.execute("""
            INSERT INTO streams VALUES (?, ?, ?, ?)
            ON CONFLICT(uid, generation) DO UPDATE SET
                latest = excluded.latest,
                previous_done = MAX(previous_done, excluded.previous_done)
        """, (uid, generation, latest.isoformat() if latest else None, int(previous or gone)))
    return not gone


def collect(db, api):
    errors = set()
    observed = False
    for pod in api.pods():
        metadata = pod["metadata"]
        stamp = metadata.get("creationTimestamp")
        created = int(datetime.fromisoformat(stamp.replace("Z", "+00:00")).timestamp()) if stamp else 0
        statuses = pod.get("status", {}).get("containerStatuses", [])
        for status in statuses:
            if status["name"] != api.container:
                continue
            generation = status["restartCount"]
            state = status.get("state", {})
            # Kubernetes only retains the immediately preceding generation.
            last = db.execute("SELECT generation, latest FROM streams WHERE uid=? "
                              "ORDER BY generation DESC LIMIT 1", (metadata["uid"],)).fetchone()
            if last and generation > last[0] + 1:
                start = int(datetime.fromisoformat(last[1]).timestamp()) if last[1] else created
                with db:
                    note_issue(db, "skipped container logs", start, int(datetime.now(UTC).timestamp()) + 1,
                               f"skipped:{metadata['uid']}:{last[0]}:{generation}".encode())
            streams = []
            if generation:
                streams.append((generation - 1, True))
            if "running" in state or "terminated" in state:
                streams.append((generation, False))
            for ordinal, previous in streams:
                try:
                    found = collect_stream(db, api, metadata["name"], metadata["uid"], ordinal, previous,
                                           created=created, terminated="terminated" in state)
                    observed = observed or (found and not previous)
                except (OSError, HTTPException) as error:
                    stream = "previous" if previous else "current"
                    errors.add(f"{stream} log read: {error_kind(error)}")
    if not observed:
        errors.add("no current router logs")
    return sorted(errors)


def events_between(db, start, end):
    return (row[0] for row in db.execute(
        "SELECT event FROM usage WHERE timestamp_s >= ? AND timestamp_s < ? ORDER BY timestamp_s",
        (int(start.timestamp()), int(end.timestamp()))))


def render_to(db, start, end, period_args, output):
    with tempfile.TemporaryFile(dir=REPORT.parent, mode="w+", encoding="utf-8") as events:
        for line in events_between(db, start, end):
            events.write(line + "\n")
        events.seek(0)
        subprocess.run([sys.executable, "-B", RENDERER, "--html", *period_args, "--prices", PRICE_TABLE],
                       stdin=events, stdout=output, stderr=subprocess.PIPE, check=True, timeout=60)


def daily_totals(pricing, rates, lines):
    # Input comes from a SQLite table with a unique request_id constraint.
    days = {}
    for body, in lines:
        event = pricing.decode_event(json.loads(body))
        day = event["timestamp_s"] // 86400
        key = (event["caller"], event["provider"], event["upstream_model"], event.get("surface", "managed_chat"))
        groups = days.setdefault(day, {})
        if key not in groups:
            groups[key] = pricing.Totals()
        groups[key].add(pricing.price_event(event, rates))
    return days


class LiveUsage:
    """One cache per collector. New rows can arrive late for any open UTC day."""

    def __init__(self):
        self.days = {}
        self.signature = None
        self.last_row = 0

    def refresh(self, db, pricing, rates, now, recorded_at=None):
        windows = spend.windows(now)
        start = min(int(left.timestamp()) for left, _ in windows.values())
        end = int(windows["day"][1].timestamp())
        if recorded_at is not None:
            # Offline imports must exclude later same-day records from totals.
            end = min(end, recorded_at + 1)
        epoch, = db.execute("SELECT generation FROM history_epoch").fetchone()
        # Midnight or a reprice invalidates the cache, including historical tiers.
        signature = (start, end, epoch, rates)
        full = signature != self.signature
        high_water, = db.execute("SELECT COALESCE(MAX(rowid), 0) FROM usage").fetchone()
        if full:
            lines = db.execute("SELECT event FROM usage WHERE timestamp_s >= ? AND timestamp_s < ? AND rowid <= ?",
                               (start, end, high_water))
        elif high_water != self.last_row:
            lines = db.execute("SELECT event FROM usage WHERE rowid > ? AND rowid <= ? AND timestamp_s >= ? AND timestamp_s < ?",
                               (self.last_row, high_water, start, end))
        else:
            return False
        delta = daily_totals(pricing, rates, lines)
        if full:
            self.days = delta
        else:
            for day, added in delta.items():
                target = self.days.setdefault(day, {})
                for key, row in added.items():
                    if key not in target:
                        target[key] = row
                    else:
                        target[key].add(row)
        self.signature = signature
        self.last_row = high_water
        return full or bool(delta)

    def groups(self, pricing, start, end):
        result = {}
        for day, entries in self.days.items():
            if int(start.timestamp()) <= day * 86400 < int(end.timestamp()):
                for key, row in entries.items():
                    if key not in result:
                        result[key] = pricing.Totals()
                    result[key].add(row)
        return result


def recent_priced(db, pricing, rates, now):
    # Every hard-cap dispatch reads usage.json. Skip loading and publishing
    # recent IDs unless at least one policy actually uses reservations.
    try:
        limits = spend.read("limits.json")
        if not any((cap.get("reserve_micro_usd") or 0) > 0
                   for scope in spend.SCOPES for cap in limits[scope].values()):
            return []
    except FileNotFoundError:
        return []
    except (KeyError, AttributeError, TypeError) as error:
        raise ValueError("invalid spend policy") from error
    ids = []
    end = int(now.timestamp())
    for line, in db.execute("""SELECT event FROM usage
                              WHERE timestamp_s >= ? AND timestamp_s <= ?
                              ORDER BY timestamp_s DESC, rowid DESC LIMIT 2048""", (end - 600, end)):
        event = pricing.decode_event(json.loads(line))
        row = pricing.price_event(event, rates)
        if row.known_attempts and not row.unpriced_attempts and not row.unknown_usage_attempts:
            ids.append(event["request_id"])
    return ids


def publish_usage(db, now, pricing, *, cache=None, prices=None, recorded_at=None):
    if prices is None:
        prices = pricing.read_prices(PRICE_TABLE)
    cache = cache or LiveUsage()
    changed = cache.refresh(db, pricing, prices, now, recorded_at)
    periods = {}
    for period, (start, end) in spend.windows(now).items():
        groups = cache.groups(pricing, start, end)
        totals = {"provider": {}, "app": {}}
        token_counts = {}
        unknown = {}
        for (caller, provider, _, _surface), row in groups.items():
            for scope, name in [("app", caller), ("provider", provider)]:
                totals[scope][name] = totals[scope].get(name, 0) + row.known_cost_usd
            units = sum(getattr(row, k) for k in (*pricing.TOKEN_FIELDS, *pricing.IMAGE_FIELDS, "audio_input_tokens"))
            token_counts[caller] = token_counts.get(caller, 0) + units
            unknown[caller] = unknown.get(caller, 0) + row.unknown_usage_attempts
        periods[period] = {scope: {name: int(value * spend.UNIT) for name, value in amounts.items()}
                           for scope, amounts in totals.items()}
        periods[period].update(start=int(start.timestamp()), end=int(end.timestamp()),
                               app_tokens=token_counts, app_unknown=unknown)
    spend.atomic("usage.json", dict(recorded_at=int(now.timestamp()) if recorded_at is None else recorded_at,
                                     periods=periods, priced_request_ids=recent_priced(db, pricing, prices, now)))
    return changed


def render_cache(cache, pricing, now):
    # Render once from the same aggregates as the ledger. The dashboard thread
    # never prints responses to stdout, and all collector diagnostics use stderr.
    start, end = spend.windows(now)["month"]
    with tempfile.NamedTemporaryFile(dir=REPORT.parent, mode="w", encoding="utf-8", delete=False) as output:
        temporary = Path(output.name)
        try:
            with redirect_stdout(output):
                pricing.write_html(now.strftime("%Y-%m"), cache.groups(pricing, start, end), 0)
            output.flush()
            os.replace(temporary, REPORT)
        finally:
            temporary.unlink(missing_ok=True)


RANGE_SLOTS = BoundedSemaphore(2)


@dataclass(frozen=True)
class Refresh:
    rendered: datetime = None
    complete: bool = False
    notices: tuple = ()  # About the current month.
    failures: tuple = ()  # About the collector, shown with every date range.


class Dashboard(ThreadingHTTPServer):
    refresh = Refresh()


@lru_cache(maxsize=1)
def load_renderer(path):
    spec = importlib.util.spec_from_file_location("svincolo_pricing", path)
    if spec is None or spec.loader is None:
        raise ImportError(f"Unable to load renderer from {path}")
    renderer = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = renderer
    spec.loader.exec_module(renderer)
    return renderer


class Handler(BaseHTTPRequestHandler):
    timeout = 30  # A silent client must not keep its thread forever.

    def log_message(self, *_):
        pass

    def do_HEAD(self):
        self.do_GET()

    def do_GET(self):
        url = urlsplit(self.path)
        if url.path == "/favicon.ico":
            icon = RENDERER.with_name("favicon.ico").read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "image/x-icon")
            self.send_header("Content-Length", str(len(icon)))
            self.end_headers()
            if self.command == "GET":
                self.wfile.write(icon)
            return
        params = parse_qs(url.query, keep_blank_values=True)
        if url.path not in ("/", "/index.html"):
            self.send_error(404)
            return
        refresh = self.server.refresh
        now = datetime.now(UTC)
        status = 503
        problem = None
        busy = False
        page = None
        if refresh.rendered:
            try:
                page = REPORT.read_text(encoding="utf-8")
            except OSError:
                pass
        first = now.replace(day=1).date()
        last = now.date()
        shown = first, last
        notices = [*refresh.failures, *refresh.notices]
        if params:
            try:
                if set(params) != {"start", "end"} or any(len(v) != 1 for v in params.values()):
                    raise ValueError
                first, last = shown = tuple(datetime.strptime(params[k][0], "%Y-%m-%d").date() for k in ("start", "end"))
                if first > last:
                    raise ValueError
                start = datetime.combine(first, datetime.min.time(), UTC)
                end = datetime.combine(last + timedelta(days=1), datetime.min.time(), UTC)
            except (ValueError, OverflowError):
                # Keep what was submitted in the form, so that it can be corrected.
                shown = tuple(params.get(k, [day])[0] for k, day in zip(("start", "end"), shown))
                problem = 400, "Choose a valid start date and an end date on or after it."
        if params and not problem:
            busy = not RANGE_SLOTS.acquire(blocking=False)
            if busy:
                problem = 503, "Other reports are being generated. Try again in a few seconds."
        if params and not problem:
            try:
                with closing(sqlite3.connect(f"file:{DATA}/usage.sqlite3?mode=ro", uri=True)) as reader, tempfile.TemporaryFile(dir=REPORT.parent) as output:
                    render_to(reader, start, end, ["--dates", first.isoformat(), last.isoformat()], output)
                    output.seek(0)
                    notices = [*refresh.failures, *warnings(coverage(reader, start, end))]
                    page = output.read().decode()
            except (OSError, sqlite3.Error, subprocess.SubprocessError) as error:
                print(f"cost-ui: range report failed ({error_kind(error)})", file=sys.stderr, flush=True)
                problem = 503, "The report for these dates could not be generated. Check the collector log."
            finally:
                RANGE_SLOTS.release()
        if problem:
            notices.insert(0, problem[1] + (" The figures below are for the current month." if page else ""))
        message = ""
        if page is None:
            try:
                page = load_renderer(RENDERER).unavailable_html()
            except (OSError, ImportError, AttributeError):
                page = (
                    "<!doctype html><html lang=\"en\"><meta charset=\"utf-8\">"
                    "<meta name=\"color-scheme\" content=\"light dark\">"
                    "<link rel=icon href='favicon.ico?v=2'><title>API costs unavailable</title><main>"
                    "<h1>API costs unavailable</h1>"
                    "<p>The collector has yet to produce a report.</p></main></html>"
                )
        else:
            clock = f"{refresh.rendered:%Y-%m-%d %H:%M:%S UTC}" if refresh.rendered else ""
            if not refresh.rendered:
                message = "The first collection has not finished yet."
            elif refresh.complete and now - refresh.rendered <= STALE_AFTER:
                status = 200
                message = f"Last refreshed {clock}."
            else:
                message = f"Collection is stale or incomplete. Snapshot refreshed {clock}."
        blocked = []
        if os.environ.get("SVINCOLO_SPEND_DIR"):
            try:
                for text, refused in spend.alerts(spend.read("limits.json"), spend.read("usage.json")):
                    (blocked if refused else notices).append(text)
            except (ValueError, OSError, KeyError):
                notices.append("Current budget status unavailable.")
        hashes = APPEARANCE_HASHES
        try:
            renderer = load_renderer(RENDERER)
            digest = base64.b64encode(hashlib.sha256(renderer.REPORT_SCRIPT.encode()).digest()).decode()
            hashes = (digest, *hashes)
            page = renderer.render_live(page, *(shown if message else (None, None)),
                                        message, status != 200, notices, os.environ.get("ALIAS_EDITOR_URL"),
                                        refreshed_at=refresh.rendered, blocked=blocked)
        except (OSError, ImportError, AttributeError):
            status = 503
        if problem:
            status = problem[0]
        body = page.encode("utf-8")
        self.send_response(status)
        if busy:
            self.send_header("Retry-After", "5")
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Content-Security-Policy",
                         "default-src 'none'; img-src 'self'; style-src 'unsafe-inline'; "
                         "form-action 'self'; frame-ancestors 'none'; base-uri 'none'; "
                         "script-src " + " ".join(f"'sha256-{digest}'" for digest in hashes))
        self.end_headers()
        if self.command == "GET":
            self.wfile.write(body)


def error_kind(error):
    if isinstance(error, HTTPError):
        return f"HTTP {error.code}"
    if isinstance(error, subprocess.CalledProcessError):
        # The renderer ends with one line of fixed text and price labels. A traceback may hold more.
        reason = (error.stderr or b"").decode(errors="replace").strip().rpartition("\n")[2]
        detail = reason.removeprefix("cost-report: ") if reason.startswith("cost-report: ") else ""
        return f"renderer exit {error.returncode}" + (f", {detail}" if detail else "")
    if isinstance(error, ValueError) and isinstance(error, load_renderer(RENDERER).PriceError):
        return str(error)
    if isinstance(error, OSError) and error.errno is not None:
        return f"{type(error).__name__} (errno {error.errno})"
    return type(error).__name__


def retention(db, now, days, apply):
    if days < 1:
        raise ValueError("retain-days must be positive")
    first = min(left for left, _ in spend.windows(now).values())
    cutoff = min(now - timedelta(days=days), first)
    limit = int(cutoff.timestamp())
    result = dict(before=cutoff.isoformat(), applied=apply)
    with db:
        for table, condition in (("usage", "timestamp_s < ?"), ("issues", f"end_s < ? AND digest != '{PRUNED}'")):
            statement = f"FROM {table} WHERE {condition}"
            result[table], = db.execute("SELECT COUNT(*) " + statement, (limit,)).fetchone()
            if apply:
                db.execute("DELETE " + statement, (limit,))
        if apply and result["usage"]:
            db.execute("""INSERT INTO issues VALUES (?, ?, 0, ?)
                          ON CONFLICT(digest) DO UPDATE SET end_s = MAX(end_s, excluded.end_s)""",
                       (PRUNED, PRUNED, limit))
    return result


def list_issues(db):
    rows = db.execute("""SELECT digest, kind, start_s, end_s FROM issues
                         WHERE end_s > 0 AND digest != ? ORDER BY start_s, digest""", (PRUNED,))
    def utc(stamp):
        return datetime.fromtimestamp(min(stamp, load_renderer(RENDERER).MAX_TIMESTAMP), UTC).isoformat()
    return [dict(digest=digest, kind=kind, start=utc(start), end=utc(end)) for digest, kind, start, end in rows]


def resolve_issue(db, digest):
    """Keep the digest, so that reading the same log again does not reopen the issue."""
    with db:
        return db.execute("UPDATE issues SET start_s = 0, end_s = 0 WHERE digest = ? AND end_s > 0",
                          (digest,)).rowcount == 1


def import_logs(db, paths, now):
    counts = {}
    with db:
        for path in paths:
            with path.open("rb") as stream:
                for line in stream:
                    logged = now
                    try:
                        source = json.loads(line)
                        if isinstance(source, dict):
                            logged = datetime.fromtimestamp(load_renderer(RENDERER).timestamp(source), UTC)
                    except (ValueError, RecursionError, OverflowError, OSError):
                        pass
                    status = ingest(db, line, logged)
                    counts[status] = counts.get(status, 0) + 1
    return counts


def standalone():
    parser = argparse.ArgumentParser(description="Maintain an offline Svincolo ledger")
    commands = parser.add_subparsers(dest="command", required=True)
    ingest_parser = commands.add_parser("import-jsonl", help="ingest local router JSONL files")
    ingest_parser.add_argument("--data-dir", type=Path, required=True)
    ingest_parser.add_argument("--spend-dir", type=Path, required=True)
    ingest_parser.add_argument("--prices", type=Path, required=True)
    ingest_parser.add_argument("logs", nargs="+", type=Path)
    prune = commands.add_parser("prune", help="preview retention or apply it explicitly")
    prune.add_argument("--data-dir", type=Path, required=True)
    prune.add_argument("--retain-days", type=int, required=True)
    prune.add_argument("--apply", action="store_true")
    issues = commands.add_parser("issues", help="list open ledger issues or resolve one after reconciliation")
    issues.add_argument("--data-dir", type=Path, required=True)
    issues.add_argument("--resolve", metavar="DIGEST", help="stop this issue from blocking spending totals")
    args = parser.parse_args()
    now = datetime.now(UTC)
    database = args.data_dir / "usage.sqlite3"
    try:
        if args.command in ("prune", "issues"):
            if not database.exists():
                parser.exit(2, "cost-ui: usage database does not exist\n")
            with closing(connect(database)) as db:
                if args.command == "prune":
                    print(json.dumps(retention(db, now, args.retain_days, args.apply)))
                    return
                if args.resolve and not resolve_issue(db, args.resolve):
                    parser.exit(2, "cost-ui: no open issue has this digest\n")
                print(json.dumps(list_issues(db), indent=2, ensure_ascii=False))
            return
        args.data_dir.mkdir(parents=True, exist_ok=True)
        spend.DIR = args.spend_dir
        spend.initialize()
        pricing = load_renderer(RENDERER)
        rates = pricing.read_prices(args.prices)
        with closing(connect(database)) as db:
            stats = import_logs(db, args.logs, now)
            problems = open_issues(db, now)
            # Rereading old files must never make historical activity look current.
            recorded_at, = db.execute("SELECT MAX(timestamp_s) FROM usage WHERE timestamp_s <= ?",
                                      (int(now.timestamp()),)).fetchone()
            if recorded_at is None and db.execute("SELECT 1 FROM usage LIMIT 1").fetchone():
                problems["no usage at or before import time"] = 1
            recorded_at = recorded_at or 0
            complete = not incomplete(problems)
            if complete:
                publish_usage(db, now, pricing, prices=rates, recorded_at=recorded_at)
            print(json.dumps(dict(records=stats, recorded_at=recorded_at, published=complete, issues=problems)))
            if not complete:
                parser.exit(1)
    except (OSError, sqlite3.Error, OverflowError, ValueError) as error:
        # This runs on the operator's own terminal, so the full text can name paths and values.
        parser.exit(2, f"cost-ui: {error}\n")


def open_issues(db, now):
    first = min(left for left, _ in spend.windows(now).values())
    return coverage(db, first, now + timedelta(seconds=1))


class Collector:
    """The state that lasts between polls."""

    def __init__(self, db, api, dashboard, pricing, budgeting):
        self.db, self.api, self.dashboard = db, api, dashboard
        self.pricing, self.budgeting = pricing, budgeting
        self.cache = LiveUsage()
        self.rates = self.loaded = None

    def read_rates(self, now):
        """Keep the last valid table, so that a typo does not make hard caps refuse every call."""
        try:
            self.rates, self.loaded = self.pricing.read_prices(PRICE_TABLE), now
        except (OSError, ValueError) as error:
            if self.rates is None:
                raise
            return (f"Price table unusable · {error_kind(error)}. "
                    f"Using the rates loaded at {self.loaded:%Y-%m-%d %H:%M} UTC.")

    def poll(self):
        """Collect, publish and render once. Return the state for the log."""
        try:
            errors = collect(self.db, self.api)
            failures = [f"Collection problem · {error}." for error in errors]
            now = datetime.now(UTC)
            problems = open_issues(self.db, now)
            if incomplete(problems):
                errors.append("invalid or conflicting usage")
            outdated = self.read_rates(now)
            if outdated:
                failures.append(outdated)
            if self.budgeting and not errors:
                changed = publish_usage(self.db, now, self.pricing, cache=self.cache, prices=self.rates)
            else:
                changed = self.cache.refresh(self.db, self.pricing, self.rates, now)
            if changed or not REPORT.is_file():
                render_cache(self.cache, self.pricing, now)
            self.dashboard.refresh = Refresh(datetime.now(UTC), not errors, tuple(warnings(problems)), tuple(failures))
            state = "incomplete (" + ", ".join(errors) + ")" if errors else "ready"
            return f"{state}. {outdated}" if outdated else state
        except (OSError, HTTPException, KeyError, ValueError,
                sqlite3.Error, subprocess.SubprocessError) as error:
            self.cache = LiveUsage()  # A failed render must retry even when no new events arrive.
            reason = error_kind(error)
            self.dashboard.refresh = Refresh(self.dashboard.refresh.rendered,
                                             failures=(f"Collection failed · {reason}.",))
            return f"unavailable ({reason})"


def main():
    if len(sys.argv) > 1:
        standalone()
        return
    # As PID 1 in a container the default action of SIGTERM would be ignored.
    for number in (signal.SIGTERM, signal.SIGINT):
        signal.signal(number, lambda *_: sys.exit(0))
    namespace = os.environ.get("POD_NAMESPACE") or (SA / "namespace").read_text().strip()
    api = Kubernetes(
        namespace,
        os.environ.get("ROUTER_SELECTOR", "app.kubernetes.io/name=svincolo"),
        os.environ.get("ROUTER_CONTAINER", "svincolo"),
    )
    db = connect(DATA / "usage.sqlite3")
    dashboard = Dashboard((os.environ.get("DASHBOARD_BIND_ADDRESS", "127.0.0.1"), 8081), Handler)
    if REPORT.is_file():
        dashboard.refresh = Refresh(datetime.fromtimestamp(REPORT.stat().st_mtime, UTC))
    Thread(target=dashboard.serve_forever, daemon=True).start()
    budgeting = bool(os.environ.get("SVINCOLO_SPEND_DIR"))
    if budgeting:
        spend.initialize()
    collector = Collector(db, api, dashboard, load_renderer(RENDERER), budgeting)
    last_log = None
    while True:
        begin = time.monotonic()
        state = collector.poll()
        if last_log != state:
            print(f"cost-ui: {state}", file=sys.stderr, flush=True)
            last_log = state
        time.sleep(max(0, POLL_SECONDS - (time.monotonic() - begin)))


if __name__ == "__main__":
    main()
