#!/usr/bin/env python3
"""Estimate monthly API costs from svincolo's JSONL logs."""

import argparse
import base64
import io
from pathlib import Path
from bisect import bisect_right
from collections import Counter, defaultdict
from contextlib import nullcontext
from dataclasses import dataclass, fields
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, localcontext
from fractions import Fraction
from html import escape
from typing import Optional
import csv
import json
import math
import re
import sys


TOKEN_FIELDS = (
    "input_tokens",
    "cache_read_input_tokens",
    "cache_creation_input_tokens",
    "output_tokens",
)


SURFACE_LABELS = {
    "managed_chat": "Managed Chat Completions",
    "chat": "Raw Chat Completions",
    "messages": "Anthropic Messages",
    "responses": "OpenAI Responses",
    "embeddings": "Embeddings",
    "transcriptions": "Audio transcriptions",
    "images": "Image generation",
}

IMAGE_FIELDS = ("image_input_tokens", "image_output_tokens")


class PriceError(ValueError):
    """Names the wrong entry of the price table. It only repeats the operator's own labels."""


def read_prices(path):
    with open(path, encoding="utf-8") as stream:
        try:
            table = json.load(stream, parse_float=Decimal, object_pairs_hook=unique_keys)
        except json.JSONDecodeError as error:
            raise PriceError(f"price table is not valid JSON at line {error.lineno}") from error
    prices = {}
    for provider, models in object_items(table):
        for model, history in object_items(models):
            entries = []
            for effective, rates in object_items(history):
                try:
                    day = date.fromisoformat(effective)
                    if day.isoformat() != effective:
                        raise ValueError
                    price = parse_price(rates)
                except (InvalidOperation, TypeError, ValueError) as error:
                    raise PriceError(f"invalid rates for {provider}/{model} on {effective}") from error
                entries.append((day, price))
            entries.sort()
            prices[provider, model] = (
                [day for day, _ in entries],
                [rates for _, rates in entries],
            )
    return prices


def unique_keys(pairs):
    """A template pasted as a second block must not silently replace the first one."""
    table = {}
    for key, value in pairs:
        if key in table:
            raise PriceError(f"duplicate key {key!r} in the price table. Merge both entries")
        table[key] = value
    return table


def object_items(value):
    if not isinstance(value, dict):
        raise PriceError("expected an object in the price table")
    return value.items()


def parse_rate(value, units=1_000_000):
    if isinstance(value, bool) or not isinstance(value, (str, int, Decimal)):
        raise ValueError("expected a decimal rate")
    amount = Decimal(value)
    if not amount.is_finite() or amount < 0:
        raise ValueError("expected a finite nonnegative rate")
    return Fraction(amount) / units


AUDIO_FIELDS = ("audio_input_tokens", "audio_duration_ms", "uploaded_audio_duration_ms")
CACHE_FIELDS = ("cache_creation_5m_input_tokens", "cache_creation_1h_input_tokens")
DIMENSIONS = ("region", "service_tier")
EVENTS = ("managed_chat_usage", "native_usage")
MAX_TIMESTAMP = 253402300799


@dataclass
class Price:
    rates: tuple = ()
    input_tokens_over: int = 0
    long_rates: tuple = ()
    audio_input_rate: Optional[Fraction] = None
    audio_duration_rate: Optional[Fraction] = None
    image_rates: tuple = ()
    cache_rates: tuple = ()
    image_units: Optional[dict] = None
    variants: Optional[dict] = None
    source: str = ""
    reviewed: str = ""

    def resolve(self, event):
        if self.variants is None:
            return self
        return self.variants.get(tuple(event.get(name) for name in DIMENSIONS))

    def cost(self, event):
        if self.image_units is not None:
            price = self.image_units.get((event.get("image_size"), event.get("image_quality")))
            if price is None or "image_count" not in event:
                return None
            return price * event["image_count"]
        if "image_count" in event:
            return None
        if not event["known_attempts"]:
            return Fraction(0)
        images = "image_input_tokens" in event
        if images and not self.image_rates:
            return None
        audio_input, duration, uploaded = (event.get(k) for k in AUDIO_FIELDS)
        measured = duration if duration is not None else uploaded
        if self.audio_duration_rate is not None:
            return None if measured is None else measured * self.audio_duration_rate
        if duration is not None or (uploaded is not None and audio_input is None):
            return None
        if audio_input is not None and self.audio_input_rate is None:
            return None
        tokens = [event[k] for k in TOKEN_FIELDS]
        rates = self.rates
        if self.long_rates and sum(tokens[:3]) > self.input_tokens_over:
            if event["known_attempts"] != 1:
                return None
            rates = self.long_rates
        cost = sum(token * rate for token, rate in zip(tokens, rates))
        if self.cache_rates and CACHE_FIELDS[0] in event:
            cost -= event["cache_creation_input_tokens"] * rates[2]
            cost += sum(event[k] * r for k, r in zip(CACHE_FIELDS, self.cache_rates))
        if audio_input is not None:
            cost += audio_input * self.audio_input_rate
        if images:
            cost += sum(event[k] * r for k, r in zip(IMAGE_FIELDS, self.image_rates))
        return cost

    def compatible(self, surface):
        if surface == "images":
            return bool(self.image_rates or self.image_units)
        if surface == "transcriptions":
            return self.audio_duration_rate is not None or self.audio_input_rate is not None
        return bool(self.rates)

    def is_free(self, surface=None):
        if surface == "images":
            return not any((*self.image_rates, *(self.image_units or {}).values()))
        if surface == "transcriptions":
            return not (self.audio_input_rate or self.audio_duration_rate)
        if surface is not None:
            return not any((*self.rates, *self.long_rates, *self.cache_rates))
        return not any((*self.rates, *self.long_rates, *self.cache_rates,
                        *self.image_rates, *(self.image_units or {}).values(),
                        self.audio_input_rate, self.audio_duration_rate))


def parse_price(value):
    rates = dict(object_items(value))
    source = rates.pop("source", "")
    reviewed = rates.pop("reviewed", "")
    if not isinstance(source, str) or not isinstance(reviewed, str):
        raise ValueError("invalid price metadata")
    if reviewed:
        date.fromisoformat(reviewed)
    if "variants" in rates:
        if set(rates) != {"variants"} or not isinstance(rates["variants"], list):
            raise ValueError("expected only a list of price variants")
        variants = {}
        for variant in rates["variants"]:
            if not isinstance(variant, dict) or set(variant) != {*DIMENSIONS, "rates"}:
                raise ValueError("variants require region, service_tier and rates")
            key = tuple(identifier(variant, name) for name in DIMENSIONS)
            if key in variants:
                raise ValueError("duplicate price variant")
            variants[key] = parse_units(variant["rates"])
        if not variants:
            raise ValueError("empty price variants")
        price = Price(variants=variants)
    else:
        price = parse_units(rates)
    price.source, price.reviewed = source, reviewed
    return price


def parse_units(value):
    rates = dict(object_items(value))
    if set(rates) == {"image_usd_per_unit"}:
        items = rates["image_usd_per_unit"]
        if not isinstance(items, list) or not items:
            raise ValueError("image unit prices must be a nonempty array")
        units = {}
        for item in items:
            if not isinstance(item, dict) or set(item) != {"size", "quality", "usd"}:
                raise ValueError("image price requires size, quality and usd")
            key = (identifier(item, "size"), identifier(item, "quality"))
            if key in units:
                raise ValueError("duplicate image rate")
            units[key] = parse_rate(item["usd"], 1)
        return Price(image_units=units)
    if set(rates) == {"audio_duration_usd_per_minute"}:
        return Price(audio_duration_rate=parse_rate(rates["audio_duration_usd_per_minute"], 60_000))
    if any(name in rates for name in IMAGE_FIELDS):
        if not all(name in rates for name in IMAGE_FIELDS) or "long_context" in rates:
            raise ValueError("image pricing requires both image token rates and text token rates")
        image_rates = tuple(parse_rate(rates.pop(name)) for name in IMAGE_FIELDS)
        return Price(parse_token_rates(rates), image_rates=image_rates)
    audio_input_rate = None
    if "audio_input_tokens" in rates:
        audio_input_rate = parse_rate(rates.pop("audio_input_tokens"))
    cache_rates = ()
    if any(k in rates for k in CACHE_FIELDS):
        if not all(k in rates for k in CACHE_FIELDS):
            raise ValueError("expected both cache lifetime rates")
        cache_rates = tuple(parse_rate(rates.pop(k)) for k in CACHE_FIELDS)
    if "long_context" not in rates:
        return Price(parse_token_rates(rates), audio_input_rate=audio_input_rate, cache_rates=cache_rates)
    if audio_input_rate is not None:
        raise ValueError("long-context pricing requires text token rates")
    long_context = dict(object_items(rates.pop("long_context")))
    threshold = count(long_context, "input_tokens_over")
    if threshold == 0:
        raise ValueError("input_tokens_over must be positive")
    del long_context["input_tokens_over"]
    return Price(parse_token_rates(rates), threshold, parse_token_rates(long_context), cache_rates=cache_rates)


def parse_token_rates(rates):
    if set(rates) != set(TOKEN_FIELDS):
        raise ValueError("expected all four token rates")
    return tuple(parse_rate(rates[key]) for key in TOKEN_FIELDS)


def count(event, name):
    value = event.get(name)
    if type(value) is not int or not 0 <= value < 2**64:
        raise ValueError(f"{name} must be a nonnegative integer")
    return value


def identifier(event, name):
    value = event.get(name)
    if not isinstance(value, str) or not value or len(value) > 1024:
        raise ValueError(f"{name} must be a nonempty string of at most 1024 characters")
    return value


def timestamp(source):
    value = count(source, "timestamp_s")
    if value > MAX_TIMESTAMP:
        raise ValueError("invalid timestamp")
    return value


def token_counts(source):
    counts = {name: count(source, name) for name in TOKEN_FIELDS}
    if any(k in source for k in CACHE_FIELDS):
        split = {k: count(source, k) for k in CACHE_FIELDS}
        if sum(split.values()) != counts["cache_creation_input_tokens"]:
            raise ValueError("inconsistent cache creation lifetime counts")
        counts.update(split)
    return counts


def attempt_details(event, items):
    if (event["event"] != "managed_chat_usage" or not isinstance(items, list)
            or not 1 <= len(items) <= 3 or len(items) != event["attempts"]):
        raise ValueError("invalid attempt breakdown")
    details = []
    for item in items:
        if not isinstance(item, dict):
            raise ValueError("invalid attempt row")
        part = {"timestamp_s": timestamp(item)}
        if item.get("mode") is not None:
            part["mode"] = identifier(item, "mode")
        if any(name in item for name in (*TOKEN_FIELDS, *CACHE_FIELDS)):
            part.update(token_counts(item))
        for name in DIMENSIONS:
            if name in item:
                part[name] = identifier(item, name)
        details.append(part)
    if (sum("input_tokens" in part for part in details) != event["known_attempts"]
            or any(sum(part.get(k, 0) for part in details) != event[k]
                   for k in (*TOKEN_FIELDS, *CACHE_FIELDS) if k in event)):
        raise ValueError("attempt breakdown does not match aggregate counts")
    return details


def decode_event(source):
    """Validate and retain only accounting fields. Ignore unrelated events."""
    if not isinstance(source, dict) or source.get("event") not in EVENTS:
        return None
    event = {"event": source["event"], "timestamp_s": timestamp(source)}
    if "schema_version" in source:
        event["schema_version"] = count(source, "schema_version")
        if event["schema_version"] not in (1, 2):
            raise ValueError("unsupported usage schema")
    for key in ("request_id", "caller", "provider", "upstream_model"):
        event[key] = identifier(source, key)
    for key in ("route", "route_revision", *DIMENSIONS):
        if key in source:
            event[key] = identifier(source, key)
    if event["event"] == "native_usage":
        surface = identifier(source, "surface")
        if surface not in SURFACE_LABELS or surface == "managed_chat":
            raise ValueError("unsupported native usage surface")
        event["surface"] = surface
    event["attempts"] = count(source, "attempts")
    known = event["known_attempts"] = count(source, "known_attempts")
    tokens = token_counts(source)
    if known > event["attempts"] or (not known and any(tokens.values())):
        raise ValueError("attempt counts are inconsistent with known usage")
    event.update(tokens)
    if "attempt_usage" in source:
        event["attempt_usage"] = attempt_details(event, source["attempt_usage"])
    for key in (*AUDIO_FIELDS, *IMAGE_FIELDS, "image_count"):
        if key in source:
            event[key] = count(source, key)
    audio_input, duration, uploaded = (event.get(name) for name in AUDIO_FIELDS)
    if event.get("surface") == "transcriptions" and known:
        if (all(x is None for x in (audio_input, duration, uploaded))
                or (duration is not None and (audio_input is not None or uploaded is not None))
                or (audio_input is None and any(tokens.values()))):
            raise ValueError("inconsistent transcription usage measurements")
    elif any(name in event for name in AUDIO_FIELDS):
        raise ValueError("audio measurements require known transcription usage")
    if event.get("surface") == "images" and known:
        if not all(name in event for name in IMAGE_FIELDS):
            raise ValueError("image usage requires image token counts")
    elif any(name in event for name in IMAGE_FIELDS):
        raise ValueError("image token counts require known image usage")
    if "image_count" in event:
        if (known or event["attempts"] != 1 or event.get("surface") != "images"
                or not event["image_count"]):
            raise ValueError("image units require a complete non-token image attempt")
        for key in ("image_size", "image_quality"):
            if key in source:
                event[key] = identifier(source, key)
    return event


@dataclass
class Totals:
    requests: int = 0
    attempts: int = 0
    known_attempts: int = 0
    unknown_usage_attempts: int = 0
    unpriced_attempts: int = 0
    input_tokens: int = 0
    cache_read_input_tokens: int = 0
    cache_creation_input_tokens: int = 0
    output_tokens: int = 0
    known_cost_usd: Fraction = Fraction(0)
    audio_input_tokens: int = 0
    audio_duration_ms: int = 0
    audio_token_attempts: int = 0
    audio_duration_attempts: int = 0
    uploaded_audio_duration_ms: int = 0
    uploaded_duration_attempts: int = 0
    upload_duration_priced_attempts: int = 0
    image_input_tokens: int = 0
    image_output_tokens: int = 0

    def __post_init__(self):
        self.gaps = set()
        self.gap_requests = Counter()
        self.image_count = 0

    def add(self, row):
        self.gaps.update(row.gaps)
        self.gap_requests += row.gap_requests
        self.image_count += row.image_count
        for field in fields(self):
            name = field.name
            setattr(self, name, getattr(self, name) + getattr(row, name))

    def columns(self):
        return [
            decimal_text(value) if isinstance(value, Fraction) else value
            for value in (getattr(self, field.name) for field in fields(self))
        ]


def decimal_text(value):
    # Render terminating token prices exactly and retain at least 28 significant
    # digits if conversion from a per-minute rate produces a recurring decimal.
    with localcontext() as context:
        context.prec = max(28, len(str(abs(value.numerator))) + value.denominator.bit_length())
        return format(Decimal(value.numerator) / Decimal(value.denominator), "f")


def utc_day(stamp):
    return datetime.fromtimestamp(stamp, timezone.utc).date()


def dated_price(prices, provider, model, day):
    dates, history = prices.get((provider, model), ((), ()))
    index = bisect_right(dates, day) - 1
    return history[index] if index >= 0 else None


def billing_unit(event):
    if "image_count" in event:
        return "images"
    if event.get("surface") == "images":
        return "image_tokens"
    if "audio_input_tokens" in event:
        return "audio_tokens"
    if event.get("surface") == "transcriptions":
        return "audio_duration"
    return "text_tokens"


def price_event(event, prices):
    """Price a normalized request exactly once, optionally resolving each attempt separately."""
    attempts = event["attempts"]
    known = 1 if "image_count" in event else event["known_attempts"]
    row = Totals(
        requests=1, attempts=attempts, known_attempts=known, unknown_usage_attempts=attempts - known,
        audio_token_attempts=known if "audio_input_tokens" in event else 0,
        audio_duration_attempts=known if "audio_duration_ms" in event else 0,
        uploaded_duration_attempts=known if "uploaded_audio_duration_ms" in event else 0,
        **{k: event.get(k, 0) for k in (*TOKEN_FIELDS, *AUDIO_FIELDS, *IMAGE_FIELDS)},
    )
    row.image_count = event.get("image_count", 0)
    for part in event.get("attempt_usage", (event,)):
        if part is not event:
            part = {**{k: event[k] for k in DIMENSIONS if k in event},
                    "attempts": 1, "known_attempts": int("input_tokens" in part), **part}
        day = utc_day(part["timestamp_s"])
        price = dated_price(prices, event["provider"], event["upstream_model"], day)
        measured = 1 if "image_count" in part else part["known_attempts"]
        if price is None:
            row.unpriced_attempts += part["attempts"]
            reason = "No dated rate"
        elif not measured:
            continue
        else:
            price = price.resolve(part)
            if price is None:
                reason = "Missing region or service tier rate"
            else:
                cost = price.cost(part)
                if cost is not None:
                    row.known_cost_usd += cost
                    if "uploaded_audio_duration_ms" in part and price.audio_duration_rate is not None:
                        row.upload_duration_priced_attempts += measured
                    continue
                reason = ("Ambiguous long-context tier" if price.long_rates and measured > 1
                          else "Incompatible billing unit")
            row.unpriced_attempts += measured
        if measured:
            row.gaps.add((day.isoformat(), reason, billing_unit(part)))
    row.gap_requests.update({(reason, unit) for _, reason, unit in row.gaps})
    return row


def summarize(paths, month, prices, date_range=None, by_route=False):
    groups = defaultdict(Totals)
    seen = {}
    malformed_lines = duplicates = 0
    for path in paths:
        source = (nullcontext(sys.stdin) if path == "-" else open(path, encoding="utf-8")
                  if isinstance(path, (str, Path)) else nullcontext(path))
        with source as stream:
            for line_number, line in enumerate(stream, 1):
                if not line.strip():
                    continue
                try:
                    raw = json.loads(line)
                except (ValueError, RecursionError):
                    malformed_lines += 1
                    continue
                if not isinstance(raw, dict) or raw.get("event") not in EVENTS:
                    continue
                try:
                    day = utc_day(timestamp(raw))
                    if month is not None and (day.year, day.month) != month:
                        continue
                    if date_range and not date_range[0] <= day <= date_range[1]:
                        continue
                    event = decode_event(raw)
                    request_id = event["request_id"]
                    signature = json.dumps(event, sort_keys=True, separators=(",", ":"))
                    if request_id in seen:
                        if seen[request_id] != signature:
                            raise ValueError("conflicting events for the same request_id")
                        duplicates += 1
                        continue
                    seen[request_id] = signature
                except (OverflowError, OSError, ValueError) as error:
                    label = path if isinstance(path, (str, Path)) else "input"
                    raise ValueError(f"{label}:{line_number}: {error}") from error
                caller = event["caller"]
                if by_route:
                    caller += f" · {event.get('route', 'unknown')} @{event.get('route_revision', 'unknown')}"
                group = (caller, event["provider"], event["upstream_model"], event.get("surface", "managed_chat"))
                groups[group].add(price_event(event, prices))
    return groups, malformed_lines, duplicates


def preflight(path, prices, day):
    """Inspect only routing labels. Never load key files or contact a provider."""
    import tomllib
    with open(path, "rb") as stream:
        try:
            config = tomllib.load(stream)
            upstreams = {u["name"]: u for u in config["upstream"]}
            routes = [(r, upstreams[r["upstream"]]) for r in config["route"]]
            if not routes:
                raise ValueError("no routes")
            for route, upstream in routes:
                identifier(route, "name")
                if not isinstance(route["surfaces"], dict) or not route["surfaces"]:
                    raise ValueError("missing surfaces")
                for record, names in [(route, ("upstream_model", *DIMENSIONS)), (upstream, ("provider",))]:
                    for key in names:
                        if key in record:
                            identifier(record, key)
        except (ValueError, KeyError, TypeError) as exc:
            raise ValueError("invalid route configuration, run the router configuration check") from exc
    for route, upstream in routes:
        provider = upstream.get("provider", upstream["name"])
        model = route.get("upstream_model", route["name"])
        price = dated_price(prices, provider, model, day)
        rates = price.resolve({**upstream, **route}) if price else None
        for surface in sorted(route["surfaces"]):
            if upstream.get("disabled"):
                status = "disabled"  # The router neither lists nor calls these routes.
            elif price is None:
                status = "future" if prices.get((provider, model), ([],))[0] else "missing"
            elif rates is None or not rates.compatible(surface):
                status = "incompatible"
            else:
                status = "free" if rates.is_free(surface) else "priced"
            yield dict(route=route["name"], provider=provider, model=model, surface=surface, status=status,
                       as_of=day.isoformat(), source=price.source if price else "", reviewed=price.reviewed if price else "")


def write_tsv(groups, output=None):
    writer = csv.writer(output if output is not None else sys.stdout, delimiter="\t", lineterminator="\n")
    writer.writerow(["scope", "caller", "provider", "upstream_model",
                     *(field.name for field in fields(Totals))])
    total = Totals()
    combined = defaultdict(Totals)
    for key, row in groups.items():
        combined[key[:3]].add(row)
    for group, row in sorted(combined.items()):
        writer.writerow(["group", *group, *row.columns()])
        total.add(row)
    writer.writerow(["total", "", "", "", *total.columns()])


def usd(row):
    """HTML with the cost to the cent, or to four digits below a dollar. The title has the exact value."""
    value = row.known_cost_usd
    if 0 < value < Fraction(1, 10_000):
        text = "&lt;$0.0001"
    else:
        places = 2
        if 0 < value < 1:
            places = 4
            while value * 10**places < 1000:
                places += 1
        whole, part = divmod(math.floor(value * 10**places + Fraction(1, 2)), 10**places)
        fraction = f"{part:0{places}d}".rstrip("0").ljust(2, "0")
        text = f"${whole:,}.{fraction}"
        if whole + Fraction(part, 10**places) == value:
            return text
    return f'<span title="${decimal_text(value)}">{text}</span>'


def coverage(row):
    if not row.attempts:
        return '<span class="status">No attempts recorded</span>'
    if row.unknown_usage_attempts or row.unpriced_attempts:
        return '<span class="status partial">Partial estimate</span>'
    return '<span class="status">Usage and prices recorded</span>'


def gaps(row):
    return (f"{row.unknown_usage_attempts:,} missing usage · "
            f"{row.unpriced_attempts:,} unpriced")


def counted(number, noun):
    return f"{number:,} {noun}{'' if number == 1 else 's'}"


def audio_seconds(milliseconds):
    seconds, remainder = divmod(milliseconds, 1000)
    return f"{seconds:,}.{remainder:03d} s audio"


def recorded_usage(surface, row):
    if surface == "images" and row.image_count and not row.image_input_tokens and not row.image_output_tokens:
        return counted(row.image_count, "image")
    if not row.known_attempts:
        return "Unknown"
    if surface == "embeddings":
        return f"{row.input_tokens:,} input tokens"
    if surface == "transcriptions":
        values = []
        if row.audio_token_attempts:
            values.extend((f"{row.input_tokens:,} text input tokens",
                           f"{row.audio_input_tokens:,} audio input tokens",
                           f"{row.output_tokens:,} text output tokens"))
        if row.audio_duration_attempts:
            values.append(f"{audio_seconds(row.audio_duration_ms)} reported by provider")
        if row.uploaded_duration_attempts:
            values.append(f"{audio_seconds(row.uploaded_audio_duration_ms)} uploaded")
        if row.upload_duration_priced_attempts:
            attempts = counted(row.upload_duration_priced_attempts, "attempt")
            values.append(f"{attempts} priced by upload duration")
        return "<br>".join(values)
    if surface == "images":
        values = [f"{row.input_tokens:,} text input tokens",
                  f"{row.image_input_tokens:,} image input tokens",
                  f"{row.output_tokens:,} text output tokens",
                  f"{row.image_output_tokens:,} image output tokens"]
        if row.image_count:
            values.append(counted(row.image_count, "image"))
        return "<br>".join(values)
    values = [f"{row.input_tokens:,} uncached input", f"{row.output_tokens:,} output"]
    if row.cache_read_input_tokens:
        values.append(f"{row.cache_read_input_tokens:,} cache read")
    if row.cache_creation_input_tokens:
        values.append(f"{row.cache_creation_input_tokens:,} cache write")
    return " · ".join(values)


def model_row(provider, model, surface, row):
    status = ""
    if row.unknown_usage_attempts or row.unpriced_attempts:
        status = f'<small class="partial">Partial estimate · {gaps(row)}</small>'
    state = "partial" if status else "complete"
    return f"""<tr data-provider="{escape(provider)}" data-requests="{row.requests}" data-cost="{decimal_text(row.known_cost_usd)}" data-coverage="{state}">
        <th scope="row">{escape(model)}<small>{escape(provider)}</small></th>
        <td class="api-detail">{SURFACE_LABELS[surface]}<small>{counted(row.requests, "request")} · {counted(row.attempts, "attempt")}</small></td>
        <td class="tokens">{recorded_usage(surface, row)}</td>
        <td class="amount">{usd(row)}{status}</td>
    </tr>"""


# Colors belong to API surfaces, so a legend keeps its meaning across months.
API_COLORS = {
    "chat": ("Raw chat", "light-dark(#366575, #70cedb)"),
    "managed_chat": ("Managed chat", "light-dark(#6f5c99, #bdaaff)"),
    "messages": ("Messages", "light-dark(#367561, #78c9b1)"),
    "responses": ("Responses", "light-dark(#28659a, #7fb7e3)"),
    "embeddings": ("Embeddings", "light-dark(#856222, #f3cc75)"),
    "transcriptions": ("Transcriptions", "light-dark(#a64b37, #ff957b)"),
    "images": ("Images", "light-dark(#985482, #e79bd8)"),
}

# The alias editor is deployed independently. Keep its browser preference in sync.
APPEARANCE_SCRIPT = """(() => {
  const choices = {
    appearance: ["system", "light", "dark"],
    background: ["original", "fork"],
  };
  const state = document.documentElement.dataset;
  const apply = (name, value) => {
    state[name] = choices[name].includes(value) ? value : choices[name][0];
  };
  const read = key => {
    try { return localStorage.getItem(key); } catch { return null; }
  };
  for (const name of Object.keys(choices))
    apply(name, read("svincolo-" + name));
  document.addEventListener("DOMContentLoaded", () => {
    const picker = document.querySelector(".appearance");
    for (const select of picker.querySelectorAll("select")) {
      const name = select.name;
      select.value = state[name];
      select.addEventListener("change", () => {
        apply(name, select.value);
        try { localStorage.setItem("svincolo-" + name, select.value); } catch {}
      });
    }
    picker.hidden = false;
  });
})();"""

APPEARANCE_CONTROL = """<div class="appearance" hidden>
<label>Appearance <select name="appearance"><option value="system">System</option><option value="light">Light</option><option value="dark">Dark</option></select></label>
<label>Background <select name="background"><option value="original">Original</option><option value="fork">Blue fork</option></select></label>
</div>"""


# Keep the exported report usable as a file, without any data requests.
REPORT_SCRIPT = APPEARANCE_SCRIPT + """
document.addEventListener("DOMContentLoaded", () => {
  for (const el of document.querySelectorAll("time[data-local]")) {
    el.insertAdjacentText("afterend", " · " + new Date(el.dateTime).toLocaleString() + " local");
  }
  const ago = s => s < 60 ? s + " s ago" : s < 3600 ? Math.floor(s / 60) + " min ago" :
    s < 86400 ? Math.floor(s / 3600) + " h ago" : Math.floor(s / 86400) + " d ago";
  const clock = document.querySelector("[data-snapshot]");
  if (clock) {
    const update = () => {
      const age = Math.max(0, Math.floor(Date.now()/1000 - Number(clock.dataset.snapshot)));
      clock.textContent = ago(age);
      if (age > 90) {
        clock.closest("p").classList.add("stale");
        clock.nextElementSibling.hidden = false;
      }
    };
    update();
    setInterval(update, 1000);
  }
  for (const button of document.querySelectorAll("[data-copy]")) {
    const template = button.closest("section").querySelector("textarea");
    const result = button.nextElementSibling;
    button.hidden = false;
    button.addEventListener("click", async () => {
      result.textContent = "";
      try {
        await navigator.clipboard.writeText(template.value);
        result.textContent = "Copied.";
      } catch {
        template.select();
        result.textContent = "Selected. Copy it with the keyboard or the context menu.";
      }
    });
  }
  const filters = document.getElementById("app-filters");
  if (!filters) return;
  const apps = [...document.querySelectorAll("#apps details")];
  const result = filters.querySelector("output");
  const apply = () => {
    const query = filters.elements.search.value.toLowerCase().trim();
    const provider = filters.elements.provider.value;
    const coverage = filters.elements.coverage.value;
    let count = 0, calls = 0, total = 0, partial = false;
    for (const app of apps) {
      const named = app.querySelector(".caller").textContent.toLowerCase().includes(query);
      let visible = false;
      for (const row of app.querySelectorAll("tbody tr")) {
        const d = row.dataset;
        row.hidden = !named || !!(provider && d.provider !== provider) ||
          !!(coverage && coverage !== d.coverage);
        if (!row.hidden) {
          visible = true;
          calls += Number(d.requests);
          total += Number(d.cost);
          partial ||= d.coverage === "partial";
        }
      }
      app.hidden = !visible;
      if (visible) count++;
    }
    result.textContent = count + " matching apps · " + calls + " calls · " +
      total.toLocaleString("en-US", {style:"currency", currency:"USD",
        maximumFractionDigits: total < 1 ? Math.min(10, 3 - Math.floor(Math.log10(total || 1))) : 2}) +
      " known subtotal" + (partial ? " (partial)" : "");
  };
  filters.addEventListener("input", apply);
  filters.addEventListener("reset", () => setTimeout(apply, 0));
  filters.addEventListener("submit", e => e.preventDefault());
  filters.hidden = false;
  apply();
});
"""


def ago(seconds):
    """Keep in sync with the live counter in REPORT_SCRIPT."""
    for unit, size in (("d", 86400), ("h", 3600), ("min", 60)):
        if seconds >= size:
            return f"{seconds // size} {unit} ago"
    return f"{max(0, seconds)} s ago"


def month_links(start, end, today):
    """Shortcuts for the two usual reports. The live page covers this month to date."""
    this_month = today.replace(day=1)
    last_day = this_month - timedelta(days=1)
    last_month = last_day.replace(day=1)
    links = []
    for label, href, dates in [("This month", "./", (this_month, today)),
                               ("Last month", f"?start={last_month}&amp;end={last_day}", (last_month, last_day))]:
        current = ' aria-current="true"' if (str(start), str(end)) == tuple(map(str, dates)) else ""
        links.append(f'<a href="{href}"{current}>{label}</a>')
    return '<nav class="months" aria-label="Report period">' + "".join(links) + "</nav>"


def render_live(page, start, end, status_message, stale, alerts, editor, refreshed_at=None, blocked=()):
    """Fill named live slots. An existing snapshot from before slots can still be served."""
    status = ""
    if status_message:
        age = ""
        if refreshed_at is not None:
            stamp = refreshed_at.astimezone(timezone.utc)
            elapsed = int((datetime.now(timezone.utc) - stamp).total_seconds())
            age = (f' <time data-local datetime="{stamp.isoformat()}" '
                   f'data-snapshot="{int(stamp.timestamp())}">{ago(elapsed)}</time>'
                   '<strong role="status" hidden> Stale snapshot. Refresh to check collection.</strong>')
        style = "period stale" if stale else "period"
        status = f'<p class="{style}">{escape(status_message)}{age} <a href="">Refresh</a></p>'
    notices = ("".join(f'<aside class="blocked">{escape(alert)}</aside>' for alert in blocked)
               + "".join(f'<aside>{escape(alert)}</aside>' for alert in alerts))
    selector = (f'<form class="report-dates" method="get"><label>From <input type="date" name="start" value="{escape(str(start))}" required></label> '
                f'<label>Through <input type="date" name="end" value="{escape(str(end))}" required></label> '
                f'<button>Show period</button>{month_links(start, end, datetime.now(timezone.utc).date())}</form>') if start and end else ""
    link = f'<a href="{escape(editor, quote=True)}">Aliases &amp; caps</a>' if editor else ""
    if "<!--live-status-->" in page:
        return (page.replace("<!--live-status-->", notices + status, 1)
                    .replace("<!--live-dates-->", selector, 1)
                    .replace("<!--live-editor-->", link, 1))
    # Legacy on-disk HTML during a rolling upgrade. Remove once unsupported.
    if "</nav>" in page:
        page = page.replace("</nav>", link + "</nav>", 1)
        link = ""
    return (page.replace("<main>", "<main>" + notices + status + link, 1)
                .replace("</header>", "</header>" + selector, 1))


def app_filters(groups):
    options = "".join(f'<option>{escape(name)}</option>' for name in sorted({k[1] for k in groups}))
    return f"""<form hidden id="app-filters" aria-label="Filter app models">
<label>Application <input name="search" type="search" placeholder="Find an app"></label>
<label>Provider <select name="provider"><option value="">All providers</option>{options}</select></label>
<label>Coverage <select name="coverage"><option value="">All estimates</option><option value="partial">Partial</option><option value="complete">Complete</option></select></label>
<button type="reset">Clear</button><output aria-live="polite"></output>
<small>Filters affect model rows and this subtotal. App summaries, charts and TSV show all activity.</small></form>"""


def price_repairs(groups):
    """One repair per provider/model/unit/reason across callers. Never synthesize prices."""
    missing = {}
    for (_, provider, model, _), row in groups.items():
        for reason, unit in {(b, c) for _, b, c in row.gaps}:
            days = [d for d, b, c in row.gaps if (b, c) == (reason, unit)]
            key = provider, model, unit, reason
            day, requests = missing.get(key, (min(days), 0))
            missing[key] = min(day, *days), requests + row.gap_requests[reason, unit]
    if not missing:
        return ""
    repairs = []
    for (provider, model, unit, reason), (day, requests) in sorted(missing.items()):
        rates = dict.fromkeys(TOKEN_FIELDS, "")
        if unit == "images":
            rates = {"image_usd_per_unit": [{"size": "", "quality": "", "usd": ""}]}
        elif unit == "image_tokens":
            rates.update(dict.fromkeys(IMAGE_FIELDS, ""))
        elif unit == "audio_tokens":
            rates["audio_input_tokens"] = ""
        elif unit == "audio_duration":
            rates = {"audio_duration_usd_per_minute": ""}
        if reason == "Missing region or service tier rate":
            rates = {"variants": [{"region": "", "service_tier": "", "rates": rates}]}
        template = json.dumps({provider: {model: {day: rates}}}, ensure_ascii=False, indent=2)
        repairs.append(f'<section><h3>{escape(provider)} · {escape(model)}</h3>'
                       f'<p>{escape(reason)} · {escape(unit.replace("_", " "))} · since {escape(day)}'
                       f' · {counted(requests, "request")} with pricing gaps</p>'
                       f'<label>Rate template for {escape(model)}<textarea readonly rows="{len(template.splitlines())}">{escape(template)}</textarea></label>'
                       f'<button type="button" data-copy hidden>Copy template<span class="sr"> for {escape(model)}</span></button>'
                       '<span role="status"></span></section>')
    return ('<section id="price-repairs" class="panel"><h2>Pricing gaps</h2>'
            '<p>Copy a template and fill in verified USD rates and dates. Merge into your price table. '
            'Missing measurements need usage data. A rate alone cannot resolve ambiguous tiers.</p>'
            + "".join(repairs) + '</section>')


def report_head(title):
    css = Path(__file__).with_name("cost-dashboard.css").read_text(encoding="utf-8")
    return f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<link rel="icon" href="favicon.ico?v=2"><title>{escape(title)}</title>
<script id="appearance-script">{REPORT_SCRIPT}</script><style>{css}</style></head>"""


def report_nav(section_links="", actions=""):
    return f"""<div class="top"><div class="nav-inner">
<a class="brand" href="#overview"><i class="mark" aria-hidden="true"></i>Svincolo</a>
<nav aria-label="Report sections">{section_links}<!--live-editor--></nav>
<div class="nav-actions">{APPEARANCE_CONTROL}{actions}</div></div></div>"""


def unavailable_html():
    return f"""{report_head("API costs unavailable")}
<body>{report_nav()}<main><!--live-status--><header id="overview" class="title-row"><div class="title-lockup"><h1>API costs unavailable</h1></div></header>
<aside>The collector has yet to produce a report.</aside></main></body></html>"""


def write_html(month, groups, malformed, *, period_label=None):
    total = Totals()
    apps = defaultdict(list)
    api_totals = defaultdict(Totals)
    caller_totals = defaultdict(Totals)
    for (caller, provider, model, surface), row in groups.items():
        apps[caller].append((provider, model, surface, row))
        caller_totals[caller].add(row)
        api_totals[surface].add(row)
        total.add(row)

    period = period_label or date.fromisoformat(month + "-01").strftime("%B %Y")
    export = io.StringIO()
    write_tsv(groups, export)
    encoded = base64.b64encode(export.getvalue().encode()).decode()
    ranked_surfaces = sorted(api_totals, key=lambda name: (-api_totals[name].known_cost_usd, name))
    by_cost = bool(total.known_cost_usd)
    basis = "known spend" if by_cost else "calls"
    if by_cost:
        amount = usd(total)
    elif not total.requests:
        amount = "No activity"
    elif total.unknown_usage_attempts or total.unpriced_attempts:
        amount = "Cost unknown" if not total.known_attempts else "Pricing incomplete"
    else:
        amount = "$0.00 · No fees"

    def percentage(row):
        if by_cost:
            return float(100 * row.known_cost_usd / total.known_cost_usd)
        return 100 * row.requests / total.requests if total.requests else 0

    stops, legend = [], []
    end = 0.0
    for name in ranked_surfaces:
        short, color = API_COLORS[name]
        share = percentage(api_totals[name])
        if share:
            stops.append(f"{color} {end:.5f}% {end + share:.5f}%")
            end += share
        legend.append(f'<a href="#api-{name}" style="--tone:{color}"><i class="dot"></i>'
                      f'<span>{short}</span><b>{share:.1f}%</b></a>')
    gradient = f"conic-gradient({', '.join(stops)})" if stops else "var(--line)"
    text_input = total.input_tokens + total.cache_read_input_tokens + total.cache_creation_input_tokens
    duration = total.audio_duration_ms + total.uploaded_audio_duration_ms
    has_duration = total.audio_duration_attempts or total.uploaded_duration_attempts
    duration_text = audio_seconds(duration).removesuffix(" audio") if has_duration else "—"
    audio_note = (f"{total.audio_input_tokens:,} audio input tokens" if total.audio_token_attempts
                  else counted(total.audio_duration_attempts + total.uploaded_duration_attempts, "measured clip"))
    completeness = not (total.unknown_usage_attempts or total.unpriced_attempts)
    coverage_text = ("Complete" if completeness else "Partial") if total.attempts else "No activity"
    sections = '<a href="#overview">Overview</a><a href="#apps">Apps</a><a href="#apis">APIs</a>'
    repairs = price_repairs(groups)
    unpriced = f"{total.unpriced_attempts:,} unpriced"
    if repairs:
        sections += '<a href="#price-repairs">Pricing gaps</a>'
        unpriced = f'<a href="#price-repairs">{unpriced}</a>'
    export_link = (f'<a class="export" download="svincolo-{month}.tsv" '
                   f'href="data:text/tab-separated-values;base64,{encoded}"><span aria-hidden="true">↓</span> Export TSV</a>')
    print(f"""{report_head(f"Svincolo · Usage & spend · {month}")}
<body>{report_nav(sections, export_link)}
<main><!--live-status--><header id="overview" class="title-row"><div class="title-lockup"><h1>Usage &amp; spend</h1><span class="fork-art" aria-hidden="true"></span></div>
<div class="period-stamp"><time datetime="{month}">{period}</time><small>UTC</small></div></header><!--live-dates-->
<section class="hero" aria-label="Spend and share by API">
<div class="hero-metric"><div class="label">Estimated spend · USD</div><div class="amount">{amount}</div>
<p class="activity">{counted(total.requests, "request")} · {counted(total.attempts, "attempt")} · {counted(len(apps), "app")}</p></div>
<div class="ring" style="background:{gradient}" aria-hidden="true"><div class="ring-core"><strong>{len(api_totals)}</strong>active APIs</div></div>
<div class="legend" aria-label="Share of {basis} by API"><span class="legend-title">{basis.capitalize()} by API</span>{''.join(legend)}</div>
</section>
<dl class="readings">
<div><dt>Text tokens</dt><dd>{text_input + total.output_tokens:,}</dd><small>{text_input:,} input · {total.output_tokens:,} output</small></div>
<div><dt>Cached input</dt><dd>{total.cache_read_input_tokens + total.cache_creation_input_tokens:,}</dd><small>{total.cache_read_input_tokens:,} read · {total.cache_creation_input_tokens:,} written</small></div>
<div><dt>Measured audio</dt><dd>{duration_text}</dd><small>{audio_note}</small></div>
<div><dt>Cost coverage</dt><dd>{coverage_text}</dd><small>{total.unknown_usage_attempts:,} missing usage · {unpriced}</small></div></dl>
<div class="panels"><section id="apps" class="panel" aria-labelledby="apps-title"><div class="panel-head"><h2 id="apps-title">Applications</h2>
<span class="secondary">{counted(len(apps), "app")}</span></div>""")
    if apps:
        print(app_filters(groups))
    if not apps:
        unit = "period" if period_label else "month"
        print(f'<p class="empty">No API usage records for this {unit}.</p>')
    else:
        print('<div class="headings app-grid" aria-hidden="true"><span>Application</span><span>Calls</span>'
              '<span>Share</span><span class="money">Cost · USD</span><span></span></div>')
    ranked = sorted(apps, key=lambda name: (-caller_totals[name].known_cost_usd, name))
    for caller in ranked:
        subtotal = caller_totals[caller]
        name = escape(caller)
        share = percentage(subtotal)
        partial = ' <span class="partial">(partial)</span>' if subtotal.unknown_usage_attempts or subtotal.unpriced_attempts else ''
        print(f"""<details><summary class="app-grid" style="--share:{share:.4f}%">
<span class="app-name"><i class="monogram" aria-hidden="true">{escape(caller[:1].upper())}</i><span class="caller">{name}</span></span>
<span>{subtotal.requests:,}<span class="sr"> {"request" if subtotal.requests == 1 else "requests"}</span></span>
<span class="share"><span class="track"><i></i></span>{share:.1f}%<span class="sr"> of {basis}</span></span>
<span class="money"><span class="sr">Estimated USD </span><strong>{usd(subtotal)}</strong>{partial}</span><i class="arrow" aria-hidden="true"></i>
</summary><div class="models" role="region" aria-label="Models for {name}" tabindex="0">
<table><caption class="sr">Models for {name}</caption><thead><tr><th scope="col">Model / provider</th><th scope="col">API</th>
<th scope="col">Recorded usage</th><th scope="col">USD</th></tr></thead><tbody>""")
        for provider, model, surface, row in sorted(apps[caller], key=lambda item: (-item[3].known_cost_usd, *item[:3])):
            print(model_row(provider, model, surface, row))
        print("</tbody></table></div></details>")
    print("""</section><section id="apis" class="panel" aria-labelledby="apis-title">
<div class="panel-head"><h2 id="apis-title">API activity</h2><span class="secondary">Cost · USD</span></div><div class="apis">""")
    for surface in ranked_surfaces:
        row = api_totals[surface]
        color = API_COLORS[surface][1]
        partial = f' · {gaps(row)}' if row.unknown_usage_attempts or row.unpriced_attempts else ''
        print(f"""<div id="api-{surface}" class="api-row" style="--tone:{color}"><i class="dot"></i>
<div><h3>{SURFACE_LABELS[surface]}</h3><span class="secondary">{counted(row.requests, "request")} · {counted(row.attempts, "attempt")}{partial}</span></div>
<strong class="money">{usd(row)}</strong></div>""")
    if not ranked_surfaces:
        print('<p class="empty">No recorded calls.</p>')
    print("</div></section></div>")
    print(repairs)
    print("""<footer><span>Cost basis</span> · Configured provider rates and recorded usage.
Local provider fees exclude hosting. Tool and storage fees are separate.""")
    if malformed:
        print(f" Skipped {malformed:,} non-JSON log lines.")
    print('<p><a href="https://github.com/vitofico/svincolo/blob/main/CHANGELOG.md" rel="noreferrer">What’s new</a></p>'
          '</footer></main></body></html>')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--by-route", action="store_true", help="split caller totals by requested route and revision")
    parser.add_argument("--preflight", metavar="CONFIG", help="report rate coverage for a TOML router configuration")
    parser.add_argument("--as-of", help="UTC effective date for preflight")
    parser.add_argument("--fail-on", help="comma-separated preflight categories to reject")
    parser.add_argument("--month", help="UTC month in YYYY-MM format")
    parser.add_argument("--dates", nargs=2, metavar=("START", "END"), help="inclusive UTC date range")
    parser.add_argument("--prices", required=True, help="dated JSON price table")
    parser.add_argument("--html", action="store_true", help="render a standalone HTML report")
    parser.add_argument("logs", metavar="LOG", nargs="*", help="JSONL files (default: stdin)")
    args = parser.parse_args()

    try:
        if args.preflight:
            if args.month or args.dates or args.logs or args.html or args.by_route:
                raise ValueError("preflight cannot be combined with a usage report")
            day = date.fromisoformat(args.as_of) if args.as_of else datetime.now(timezone.utc).date()
            rejected = set(args.fail_on.split(",")) if args.fail_on else set()
            if rejected - {"future", "missing", "incompatible", "free", "priced", "disabled"}:
                raise ValueError("unknown preflight rejection category")
            rows = list(preflight(args.preflight, read_prices(args.prices), day))
            print(json.dumps(rows, indent=2))
            if any(row["status"] in rejected for row in rows):
                parser.exit(1)
            return
        if args.fail_on or args.as_of:
            raise ValueError("--fail-on and --as-of require --preflight")
        date_range = None
        month_key = None
        label = None
        if args.dates and not args.month:
            first, last = map(date.fromisoformat, args.dates)
            if first > last:
                raise ValueError("End date precedes start date")
            date_range = (first, last)
            period_id = f"{first}_{last}"
            label = f"{first} to {last}"
        elif args.month and not args.dates and re.fullmatch(r"[0-9]{4}-[0-9]{2}", args.month):
            month = date.fromisoformat(f"{args.month}-01")
            month_key = (month.year, month.month)
            period_id = args.month
        else:
            raise ValueError("Select --month YYYY-MM or --dates START END")
        prices = read_prices(args.prices)
        groups, malformed, duplicates = summarize(args.logs or ["-"], month_key, prices, date_range, args.by_route)
    except (OSError, ValueError) as error:
        parser.exit(2, f"cost-report: {error}\n")

    if args.html:
        write_html(period_id, groups, malformed, period_label=label)
    else:
        write_tsv(groups)
    if not groups:
        print(f"cost-report: no API usage events for {period_id} in input", file=sys.stderr)
    if malformed:
        print(f"cost-report: skipped {malformed} non-JSON log lines", file=sys.stderr)
    if duplicates:
        print(f"cost-report: skipped {duplicates} duplicate usage events", file=sys.stderr)


if __name__ == "__main__":
    main()
