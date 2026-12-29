#!/usr/bin/env python3
"""Evaluate saved Svincolo records. No requests, config writes or inferred permissions."""
import argparse
from collections import Counter, defaultdict, deque
from datetime import datetime, timezone
from fractions import Fraction
import heapq
import json
from pathlib import Path
import re
import runpy
import sys


def integer(value, minimum=0):
    if type(value) is not int or value < minimum:
        raise ValueError(f"expected integer >= {minimum}")
    return value


def receipt(headers):
    """Only copy the small set of bounded destination fields."""
    headers = {k.lower(): v for k, v in headers.items()}
    result = {"version": 1}
    for key, pattern in (
        ("route", r"[A-Za-z0-9._:-]{1,128}"),
        ("upstream-model", r"[A-Za-z0-9._:/-]{1,256}"),
        ("provider", r"[A-Za-z0-9 ._:-]{1,128}"),
        ("locality", "local|cloud"),
        ("route-revision", "[0-9a-f]{64}"),
    ):
        value = headers["x-svincolo-" + key]
        if not re.fullmatch(pattern, value) or "://" in value:
            raise ValueError(f"unsupported {key} in receipt")
        result[key.replace("-", "_")] = value
    return result


def compare(pair):
    def checked(item):
        if item["version"] != 1:
            raise ValueError("unsupported receipt version")
        return receipt({"x-svincolo-" + k.replace("_", "-"): v for k, v in item.items()})
    old, new = checked(pair["old"]), checked(pair["new"])
    return {k: {"old": v, "new": new[k]} for k, v in old.items() if new[k] != v}


def health(snapshot):
    """Replay a timestamped history. No wall clock, shared state or synthetic probes."""
    now = integer(snapshot["now_s"])
    window = integer(snapshot.get("window_s", 300), 1)
    limit = integer(snapshot.get("threshold", 5), 1)
    cooldown = integer(snapshot.get("cooldown_s", 30), 1)
    stats = {}
    for name, events in snapshot["history"].items():
        failures = deque(maxlen=limit)
        samples = deque(maxlen=100)
        until, reason, previous = 0, None, -1
        for event in events:
            at = integer(event["at_s"])
            if at < previous or at > now:
                raise ValueError("history must be chronological and end by now_s")
            previous = at
            outcome = event["outcome"]
            if outcome in ("client_error", "input_error"):
                continue
            if outcome not in ("transport", "overload", "success"):
                raise ValueError("unexpected health outcome")
            if outcome == "success":
                failures.clear()
                until, reason = 0, None
            else:
                failures.append(at)
                if len(failures) == limit and at - failures[0] <= window:
                    reason, until = outcome, at + cooldown
            if now - at <= window:
                samples.append((at, outcome, integer(event["latency_ms"])))
        stats[name] = {
            "cooldown": now < until,
            "reason": reason,
            "retry_at_s": until or None,
            "samples": len(samples),
            "age_s": now - samples[-1][0] if samples else None,
            "failures": sum(k != "success" for _, k, _ in samples),
            "latency_ms": sum(t for _, _, t in samples) // len(samples) if samples else None,
        }
    return stats


def plan(snapshot):
    """Compare explicit pre-dispatch order with an advisory weighted ranking."""
    if integer(snapshot["attempts"]) or snapshot["phase"] != "before_send":
        return {"decision": None, "reason": "already_started"}
    now = integer(snapshot["now_s"])
    age = now - integer(snapshot["recorded_at_s"])
    max_age = integer(snapshot["max_age_s"])
    if not 0 <= age <= max_age:
        return {"decision": None, "reason": "stale_snapshot"}
    if snapshot["locality"] not in ("local", "any"):
        raise ValueError("expected local or any")
    if not isinstance(snapshot["permitted"], list) or not isinstance(snapshot["approved"], dict):
        raise ValueError("expected explicit permitted list and approved revision map")
    if not isinstance(snapshot.get("requires", []), list):
        raise ValueError("expected required capabilities array")
    stats = health(snapshot)
    weights = snapshot.get("weights", {})
    if set(weights) - {"cost", "latency", "failure"}:
        raise ValueError("unknown weight")
    cost, latency, failure = (integer(weights.get(k, 0)) for k in ("cost", "latency", "failure"))
    surface = snapshot["surface"]
    ranked, rejected = [], {}
    unknown = Counter()
    seen = set()
    for i, candidate in enumerate(snapshot["candidates"]):
        row = candidate["model"]
        name = row["id"]
        if name in seen:
            raise ValueError("duplicate candidate")
        seen.add(name)
        revision = row["route_revision"]
        traits = row.get("capabilities", {}).get(surface, {})
        measured = stats.get(candidate["upstream"])
        price = candidate.get("estimate_micro_usd")
        if price is None:
            unknown["cost"] += 1
        else:
            integer(price)
        fresh = measured and measured["samples"] and measured["age_s"] <= max_age
        if not fresh:
            unknown["health"] += 1
        if name not in snapshot["permitted"]:
            rejected[name] = "caller"
        elif not re.fullmatch("[0-9a-f]{64}", revision) or snapshot["approved"].get(name) != revision:
            rejected[name] = "consent"
        elif row["locality"] not in ("local", "cloud") or (
                snapshot["locality"] == "local" and row["locality"] != "local"):
            rejected[name] = "locality"
        elif (surface not in row["surfaces"] or
              snapshot.get("mode", row["surfaces"][surface]) != row["surfaces"][surface] or
              any(traits.get(key) is not True for key in snapshot.get("requires", []))):
            rejected[name] = "capability"
        elif candidate["spend_allowed"] is not True:
            rejected[name] = "spending"
        elif price is None and (cost or snapshot.get("require_price", False)):
            rejected[name] = "unknown_cost"
        elif candidate["available"] is not True:
            rejected[name] = "unavailable"
        elif snapshot.get("respect_cooldown") and measured and measured["cooldown"]:
            rejected[name] = "cooldown"
        elif (latency or failure) and not fresh:
            rejected[name] = "stale_health"
        else:
            score = cost * (price or 0)
            if measured and fresh:
                score += latency * measured["latency_ms"]
                score += failure * (10000 * measured["failures"] // measured["samples"])
            ranked.append({"order": i, "id": name, "route_revision": revision, "score": score,
                           "estimate_micro_usd": price, "health": measured})
    return {"decision": ranked[0] if ranked else None,
            "shadow": sorted(ranked, key=lambda x: (x["score"], x["order"])),
            "age_s": age, "tie_break": "configured order", "unknown": dict(unknown),
            "rejected": rejected, "health": stats}


def inventory(snapshot):
    """Suggest replacements only when explicitly mapped to an available model."""
    changes = []
    for row in snapshot["routes"]:
        provider, current = row["provider"], row["upstream_model"]
        catalog = snapshot["providers"].get(provider)
        proposed = None
        if catalog is None:
            reason = "unmatched_provider"
        else:
            proposed = catalog.get("successors", {}).get(current)
            if proposed not in catalog["available"] or proposed == current:
                proposed = None
            if current not in catalog["available"]:
                reason = "removed"
            elif proposed:
                reason = "successor"
            else:
                continue
        changes.append({"route": row["id"], "provider": provider, "reason": reason,
                        "old": current, "proposed": proposed})
    return changes


def simulate(spec):
    """One validated-work queue, no rate gate. Expiry wins ties with slot release."""
    arrivals = []
    for i, job in enumerate(spec["jobs"]):
        if job["priority"] not in ("interactive", "background"):
            raise ValueError("invalid priority")
        arrivals.append((integer(job["arrival_ms"]), i, job))
        integer(job["service_ms"], 1)
    arrivals = deque(sorted(arrivals))
    slots, limit = integer(spec["slots"], 1), integer(spec["queue_limit"])
    wait_ms = integer(spec["max_wait_ms"])
    running, waiting, counts, result = [], {}, Counter(), []
    while arrivals or waiting or running:
        times = [entry[0] for entry in waiting.values()]
        if running:
            times.append(running[0][0])
        if arrivals:
            times.append(arrivals[0][0])
        now = min(times)
        while running and running[0][0] <= now:
            _, _, caller = heapq.heappop(running)
            counts[caller] -= 1
        for i, (expiry, job) in list(waiting.items()):
            if expiry <= now:
                result.append({"index": i, "outcome": "timeout", "wait_ms": now - job["arrival_ms"]})
                del waiting[i]
        # Admit older queued entries before coincident new arrivals.
        while True:
            if len(running) < slots and waiting:
                i = min(waiting, key=lambda j: (
                    waiting[j][1]["priority"] == "background", counts[waiting[j][1]["caller"]],
                    waiting[j][1]["arrival_ms"], j))
                _, job = waiting.pop(i)
                counts[job["caller"]] += 1
                heapq.heappush(running, (now + job["service_ms"], i, job["caller"]))
                result.append({"index": i, "outcome": "admitted", "wait_ms": now - job["arrival_ms"]})
            elif arrivals and arrivals[0][0] == now:
                _, i, job = arrivals.popleft()
                if len(running) == slots and (len(waiting) >= limit or wait_ms == 0):
                    result.append({"index": i, "outcome": "refused", "wait_ms": 0})
                else:
                    waiting[i] = (now + wait_ms, job)
            else:
                break
    return {"jobs": sorted(result, key=lambda j: j["index"]),
            "outcomes": dict(Counter(r["outcome"] for r in result)),
            "background_wait_ms": [r["wait_ms"] for r in result
                                   if spec["jobs"][r["index"]]["priority"] == "background"],
            "assumptions": "One upstream, input order for equal arrivals, no rate, upload or byte limits. "
                           "Exact for this model only. No live prediction error bound."}


class LogError(ValueError):
    """Names the line of the usage log at fault, not the snapshot."""


def records(spec, report):
    """Reuse the collector's decoder and conflict policy for historical events."""
    seen = {}
    with Path(spec["log"]).open(encoding="utf-8") as fp:
        for number, line in enumerate(fp, 1):
            if not line.strip():
                continue
            try:
                event = report["decode_event"](json.loads(line))
                if event is None:
                    continue
                when = datetime.fromtimestamp(event["timestamp_s"], timezone.utc)
                if when.strftime("%Y-%m") != spec["month"]:
                    continue
                if seen.get(event["request_id"], event) != event:
                    raise ValueError("conflicting usage for the same request ID")
            except (ValueError, RecursionError) as error:
                # The parser's own position always counts from the start of this line.
                reason = "invalid JSON" if isinstance(error, (json.JSONDecodeError, RecursionError)) else error
                raise LogError(f"{spec['log']}:{number}: {reason}") from error
            if event["request_id"] not in seen:
                seen[event["request_id"]] = event
                yield event


def billing(spec, *, reprice=False):
    month = datetime.strptime(spec["month"], "%Y-%m")
    if month.strftime("%Y-%m") != spec["month"]:
        raise ValueError("expected YYYY-MM")
    report = runpy.run_path(str(Path(__file__).with_name("cost-report.py")))
    prices = report["read_prices"](spec["prices"])
    price, fmt = report["price_event"], report["decimal_text"]
    if reprice:
        proposal = report["read_prices"](spec["proposed_prices"])
        counts = Counter()
        baseline = proposed = Fraction(0)
        for event in records(spec, report):
            route = event.get("route")
            target = spec["pins"].get(route)
            if not route:
                counts["missing_route"] += 1
            elif not target:
                counts["outside_scope"] += 1
            elif event.get("surface", "chat") not in target["surfaces"]:
                counts["incompatible"] += 1
            else:
                mapped = {**event, "provider": target["provider"], "upstream_model": target["model"]}
                current, alternative = price(event, prices), price(mapped, proposal)
                if current.unknown_usage_attempts or alternative.unknown_usage_attempts:
                    counts["unknown_usage"] += 1
                elif current.unpriced_attempts or alternative.unpriced_attempts:
                    counts["unpriced_or_incompatible_units"] += 1
                else:
                    counts["comparable"] += 1
                    baseline += current.known_cost_usd
                    proposed += alternative.known_cost_usd
        return {"counts": dict(counts), "baseline_usd": fmt(baseline), "proposed_usd": fmt(proposed),
                "change_usd": fmt(proposed - baseline),
                "assumption": "Fixed observed usage only. Model tokenization, output length and quality can differ."}
    totals = defaultdict(report["Totals"])
    for event in records(spec, report):
        totals[event["provider"], event["upstream_model"]].add(price(event, prices))
    invoice = {}
    for item in spec["invoice"]:
        key = item["provider"], item["model"]
        if key in invoice or not re.fullmatch(r"-?\d+(?:\.\d+)?", item["usd"]):
            raise ValueError("expected one decimal USD string per provider/model pair")
        invoice[key] = Fraction(item["usd"])
    rows = []
    for key in sorted(totals.keys() | invoice.keys()):
        usage, billed = totals[key], invoice.get(key)
        rows.append({"provider": key[0], "model": key[1],
                     "known_usd": fmt(usage.known_cost_usd),
                     "unknown_usage_attempts": usage.unknown_usage_attempts,
                     "unpriced_attempts": usage.unpriced_attempts,
                     "billed_usd": fmt(billed) if billed is not None else None,
                     "unattributed_usd": fmt(billed - usage.known_cost_usd) if billed is not None else None})
    return {"month": spec["month"], "rows": rows}


COMMANDS = {"receipt": receipt, "compare": compare, "health": health, "plan": plan,
            "inventory": inventory, "queue": simulate, "reconcile": billing,
            "what-if": lambda spec: billing(spec, reprice=True)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=COMMANDS)
    parser.add_argument("snapshot", nargs="?", type=Path, help="Local JSON file, default stdin. See docs/tools.md")
    args = parser.parse_args()
    try:
        snapshot = json.loads(args.snapshot.read_text(encoding="utf-8")) if args.snapshot else json.load(sys.stdin)
        result = COMMANDS[args.command](snapshot)
    except LogError as error:
        parser.exit(2, f"{args.command}: {error}\n")
    except (ValueError, KeyError, TypeError, OSError, AttributeError, IndexError) as error:
        parser.exit(2, f"{args.command}: invalid snapshot ({error})\n")
    print(json.dumps(result, indent=2, sort_keys=True))
    if args.command == "plan" and not result["decision"]:
        return 1


if __name__ == "__main__":
    sys.exit(main())
