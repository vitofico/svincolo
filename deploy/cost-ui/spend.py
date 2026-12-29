"""Persistent USD spending policies and calendar-period totals shared with the router."""
import fcntl
import hashlib
import json
import os
import re
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

DIR = Path(os.environ.get("SVINCOLO_SPEND_DIR", "/data/spend"))
PERIODS = ("day", "week", "month")
SCOPES = ("app", "provider")
UNIT = 1_000_000


def windows(now):
    day = now.replace(hour=0, minute=0, second=0, microsecond=0)
    monday = day - timedelta(days=day.weekday())
    month = day.replace(day=1)
    return {"day": (day, day + timedelta(days=1)),
            "week": (monday, monday + timedelta(days=7)),
            "month": (month, (month + timedelta(days=32)).replace(day=1))}


def read(name):
    return json.loads((DIR / name).read_text())


def atomic(name, obj):
    with tempfile.NamedTemporaryFile("w", dir=DIR, delete=False) as f:
        path = Path(f.name)
        try:
            json.dump(obj, f)
            f.flush()
            os.fsync(f.fileno())
            os.replace(path, DIR / name)
        finally:
            path.unlink(missing_ok=True)


def initialize():
    DIR.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (DIR / "policy.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if not (DIR / "limits.json").exists():
            atomic("limits.json", {scope: {} for scope in SCOPES})


def revision(policies):
    return hashlib.sha256(json.dumps(policies, sort_keys=True).encode()).hexdigest()


def amount(raw):
    if raw == "":
        return None
    if not re.fullmatch(r"[0-9]{1,9}(?:\.[0-9]{1,6})?", raw):
        raise ValueError("Enter a nonnegative USD amount with up to six decimal places.")
    dollars, _, fraction = raw.partition(".")
    return int(dollars) * UNIT + int(fraction.ljust(6, "0"))


def tokens(value):
    if value == "":
        return None
    if not re.fullmatch(r"[0-9]{1,18}", value):
        raise ValueError("Enter a nonnegative whole token count, up to 18 digits.")
    return int(value)


def save(expected, scope, name, period, soft, hard, token_soft=None, token_hard=None):
    if scope not in SCOPES or period not in PERIODS:
        raise ValueError("Invalid budget period or scope.")
    soft, hard = amount(soft), amount(hard)
    if soft is not None and hard is not None and soft > hard:
        raise ValueError("The soft cap must be at or below the hard cap.")
    with (DIR / "policy.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        policies = read("limits.json")
        if revision(policies) != expected:
            raise ValueError("Another operator saved a change. Reload and try again.")
        rule = dict(policies[scope].get(name, {}))
        rule.update(period=period, soft=soft, hard=hard)
        if hard is None:
            rule.pop("reserve_micro_usd", None)
        if token_soft is not None or token_hard is not None:
            if scope != "app" and (token_soft or token_hard):
                raise ValueError("Token caps require an application.")
            if scope == "app":
                low, high = tokens(token_soft or ""), tokens(token_hard or "")
                if low is not None and high is not None and low > high:
                    raise ValueError("The token warning must be at or below the token cap.")
                rule.update(token_soft=low, token_hard=high)
        if all(rule.get(k) is None for k in ("soft", "hard", "token_soft", "token_hard")):
            policies[scope].pop(name, None)
        else:
            policies[scope][name] = rule
        atomic("limits.json", policies)


def label(value):
    if value is None:
        return ""
    return f"{value // UNIT}.{value % UNIT:06d}".rstrip("0").rstrip(".")


def refusal(limit, window):
    if limit == 0:
        # A cap of zero stays reached in every later period.
        return " New calls are refused until this cap is raised or removed."
    if not window.get("end"):
        return " New calls are refused."
    return f" New calls are refused until {datetime.fromtimestamp(window['end'], timezone.utc):%Y-%m-%d %H:%M} UTC."


def alerts(policies, state):
    """Pairs of a text and whether the router refuses calls because of it."""
    for scope in SCOPES:
        for name, cap in sorted(policies[scope].items()):
            window = state["periods"][cap["period"]]
            used = window[scope].get(name, 0)
            for kind in ("hard", "soft"):
                if cap.get(kind) is not None and used >= cap[kind]:
                    text = f"{scope.title()} {name} reached its {cap['period']} {kind} cap of ${label(cap[kind])}."
                    yield (text + refusal(cap[kind], window), True) if kind == "hard" else (text, False)
                    break
            if scope == "app":
                if cap.get("token_hard") is None and cap.get("token_soft") is None:
                    continue
                count = window.get("app_tokens", {}).get(name, 0)
                for kind in ("hard", "soft"):
                    limit = cap.get("token_" + kind)
                    if limit is not None and count >= limit:
                        text = f"App {name} reached its {cap['period']} {kind} token cap of {limit:,}."
                        yield (text + refusal(limit, window), True) if kind == "hard" else (text, False)
                        break
                unknown = window.get("app_unknown", {}).get(name, 0)
                if unknown:
                    yield f"App {name} has {unknown:,} attempts with unknown usage this {cap['period']}.", False
