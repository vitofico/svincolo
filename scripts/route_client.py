"""Opt-in, process-local pre-dispatch routing. The application owns the one HTTP send."""
from collections import deque
from dataclasses import dataclass, field
import math
import re
from threading import Lock
from time import monotonic, time

from .evaluate import integer, plan


class NoRoute(Exception):
    """The application must refresh its policy or wait. No callback ran."""


def classify(status, headers, code=None):
    """Classify a completed non-streaming response, ignoring local policy refusals."""
    origin = headers.get("x-svincolo-origin")
    if 200 <= status < 300:
        return "success"
    if origin == "upstream":
        if status in (429, 503, 529):
            return "overload"
        if status >= 500 or status == 408:
            return "transport"
    if origin == "router" and code in ("upstream_timeout", "upstream_unreachable", "upstream_protocol_error"):
        if code != "upstream_timeout" or headers.get("x-svincolo-provider-reached") != "false":
            return "transport"
    return "client_error"


@dataclass
class _Health:
    failures: deque = field(default_factory=deque)
    until: float = 0
    reason: str | None = None
    recovering: bool = False
    generation: int = 0


class RouteClient:
    """One immutable candidate order for one caller, surface and mode. Share across threads."""

    def __init__(self, caller, approved, *, surface, mode, locality="local", requires=(),
                 enforce=False, max_age_s=60, threshold=5, window_s=300, cooldown_s=30):
        # Each alias maps to (approved route revision, operator-defined upstream label).
        if not caller or not approved or type(enforce) is not bool:
            raise ValueError("specify a caller, explicit pins and a boolean enforcement policy")
        if surface not in {"chat", "messages", "responses", "embeddings", "images", "transcriptions"}:
            raise ValueError("unknown surface")
        if mode not in {"raw", "managed"} or locality not in {"local", "any"}:
            raise ValueError("specify the expected mode and locality")
        self._pins = {}
        self._health = {}
        for alias, (revision, upstream) in approved.items():
            if not re.fullmatch("[0-9a-f]{64}", revision) or not re.fullmatch("[A-Za-z0-9._:-]{1,128}", upstream):
                raise ValueError("invalid revision or upstream label")
            self._pins[alias] = (revision, upstream)
            self._health[upstream] = _Health()
        self._caller = caller
        self._policy = dict(surface=surface, mode=mode, locality=locality, requires=list(requires),
                            max_age_s=integer(max_age_s), approved={k: v[0] for k, v in self._pins.items()})
        self._threshold = integer(threshold, 1)
        if threshold > 100:
            raise ValueError("threshold must be at most 100")
        self._window = integer(window_s, 1)
        self._cooldown = integer(cooldown_s, 1)
        self._enforce = enforce
        self._lock = Lock()

    def health(self):
        with self._lock:
            now = monotonic()
            return {key: {"reason": s.reason, "cooldown": now < s.until,
                          "retry_after_s": max(0, math.ceil(s.until - now)),
                          "recovering": s.recovering,
                          "failures": sum(now - at <= self._window for at in s.failures)}
                    for key, s in self._health.items()}

    def _select(self, catalog, recorded_at_s, available, spend_allowed):
        if not isinstance(available, (set, frozenset)) or not isinstance(spend_allowed, (set, frozenset)):
            raise ValueError("supply explicit available and spend_allowed alias sets")
        now = monotonic()
        candidates = []
        for alias, (revision, upstream) in self._pins.items():
            row = catalog.get(alias)
            if row is None:
                continue
            if row["id"] != alias or row["route_revision"] != revision:
                raise NoRoute("stale revision or catalog mismatch")
            state = self._health[upstream]
            blocked = self._enforce and (state.recovering or now < state.until)
            candidates.append(dict(model=row, upstream=upstream, available=alias in available and not blocked,
                                   spend_allowed=alias in spend_allowed))
        result = plan(dict(self._policy, history={}, phase="before_send", attempts=0,
                           now_s=int(time()), recorded_at_s=recorded_at_s, permitted=list(catalog),
                           candidates=candidates))
        decision = result["decision"]
        if not decision:
            raise NoRoute(result.get("reason", "no eligible candidate"))
        alias = decision["id"]
        revision, upstream = self._pins[alias]
        headers = {"x-svincolo-expect-route-revision": revision, "x-svincolo-no-retry": "true"}
        if self._policy["locality"] == "local":
            headers["x-svincolo-require-locality"] = "local"
        state = self._health[upstream]
        if self._enforce and state.reason:
            state.recovering = True
        return alias, headers, state, state.generation

    def _finish(self, state, generation, outcome):
        with self._lock:
            # Late results from before a trip cannot release an active recovery probe.
            if self._enforce and state.generation != generation:
                return
            probe, state.recovering = state.recovering, False
            if outcome == "success":
                state.failures.clear()
                state.until, state.reason = 0, None
                if probe:
                    state.generation += 1
            elif outcome in ("overload", "transport"):
                now = monotonic()
                state.failures.append(now)
                while len(state.failures) > self._threshold or now - state.failures[0] > self._window:
                    state.failures.popleft()
                if probe or len(state.failures) == self._threshold:
                    state.until, state.reason = now + self._cooldown, outcome
                    state.generation += 1

    def dispatch(self, caller, *, catalog, recorded_at_s, available, spend_allowed, send):
        """Call send(alias, headers) once. It returns (outcome, result) or raises."""
        if caller != self._caller:
            raise NoRoute("caller mismatch")
        with self._lock:
            alias, headers, state, generation = self._select(catalog, recorded_at_s, available, spend_allowed)
        outcome = "client_error"
        try:
            observed, result = send(alias, headers)
            if type(observed) is not str or observed not in (
                    "success", "overload", "transport", "input_error", "client_error"):
                raise ValueError("unsupported transport outcome")
            outcome = observed
            return result
        except (TimeoutError, ConnectionError):
            outcome = "transport"
            raise
        finally:
            self._finish(state, generation, outcome)
