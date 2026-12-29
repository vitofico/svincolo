"""Svincolo operator UI for managing aliases for a configured application."""

import base64
import copy
import hashlib
import hmac
import json
import os
import re
import signal
import ssl
import time
import tomllib
from html import escape
from datetime import datetime, timezone
from threading import Lock
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import parse_qs, quote, urlsplit
from urllib.request import HTTPSHandler, HTTPRedirectHandler, Request, build_opener

PATH = "/svincolo/aliases/"


def allowed_origins():
    """Browsers send an origin in lowercase and without a path."""
    entries = [entry.strip().removesuffix("/").lower()
               for entry in os.environ.get("ALIAS_ORIGIN", "http://localhost:8082").split(",")]
    for entry in entries:
        if not re.fullmatch(r"https?://(\[[0-9a-f:.]+\]|[^\s/?#@:\[\]]+)(:[0-9]{1,5})?", entry):
            raise SystemExit(f"ALIAS_ORIGIN must list origins like https://host or https://host:port. Check {entry!r}.")
    return set(entries)


ORIGINS = allowed_origins()


def k8s_name(variable, default):
    name = os.environ.get(variable, default)
    if not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", name):
        raise SystemExit(f"{variable} must be a DNS label of 1–63 characters.")
    return name


ACCOUNT = Path(os.environ.get("ALIAS_ACCOUNT_DIR", "/var/run/secrets/kubernetes.io/serviceaccount"))
NAMESPACE = k8s_name("ALIAS_NAMESPACE", "svincolo")
SECRET_NAME = k8s_name("ALIAS_SECRET_NAME", "svincolo-config")
SECRET = f"https://kubernetes.default.svc/api/v1/namespaces/{NAMESPACE}/secrets/{SECRET_NAME}"
DIGEST = Path(os.environ.get("ALIAS_DIGEST_FILE", "/run/operator/digest"))
FAMILY_NAME = r"[a-z][a-z0-9]*(?:-[a-z0-9]+)*"
LATEST_FAMILY = re.compile(rf"^# svincolo-latest ({FAMILY_NAME}) ([a-z0-9.-]+)$", re.M)
FOLLOW_FAMILY = re.compile(rf"^# svincolo-follow ({FAMILY_NAME})$", re.M)
WRITE_LOCK = Lock()
LOGIN_LOCK = Lock()

NAME = re.compile(r"[a-z][a-z0-9_-]{0,62}")
PROVIDERS = {"openai": ("OpenAI", "https://api.openai.com/v1"),
             "anthropic": ("Anthropic", "https://api.anthropic.com/v1")}
TIERS = {"low", "medium", "high"}
MANAGED = {"structured_modes", "validation_retries", "default_max_tokens"}

# The cost report ships separately. Keep its browser preference in sync.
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
EDITOR_SCRIPT = APPEARANCE_SCRIPT + """
document.addEventListener("DOMContentLoaded", () => {
  for (const el of document.querySelectorAll("time[data-local]")) {
    el.insertAdjacentText("afterend", " · " + new Date(el.dateTime).toLocaleString() + " local");
  }
  // A second click must not send the form again while the first request is open.
  for (const form of document.querySelectorAll("form")) {
    form.addEventListener("submit", event => {
      if (form.hasAttribute("aria-busy")) event.preventDefault();
      form.setAttribute("aria-busy", "true");
    });
  }
});
addEventListener("pageshow", () => {
  for (const form of document.querySelectorAll("form[aria-busy]")) form.removeAttribute("aria-busy");
});
"""
APPEARANCE_HASH = base64.b64encode(hashlib.sha256(EDITOR_SCRIPT.encode()).digest()).decode()

APPEARANCE_CONTROL = """<div class="appearance" hidden>
<label>Appearance <select name="appearance"><option value="system">System</option><option value="light">Light</option><option value="dark">Dark</option></select></label>
<label>Background <select name="background"><option value="original">Original</option><option value="fork">Blue fork</option></select></label>
</div>"""

EDITOR_CSS = """
:root {
  color-scheme: light dark;
  --paper: light-dark(#f6f1e7, #292621);
  --ink: light-dark(#292621, #f6f1e7);
  --surface: light-dark(#fffcf6, #332f29);
  --muted: light-dark(#625c52, #c4bcb0);
  --line: light-dark(#ddd4c6, #544d43);
  --control: light-dark(#908578, #898075);
  --accent: light-dark(#28659a, #7fb7e3);
  --accent-ink: light-dark(#fff, #202c37);
  --accent-surface: light-dark(#e8f0f7, #263846);
  --success: light-dark(#2d5a40, #a4d5ad);
  --success-bg: light-dark(#e4ecdf, #253b2d);
  --warning: light-dark(#94420d, #f6b780);
  --error: light-dark(#9e3730, #f2a297);
  font: 16px/1.5 Inter, "Segoe UI", system-ui, sans-serif;
  color: var(--ink);
  background: var(--paper);
}
:root[data-appearance="light"] { color-scheme: light; }
:root[data-appearance="dark"] { color-scheme: dark; }
* { box-sizing: border-box; }
body { margin: 0; isolation: isolate; }
.top { background: var(--surface); border-bottom: 1px solid var(--line); }
.top-inner, main { width: min(52rem, 100% - 2rem); margin: auto; }
.top-inner { min-height: 70px; display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: .75rem; }
.brand { display: inline-flex; align-items: center; gap: .55rem; font-weight: 680; text-decoration: none; }
.brand img { width: 30px; height: 30px; }
.fork-art { display: none; position: relative; flex: 0 0 clamp(4.5rem, 16vw, 14rem); aspect-ratio: 3.3; pointer-events: none; }
:root[data-background="fork"] .fork-art { display: block; }
.fork-art::before, .fork-art::after { content: ""; position: absolute; inset: 0; }
.fork-art::before {
  background: light-dark(#1a4b77, #2c608f);
  clip-path: polygon(51% 30%, 100% 70%, 100% 100%, 94% 100%, 49% 43%);
}
.fork-art::after {
  background: light-dark(#28659a, #4d94cf);
  clip-path: polygon(47% 0, 58% 0, 57% 9%, 56% 18%, 55% 27%, 53.5% 36%,
    51.6% 44%, 49% 52%, 46% 58%, 42% 65%, 34% 81%, 25% 100%, 0 100%,
    11% 85%, 22% 70%, 33% 53%, 38% 44%, 41% 37%, 43% 30%, 45% 21%, 46% 11%);
}
/* The route continues in the gutter, with a quieter impression than the title crop. */
:root[data-background="fork"] body::before,
:root[data-background="fork"] body::after {
  content: "";
  position: fixed;
  z-index: -1;
  inset: 5rem max(0px, calc(50% - 33.5rem)) 0 auto;
  width: clamp(2.5rem, calc((100vw - 52rem) / 2), 7.5rem);
  pointer-events: none;
  opacity: .25;
}
:root[data-background="fork"] body::before {
  background: light-dark(#1a4b77, #2c608f);
  clip-path: polygon(39% 51%, 100% 58%, 100% 64%, 34% 55%);
}
:root[data-background="fork"] body::after {
  background: light-dark(#28659a, #4d94cf);
  clip-path: polygon(100% 2%, 100% 20%, 87% 30%, 64% 38%, 42% 46%, 34% 54%,
    36% 63%, 56% 73%, 86% 85%, 100% 92%, 100% 100%, 76% 93%, 43% 82%,
    17% 72%, 10% 62%, 14% 51%, 29% 42%, 55% 33%, 77% 25%, 94% 16%);
}
.appearance:not([hidden]) { display: flex; flex-wrap: wrap; align-items: center; gap: .55rem; color: var(--muted); font-size: .82rem; }
.appearance label { display: flex; align-items: center; gap: .4rem; }
main { padding: 1.65rem 0 4rem; }
.title-lockup { display: flex; align-items: center; justify-content: space-between; gap: .5rem; }
h1 { margin: 0; font-size: clamp(2.1rem, 6vw, 3rem); line-height: 1.15; letter-spacing: -.055em; }
h2 { font-size: 1.15rem; margin: 0; }
h3 { margin: .2rem 0; }
p { margin: .35rem 0 .8rem; color: var(--muted); }
a { color: var(--accent); text-underline-offset: .15em; }
nav { display: flex; flex-wrap: wrap; gap: .5rem 1rem; margin: .7rem 0; font-size: .88rem; font-weight: 600; }
section { padding: 1.18rem; background: var(--surface); border: 1px solid var(--line); border-radius: .75rem; margin-top: .8rem; }
:root:not([data-background="fork"]) section { padding: 1.25rem; border-radius: .6rem; margin-top: 1rem; }
:root[data-background="fork"] .route { border-inline-start: 3px solid var(--accent); }
:root[data-background="fork"] .route h2 { color: var(--accent); }
form { display: flex; gap: .55rem; flex-wrap: wrap; align-items: end; margin-top: .55rem; }
form label { display: grid; gap: .2rem; min-width: 0; max-width: 100%; }
select, input, button { font: inherit; padding: .5rem .65rem; border-radius: .42rem; border: 1px solid var(--control); max-width: 100%; color: var(--ink); background: var(--surface); }
form :is(select, input, button) { min-height: 2.6rem; }
input::placeholder { color: var(--muted); opacity: 1; }
:root[data-background="fork"] select[name=model] { background-color: var(--accent-surface); }
button { background: var(--accent); border-color: var(--accent); color: var(--accent-ink); cursor: pointer; font-weight: 600; }
button:hover { text-decoration: underline; }
:where(a, summary, select, input, button):focus-visible { outline: 2px solid var(--accent); outline-offset: 3px; }
#budgets { margin-top: 2rem; }
details { margin-top: .7rem; }
summary { cursor: pointer; color: var(--accent); font-size: .87rem; }
details button { color: var(--error); background: var(--surface); border-color: var(--error); }
[role=status] { color: var(--success); background: var(--success-bg); border-left: 3px solid var(--success); padding: .6rem .8rem; }
.key-active { color: var(--success); }
.key-pending { color: var(--warning); }
.key-rejected { color: var(--error); }
footer { margin-top: 1.4rem; font-size: .85rem; }
@media (max-width: 700px) {
  :root[data-background="fork"] body::before, :root[data-background="fork"] body::after {width: 28px;}
}
@media (max-width: 540px) { .top-inner { padding: .55rem 0; } }
""" + """
main, .route, .preview { overflow-wrap:anywhere; }
.window { font-size:.86rem; margin:.35rem 0; }
[role=alert] { padding:.65rem; border-inline-start:3px solid var(--error); color:var(--error); }
button:disabled, input:disabled { opacity:.62; cursor:default; }
form[aria-busy] button { opacity:.62; cursor:progress; }
[aria-invalid=true] { border-color:var(--error); outline:1px solid var(--error); }
.field-error { flex-basis:100%; margin:0; color:var(--error); }
.preview { border-inline-start:3px solid var(--warning); }
.sr { position:absolute;width:1px;height:1px;padding:0;margin:-1px;overflow:hidden;clip-path:inset(50%);white-space:nowrap; }
form input, form select {min-width:0;}
.route-alert {color:var(--warning);}
.preview {padding:.8rem;margin-block:.6rem;}.preview p{margin-block:.45rem;}
"""


class Invalid(ValueError):
    def __init__(self, message, field=""):
        super().__init__(message)
        self.field = field


def caller_name(config):
    callers = config.get("caller", [])
    default = callers[0]["name"] if len(callers) == 1 else "spunto"
    return os.environ.get("ALIAS_CALLER", default)


def selected_caller(config):
    selected = caller_name(config)
    return next((c for c in config.get("caller", []) if c["name"] == selected), None)


def allows_all(caller):
    return "routes" not in caller or caller["routes"] == ["*"]


def permits(caller, name):
    return allows_all(caller) or name in caller["routes"]


def protected_alias(config, name):
    pairs = config.get("server", {}).get("chat_fallbacks", {})
    return (name in pairs.values() or any(name in caller.get("surface_grants", {}) for caller in config.get("caller", []))
            or any(name in contract["routes"] for contract in config.get("contract", [])))


def fallback_primary(config, name):
    return name in config.get("server", {}).get("chat_fallbacks", {})


def route_index(config, inactive=()):
    """Without a selected application this covers every route, to be shown and not edited."""
    caller = selected_caller(config)
    inactive = set(inactive) | {u["name"] for u in config.get("upstream", []) if u.get("disabled")}
    routes = {r["name"]: r for r in config.get("route", []) if not caller or permits(caller, r["name"])}
    targets = {k: r for k, r in routes.items() if "upstream_model" not in r
               and k not in (caller or {}).get("surface_grants", {})
               and r["upstream"] not in inactive and r["surfaces"].get("chat") == "managed"}
    aliases = {k: r for k, r in routes.items() if "upstream_model" in r
               and r["surfaces"].get("chat") == "managed"}
    return caller, targets, aliases


def replace_section(text, table, name, transform):
    blocks = re.split(r"(?=^\[\[)", text, flags=re.M)
    matches = [i for i, block in enumerate(blocks) if block.startswith(f"[[{table}]]")
               and tomllib.loads(block)[table][0]["name"] == name]
    if len(matches) != 1:
        raise Invalid("The configuration changed. Reload the page.")
    # Comments between this section and the next one are not part of it.
    lines = blocks[matches[0]].split("\n")
    end = len(lines)
    while not lines[end - 1].strip() or lines[end - 1].lstrip().startswith("#"):
        end -= 1
    section, rest = "\n".join(lines[:end]), "\n".join(["", *lines[end:]])
    changed = transform(section).rstrip("\n")
    blocks[matches[0]] = changed + rest if changed else rest.removeprefix("\n")
    return "".join(blocks)


def toml_value(value):
    if isinstance(value, dict):
        return "{ " + ", ".join(k + " = " + toml_value(v) for k, v in value.items()) + " }"
    return json.dumps(value, ensure_ascii=False)


def route_text(route):
    return "[[route]]\n" + "".join(f"{k} = {toml_value(v)}\n" for k, v in route.items()) + "\n"


def callers_for(config, name):
    return [c["name"] for c in config.get("caller", []) if permits(c, name)]


def edit(text, action, name, model, inactive=()):
    config = tomllib.loads(text)
    caller, targets, aliases = route_index(config, inactive)
    if not caller:
        raise Invalid("No matching application. Configure ALIAS_CALLER before editing aliases.")
    existing = aliases.get(name)
    if existing and protected_alias(config, name):
        raise Invalid("This alias has per-API grants or a routing contract. Edit the configuration directly.")
    family = None
    if name in TIERS and action in ("create", "update") and not model.startswith("latest/"):
        raise Invalid("Choose a model family for this alias.", "model")
    if model.startswith("latest/"):
        family = model.removeprefix("latest/")
        latest = dict(LATEST_FAMILY.findall(text))
        if family not in latest:
            raise Invalid("No current release available for this family.", "model")
        model = latest[family]
    if action == "create":
        if not NAME.fullmatch(name) or name.startswith(("gpt-", "claude-")):
            raise Invalid("Use a short alias starting with a lowercase letter. Provider model names are reserved.", "name")
        if any(r["name"] == name for r in config["route"]):
            raise Invalid("This route name is already in use.", "name")
    elif action not in ("update", "delete") or not existing:
        raise Invalid("Select an existing alias.")
    if action == "delete":
        if name in TIERS or callers_for(config, name) != [caller["name"]]:
            raise Invalid("Only custom aliases exclusive to this application can be removed here.")
        if fallback_primary(config, name):
            raise Invalid("Remove its automatic fallback from server.chat_fallbacks first.")
        config["route"].remove(existing)
        if not allows_all(caller):
            if len(caller["routes"]) <= 1:
                raise Invalid("The application must keep at least one route.")
            caller["routes"].remove(name)
        text = replace_section(text, "route", name, lambda _: "")
    else:
        if model not in targets:
            raise Invalid("Choose an available catalog model for this application.", "model")
        route = copy.deepcopy(targets[model])
        fallback = config.get("server", {}).get("chat_fallbacks", {}).get(name)
        if fallback:
            backup = next(r for r in config["route"] if r["name"] == fallback)
            providers = {u["name"]: u.get("provider", u["name"]) for u in config.get("upstream", [])}
            provider = lambda r: providers.get(r["upstream"], r["upstream"])
            if provider(route) == provider(backup) or route["locality"] != backup["locality"]:
                raise Invalid("Choose a different provider from the fallback and keep the same locality.", "model")
        route.update(name=name, upstream_model=model)
        marker = f"# svincolo-follow {family}\n" if family else ""
        def serialize():
            return route_text(route).replace("[[route]]\n", "[[route]]\n" + marker, 1)
        if existing:
            # Preserve the tier's token/repair settings while changing its destination.
            for field in MANAGED | {"discover"}:
                if field in existing:
                    route[field] = existing[field]
            if "structured_modes" in existing and existing["upstream"] != route["upstream"]:
                raise Invalid("This alias has provider-specific modes. Select a model from the same provider.", "model")
            config["route"][config["route"].index(existing)] = route
            def update_alias(block):
                if existing == route and FOLLOW_FAMILY.findall(block) == ([family] if family else []):
                    return block
                return serialize()
            text = replace_section(text, "route", name, update_alias)
        else:
            config["route"].append(route)
            if not allows_all(caller):
                caller["routes"].append(name)
            text = text.rstrip() + "\n\n" + serialize()
    if action in ("create", "delete") and not allows_all(caller):
        def update_caller(block):
            return re.sub(r'^routes\s*=\s*\[[^\]]*\]', "routes = " + toml_value(caller["routes"]),
                          block, count=1, flags=re.M)
        text = replace_section(text, "caller", caller["name"], update_caller)
    if tomllib.loads(text) != config:
        raise Invalid("Unable to safely update this configuration format.")
    return text


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def kubernetes(patch=None, *, availability=False):
    tls = ssl.create_default_context(cafile=str(ACCOUNT / "ca.crt"))
    headers = {"Authorization": "Bearer " + (ACCOUNT / "token").read_text().strip()}
    if patch is not None:
        headers["Content-Type"] = "application/json-patch+json"
    req = Request(SECRET, data=None if patch is None else json.dumps(patch).encode(),
                  headers=headers, method="GET" if patch is None else "PATCH")
    with build_opener(NoRedirect(), HTTPSHandler(context=tls)).open(req, timeout=8) as res:
        if patch is None:
            secret = json.load(res)
            data = secret["data"]
            text = base64.b64decode(data["svincolo.toml"]).decode()
            snapshot = (secret["metadata"]["resourceVersion"], text)
            if availability:
                config = tomllib.loads(text)
                return (*snapshot, provider_states(data, config))
            return snapshot
        return json.load(res)["metadata"]["resourceVersion"]


def provider_key_files(config):
    # Only expose dedicated, flat Secret entries referenced by a configured upstream.
    upstreams = config.get("upstream", [])
    key_files = {}
    for upstream in upstreams:
        name = upstream["name"]
        filename = upstream.get("key_file")
        if (name not in PROVIDERS or upstream.get("base_url", "").rstrip("/") != PROVIDERS[name][1] or
                upstream.get("key_env") or upstream.get("auth") == "none" or
                filename != f"{name}.key" or
                any(Path(row.get("key_file", "")).name == filename
                    for row in [*config.get("caller", []), *upstreams] if row is not upstream)):
            continue
        key_files[name] = filename
    return key_files


def provider_states(data, config):
    upstreams = [u for u in config.get("upstream", []) if u["name"] in PROVIDERS]
    if verifier_enabled():
        states = {u["name"]: "Key required" for u in upstreams}
        for name, file in provider_key_files(config).items():
            states[name] = provider_state(data, name, file)
        return states
    # Nothing proves a key without the worker. Only a missing one is certain.
    states = {}
    for upstream in upstreams:
        file = upstream.get("key_file")
        missing = file and "/" not in file and not base64.b64decode(data.get(file, "")).strip()
        states[upstream["name"]] = "Key required" if missing else "Active · not verified"
    return states


def provider_state(data, provider, filename):
    active = base64.b64decode(data.get(filename, "")).strip()
    proof = base64.b64decode(data.get(provider + ".verified", ""))
    status = "Key required"
    if active and hmac.compare_digest(hashlib.sha256(active).hexdigest().encode(), proof):
        status = "Active"
    if provider + ".pending" in data:
        return status + " · verification pending"
    if provider + ".rejected" in data:
        return status + " · last submission rejected"
    return status


def save_provider_key(config, revision, provider, value):
    filename = provider_key_files(config).get(provider)
    if filename is None:
        raise Invalid("Choose a configured provider.")
    # The field hides its content, so a space copied with the key cannot be seen.
    value = value.strip()
    if not re.fullmatch(r"[!-~]{1,1024}", value):
        raise Invalid("Enter a single API key without spaces.", "api_key")
    return kubernetes([{"op": "test", "path": "/metadata/resourceVersion", "value": revision},
                {"op": "add", "path": "/data/" + provider + ".pending",
                 "value": base64.b64encode(value.encode("ascii")).decode("ascii")}])


def scopes(config):
    # Without callers the router accounts for every call as "anonymous".
    return {"app": sorted(c["name"] for c in config.get("caller", [])) or ["anonymous"],
            "provider": sorted({u.get("provider", u["name"]) for u in config.get("upstream", [])})}


def card_labels(config):
    """Cards that a saved notice or an error may point to, by element id."""
    caps = {f"cap-{scope}-{name}": f"{scope.title()} {name}" for scope, names in scopes(config).items() for name in names}
    return caps | {f"key-{provider}": PROVIDERS[provider][0] for provider in provider_key_files(config)}


def application_status(text):
    message = "Application status unavailable. Check the router reload log after a save."
    path = os.environ.get("SVINCOLO_STATUS_FILE")
    if path:
        try:
            status = json.loads(Path(path).read_text())
            digest = hashlib.sha256(text.encode()).hexdigest()
            if isinstance(status, dict):
                attempt = status.get("last_attempt_s")
                checked = f" Checked at {local_time(attempt)}." if attempt else ""
                if status.get("rejected_config_sha256") == digest:
                    reason = escape(str(status.get("rejection_reason") or "not reported")[:300])
                    return ('<p role="alert">Configuration rejected. The router is serving its previous snapshot. '
                            f'Reason: {reason}.{checked}</p>')
                if status.get("applied_config_sha256") == digest:
                    message = "Configuration applied on the reporting router." + checked
                elif status.get("applied_config_sha256"):
                    message = "Configuration pending. Refresh to check the next router reload." + checked
        except (OSError, ValueError, TypeError, OverflowError):
            pass
    return f"<p>{message}</p>"


def verifier_enabled():
    return os.environ.get("ALIAS_VERIFIER_ENABLED", "0") == "1"


def local_time(epoch):
    value = datetime.fromtimestamp(epoch, timezone.utc)
    return f'<time data-local datetime="{value.isoformat()}">{value:%Y-%m-%d %H:%M UTC}</time>'


def age(epoch):
    return datetime.now(timezone.utc).timestamp() - epoch


def worker_message():
    if not verifier_enabled():
        return "Verification worker disabled. Rotate the upstream key file directly or configure a catalog worker."
    path = os.environ.get("ALIAS_WORKER_STATUS_FILE")
    if path:
        try:
            checked = int(Path(path).read_text())
            message = f"Last catalog check {local_time(checked)}."
            if age(checked) > 3 * 3600:
                message += ('<span class="route-alert"> The hourly worker looks stopped. '
                            'Submitted keys will stay pending.</span>')
            return message
        except (OSError, ValueError, OverflowError):
            pass
    return "The hourly catalog worker verifies changes before activation. Last check unavailable."


def follows(text):
    families = {}
    for block in re.split(r"(?=^\[\[)", text, flags=re.M):
        following = FOLLOW_FAMILY.search(block)
        if following and block.startswith("[[route]]"):
            families[tomllib.loads(block)["route"][0]["name"]] = following[1]
    return families


def route_label(config, route, family=None):
    if not route:
        return "No alias"
    discover = route.get("discover", config.get("server", {}).get("discover_by_default", True))
    provider = next((u.get("provider") for u in config.get("upstream", [])
                     if u["name"] == route["upstream"]), None) or route["upstream"]
    surfaces = ", ".join(f"{key} ({value})" for key, value in route["surfaces"].items())
    tracking = f"Follows {family}" if family else "Pinned"
    return " · ".join((tracking, route["upstream_model"], provider, route["locality"],
                       "Listed" if discover else "Hidden", surfaces))


def alias_state(text, name):
    route = next((r for r in tomllib.loads(text)["route"] if r["name"] == name), None)
    return route and {"upstream_model": route["upstream_model"], "follows": follows(text).get(name)}


def alias_info(text, name):
    config = tomllib.loads(text)
    route = next((r for r in config["route"] if r["name"] == name), None)
    label = route_label(config, route, follows(text).get(name))
    callers = callers_for(config, name) if route else []
    return escape(label + (" · Used by " + ", ".join(callers) if callers else ""))


def hidden(**kwargs):
    return "".join(f'<input type="hidden" name="{key}" value="{escape(value)}">' for key, value in kwargs.items())


def preview(original, updated, form, revision):
    name = form["name"]
    return (f'<section class="preview" tabindex="-1" autofocus><h2>Review {escape(name)}</h2>'
            f'<p><b>Before</b> · {alias_info(original, name)}</p><p><b>After</b> · {alias_info(updated, name)}</p>'
            f'<form method="post">{hidden(action=form["action"], revision=revision, name=name, model=form.get("model", ""), confirm="yes")}'
            f'<button>Confirm {escape(form["action"])}</button> <a href="{PATH}">Cancel</a></form></section>')


def rollback_record(text, revision, name):
    """Single process-local undo. Keep only the route and its position, never a Secret or complete TOML."""
    config = tomllib.loads(text)
    caller = selected_caller(config)
    if not caller:
        raise Invalid("No matching application.")
    previous = next((r for r in config["route"] if r["name"] == name), None)
    index = caller.get("routes", []).index(name) if name in caller.get("routes", []) else None
    return revision, name, previous, follows(text).get(name), caller["name"], index


def rollback(text, rev, name, record):
    config = tomllib.loads(text)
    caller = selected_caller(config)
    if not record or record[:2] != (rev, name) or not caller or record[4] != caller["name"]:
        raise Invalid("Undo unavailable. The configuration or selected application changed.")
    _, _, previous, family, _, index = record
    current = next((r for r in config["route"] if r["name"] == name), None)
    block = route_text(previous) if previous else ""
    if family:
        block = block.replace("[[route]]\n", f"[[route]]\n# svincolo-follow {family}\n", 1)
    if current:
        text = replace_section(text, "route", name, lambda _: block)
        if previous:
            config["route"][config["route"].index(current)] = previous
        else:
            config["route"].remove(current)
    elif previous:
        config["route"].append(previous)
        text = text.rstrip() + "\n\n" + block
    if not allows_all(caller) and not (current and previous):
        if previous:
            caller["routes"].insert(index, name)
        else:
            caller["routes"].remove(name)
        def update(block):
            return re.sub(r'^routes\s*=\s*\[[^\]]*\]', "routes = " + toml_value(caller["routes"]),
                          block, count=1, flags=re.M)
        text = replace_section(text, "caller", caller["name"], update)
    if tomllib.loads(text) != config:
        raise Invalid("Cannot safely apply undo to this configuration.")
    return text


def cap_units(scope):
    units = [("soft", "Soft USD"), ("hard", "Hard USD")]
    return units + [("token_soft", "Soft tokens"), ("token_hard", "Hard tokens")] if scope == "app" else units


FIELD_LABELS = {"name": "Alias name", "model": "Model", "api_key": "API key", **dict(cap_units("app"))}


def cap_text(key, value):
    import spend
    if key.startswith("token_"):
        return "" if value is None else str(value)
    return spend.label(value)


def cap_summary(scope, rule):
    if not rule:
        return "caps · none"
    caps = (f"{label} {cap_text(key, rule.get(key)) or 'unlimited'}" for key, label in cap_units(scope))
    return f'{escape(rule.get("period", "month"))} caps · {" · ".join(caps)}'


def review_budget(form, rule, warnings):
    """Compare the saved rule with a checked form, and say when the new caps take effect at once."""
    import spend
    scope, name, period = form["scope"], form["name"], form["period"]
    updated = dict(rule, period=period, soft=spend.amount(form["soft"]), hard=spend.amount(form["hard"]))
    if scope == "app":
        updated.update({k: spend.tokens(form[k]) for k in ("token_soft", "token_hard") if k in form})
    if all(updated.get(key) is None for key, _ in cap_units(scope)):
        updated = {}
    window = spend.read("usage.json")["periods"][period]
    used = {"hard": window[scope].get(name, 0)}
    recorded = "$" + spend.label(used["hard"])
    if scope == "app" and "app_tokens" in window:
        used["token_hard"] = window["app_tokens"].get(name, 0)
        recorded += f' and {used["token_hard"]:,} tokens'
    effect = ""
    if any(updated.get(key) is not None and amount >= updated[key] for key, amount in used.items()):
        # A cap of zero stays reached in every later period.
        always = any(updated.get(key) == 0 for key in used)
        until = local_time(window["end"]) if window.get("end") and not always else "this cap is raised or removed"
        effect = f'<p role="alert">New calls will be refused until {until}.</p>'
    current = {"day": "today"}.get(period, "this " + period)
    confirm = hidden(**{k: form[k] for k in ("action", "name", "scope", "revision", "period", "soft", "hard",
                                             "token_soft", "token_hard") if k in form})
    return (f'<section class="preview" tabindex="-1" autofocus><h2>Review caps for {escape(name)}</h2>'
            f'<p><b>Before</b> · {cap_summary(scope, rule)}</p><p><b>After</b> · {cap_summary(scope, updated)}</p>'
            f'<p>Recorded · {recorded} {current}</p><p>{escape(" ".join(warnings))}</p>{effect}<form method="post">{confirm}'
            f'<button name="confirm" value="yes">Confirm caps</button> '
            f'<a href="{PATH}#{quote(f"cap-{scope}-{name}")}">Cancel</a></form></section>')


def field_problem(error, invalid, field):
    """Attributes and a message for the one input that caused an error."""
    if not error or invalid != field:
        return "", ""
    return (' aria-invalid="true" aria-describedby="field-error"',
            f'<p id="field-error" class="field-error">{escape(error)}</p>')


def saved_notice(notice):
    return f'<p role="status" tabindex="-1" autofocus>{escape(notice)}</p>' if notice else ""


def budget_forms(config, draft=None, error="", invalid="", notice="", target=""):
    if not os.environ.get("SVINCOLO_SPEND_DIR"):
        return ""
    import spend
    policies = spend.read("limits.json")
    state = spend.read("usage.json")
    version = spend.revision(policies)
    cards = []
    for scope, names in scopes(config).items():
        for name in names:
            rule = policies[scope].get(name, {})
            matches = draft and draft.get("scope") == scope and draft.get("name") == name
            saved = draft if matches else {}
            period = saved.get("period", rule.get("period", "month"))
            options = "".join(f'<option value="{p}" {"selected" if p == period else ""}>{p.title()}</option>'
                              for p in spend.PERIODS)
            windows = []
            for p in spend.PERIODS:
                window = state["periods"][p]
                usage = spend.label(window[scope].get(name, 0))
                extra = ""
                if scope == "app" and "app_tokens" in window:
                    extra = (f' · {window["app_tokens"].get(name, 0):,} tokens'
                             f' · {window.get("app_unknown", {}).get(name, 0):,} unknown')
                reset = " · resets " + local_time(window["end"]) if window.get("end") else ""
                windows.append(f'<p class="window">{p.title()} · ${usage}{extra}{reset}</p>')
            fields = []
            for key, label in cap_units(scope):
                tokens = key.startswith("token_")
                default = cap_text(key, rule.get(key))
                mark, problem = field_problem(matches and error, invalid, key)
                fields.append(f'<label>{label}<input aria-label="{label} for {scope} {escape(name)}" '
                              f'inputmode="{"numeric" if tokens else "decimal"}" name="{key}" '
                              f'placeholder="Unlimited" value="{escape(saved.get(key, default))}"{mark}></label>{problem}')
            if rule.get("reserve_micro_usd"):
                windows.append(f'<p>Reserves ${spend.label(rule["reserve_micro_usd"])} per call</p>')
            if matches:
                windows.append(f'<p>Current {cap_summary(scope, rule)}</p>')
            card = f"cap-{scope}-{name}"
            cards.append(f'<section id="{escape(card)}" class="card budget-card"><h3>{scope.title()} · {escape(name)}</h3>'
                         + (saved_notice(notice) if card == target else "") + "".join(windows)
                         + f'<form method="post">{hidden(action="budget", scope=scope, name=name, revision=version)}'
                         f'<label>Resets each<select name="period">{options}</select></label>'
                         + "".join(fields) + '<button>Save cap</button></form></section>')
    stale = [(scope, name) for scope, names in scopes(config).items()
             for name in sorted(policies[scope].keys() - set(names))]
    if stale:
        cards.append('<h3>Caps without a matching app or provider</h3><p>These names are not in the router configuration, '
                     'so their caps stop nothing. A renamed app needs a cap under its new name.</p>')
    for scope, name in stale:
        blank = {key: "" for key in ("soft", "hard", *(("token_soft", "token_hard") if scope == "app" else ()))}
        cards.append(f'<section class="card budget-card"><h3>{scope.title()} · {escape(name)}</h3>'
                     f'<p>Current {cap_summary(scope, policies[scope][name])}</p><form method="post">'
                     + hidden(action="budget", scope=scope, name=name, revision=version, period="month", **blank)
                     + f'<button>Remove<span class="sr"> caps of {escape(name)}</span></button></form></section>')
    recorded = ""
    if "recorded_at" in state:
        recorded = f'<p>Usage recorded at {local_time(state["recorded_at"])}.</p>'
        if age(state["recorded_at"]) > 120:
            recorded += ('<p role="alert">Usage is out of date. '
                         'Apps with a hard cap are refused until the collector recovers.</p>')
    return ('<h2 id="budgets">Spending caps</h2><p>Recorded USD estimates and token totals reset on UTC calendar boundaries. Weeks start Monday. '
            'Soft caps warn on the dashboard. Hard caps block new calls once recorded usage reaches the limit. '
            'Usage refreshes every 30 seconds. Unpriced charges are excluded. Blank means unlimited. '
            'Enter USD amounts like 0.250001 with a decimal point and no grouping. Enter whole token counts.</p>'
            + recorded + "".join(cards))


def checked(parse, value, field):
    try:
        return parse(value)
    except ValueError as exc:
        raise Invalid(str(exc), field) from exc


def prepare_budget(form):
    import spend
    scope, name, period = form["scope"], form["name"], form["period"]
    if period not in spend.PERIODS:
        raise Invalid("Choose day, week or month.")
    window = spend.read("usage.json")["periods"][period]
    warnings = []
    for key in ("soft", "hard"):
        value = form[key]
        if "," in value:
            if not re.fullmatch(r"[0-9]{1,9},[0-9]{1,6}", value) or len(value.split(",")[1]) == 3:
                raise Invalid("Ambiguous amount. Use a decimal point, for example 0.25, and no grouping.", key)
            value = form[key] = value.replace(",", ".")
            warnings.append(f"Confirm {key} cap of USD {value}.")
        amount = checked(spend.amount, value, key)
        if amount is not None and window[scope].get(name, 0) >= amount:
            warnings.append(f"Recorded {period} spend already reaches this {key} cap.")
        if scope == "app":
            token = checked(spend.tokens, form.get("token_" + key, ""), "token_" + key)
            if token is not None and window.get("app_tokens", {}).get(name, 0) >= token:
                warnings.append(f"Recorded {period} tokens already reach this {key} cap.")
    reserve = spend.read("limits.json")[scope].get(name, {}).get("reserve_micro_usd")
    if reserve and form["hard"] == "":
        warnings.append(f"Without a hard USD cap the reservation of ${spend.label(reserve)} per call is removed too. "
                        "A later hard cap starts without it.")
    return warnings


def log(event, **fields):
    print(json.dumps({"event": event, **fields, "time": datetime.now(timezone.utc).isoformat()}), flush=True)


def audit(action, target, before, after, outcome, change=None):
    """The change holds the old and new settings. Never pass a submitted key."""
    fields = dict(zip(("from", "to"), change)) if change else {}
    actor = os.environ.get("ALIAS_OPERATOR_ID")
    if actor:
        fields["operator"] = actor
    log("operator_change", operation=action, target=target, before=before, after=after, outcome=outcome, **fields)


class LoginFailures:
    """At most one line a minute. The count covers the attempts since the previous line."""

    def __init__(self):
        self.count = 0
        self.logged = None

    def add(self, peer):
        with LOGIN_LOCK:
            self.count += 1
            now = time.monotonic()
            if self.logged is None or now - self.logged >= 60:
                log("login_failed", peer=peer, count=self.count)
                self.count, self.logged = 0, now


LOGIN_FAILURES = LoginFailures()


# Artificial Analysis Intelligence Index, max effort, 27 Dec 2026.
# Scores and USD per million tokens apply only to these exact releases.
BENCHMARK = {
    "claude-haiku-5-5": (34, "0.10", "0.50"),
    "gpt-6-luna": (24, "0.10", "0.50"),
    "gpt-6.2-sol": (54, "2", "10"),
    "claude-sonnet-5-6": (59, "2", "10"),
    "claude-opus-5-6": (65, "4", "20"),
    "gpt-6.3-astra": (61, "8", "40"),
}
TIER_GUIDE = {
    "low": "Extraction and labels · cost first",
    "medium": "Summaries and translation · balanced",
    "high": "Complex analysis · quality first",
}


def tier_details(config, name, route, inactive):
    if name not in TIERS:
        return ""
    purpose = TIER_GUIDE[name]
    def row(label, model):
        score = BENCHMARK.get(model)
        if not score:
            return f"<p>{label} · {escape(model)} · unrated</p>"
        slug = model.replace(".", "-")
        return (f'<p>{label} · {escape(model)}<br><a href="https://artificialanalysis.ai/models/{slug}" '
                f'rel="noreferrer">AA {score[0]}</a> · ${score[1]} / ${score[2]}</p>')

    backup = config.get("server", {}).get("chat_fallbacks", {}).get(name)
    other = next((r for r in config["route"] if r["name"] == backup), None)
    details = "<p>Managed Chat fallback · Off</p>"
    if other:
        unavailable = inactive | {u["name"] for u in config.get("upstream", []) if u.get("disabled")}
        label = "Fallback unavailable" if other["upstream"] in unavailable else "Automatic Chat fallback"
        details = row(label, other.get("upstream_model", backup))
    return ('<div style="overflow-wrap:anywhere"><strong>' + purpose + '</strong>'
            + row("Primary", route["upstream_model"]) + details
            + '<small>AA Intelligence Index · max effort · USD per million input / output tokens · 27 Dec 2026</small></div>')


def document(title, home, content):
    return f"""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<link rel="icon" href="favicon.ico?v=2"><title>{title} · Svincolo</title>
<script id="appearance-script">{EDITOR_SCRIPT}</script><style>{EDITOR_CSS}</style></head>
<body><header class="top"><div class="top-inner">
{home}{APPEARANCE_CONTROL}</div></header>
<main>{content}</main></body></html>"""


def error_page(message):
    # Shown before login too, so it links to nothing but the editor.
    return document("Operator settings", '<span class="brand">Svincolo</span>',
                    f'<h1>Operator settings</h1><p role="alert">{escape(message)}</p><p><a href="{PATH}">Open the editor</a></p>')


def page(text, revision, notice="", states=None, *, draft=None, error="", invalid="", review="", undo=None, target=""):
    config = tomllib.loads(text)
    states = states or {}
    draft = draft or {}
    inactive = {name for name, status in states.items() if status.split(" · ")[0] != "Active"}
    caller, targets, aliases = route_index(config, inactive)

    def fields(action, name=""):
        return hidden(action=action, revision=revision) + (hidden(name=name) if name else "")

    key_forms = []
    for provider in sorted(provider_key_files(config)):
        label = PROVIDERS[provider][0]
        status = states.get(provider, "Key required")
        css = ("key-rejected" if "rejected" in status else
               "key-active" if status == "Active" else "key-pending")
        disabled = "" if verifier_enabled() else " disabled"
        editing = draft.get("action") == "provider_key" and draft.get("name") == provider
        mark, problem = field_problem(editing and error, invalid, "api_key")
        card = "key-" + provider
        key_forms.append(f'<section id="{card}" class="card key-card"><h3 class="{css}">{escape(label)} API key · {escape(status)}</h3>'
                         f'{saved_notice(notice) if card == target else ""}'
                         f'<details class="key-editor"{" open" if editing else ""}><summary>{"Replace" if status.startswith("Active") else "Add"} {escape(label)} key</summary>'
                         f'<form method="post">{fields("provider_key", provider)}'
                         f'<label>New {escape(label)} API key<input type="password" name="api_key" '
                         f'autocomplete="new-password" spellcheck="false" maxlength="1024" required{disabled}{mark}></label>{problem}'
                         f'<button{disabled}>Submit key</button></form></details></section>')
    keys_section = ('<section id="provider-keys" class="settings-section"><h2>Provider API keys</h2>'
                    f'<p class="section-description">{worker_message()} A working key stays active during verification.</p>'
                    '<div class="provider-grid">' + "".join(key_forms) + "</div></section>") if key_forms else ""
    followers = follows(text)
    latest = dict(LATEST_FAMILY.findall(text))

    def select(name, current=None, family_only=False, rejected=False):
        label = "Model family" if family_only else "Destination model"
        choices = {}
        for family, dest in sorted(latest.items()):
            if dest in targets:
                title = family.replace("-", " ").title()
                choices["latest/" + family] = title if family_only else f"Latest {title} · {dest}"
        if not family_only:
            for model, route in targets.items():
                choices[model] = f"{model} · {', '.join(route['surfaces'])}"
        options = []
        if current not in choices:
            prompt = "Choose a family" if family_only else "Choose a model"
            options.append(f'<option value="" selected disabled>{prompt}</option>')
        for value, caption in choices.items():
            selected = " selected" if value == current else ""
            options.append(f'<option value="{escape(value)}"{selected}>{escape(caption)}</option>')
        disabled = "" if choices else " disabled"
        mark, problem = field_problem(rejected and error, invalid, "model")
        return (f'<label>{label}<span class="sr"> for {escape(name)}</span>'
                f'<select name="model" required{disabled}{mark}>' + "".join(options) + f"</select></label>{problem}"), disabled

    shared_cards, custom_cards = [], []
    names = [name for name in ("low", "medium", "high") if name in aliases] + sorted(aliases.keys() - TIERS)
    for name in names:
        route = aliases[name]
        callers = callers_for(config, name)
        remove = ""
        protected = protected_alias(config, name)
        if not protected and not fallback_primary(config, name) and name not in TIERS and caller and callers == [caller["name"]]:
            remove = (f'<details class="alias-removal"><summary>Remove alias<span class="sr"> {escape(name)}</span></summary>'
                      f'<form method="post">{fields("delete", name)}'
                      f'<button class="danger">Review removal of {escape(name)}</button></form></details>')
        current = "latest/" + followers[name] if name in followers else route["upstream_model"]
        editing = draft.get("action") == "update" and draft.get("name") == name
        selector, disabled = select(name, draft.get("model", current) if editing else current, name in TIERS, editing)
        description = escape(route_label(config, route, followers.get(name)))
        unavailable = '<p class="route-alert">Current destination unavailable</p>' if (
            route["upstream"] in inactive or route["upstream_model"] not in targets) else ""
        controls = (f'<form method="post">{fields("update", name)}{selector}'
                    f'<button{disabled}>Review destination<span class="sr"> for {escape(name)}</span></button></form>{remove}')
        if not caller:
            controls = ""
        elif protected:
            controls = '<p>Per-API grants or routing contract · edit in configuration</p>'
        card = (f'<section id="alias-{escape(name)}" class="route card alias-card"><h2>{escape(name)}</h2>'
                f'<p class="active-model">{description}</p>{unavailable}'
                f'{tier_details(config, name, route, inactive)}'
                f'<p class="alias-scope">Used by {escape(", ".join(callers)) or "no app"}</p>'
                f'{controls}</section>')
        (shared_cards if name in TIERS else custom_cards).append(card)
    if caller:
        draft_create = draft if draft.get("action") == "create" else {}
        selector, disabled = select("new alias", draft_create.get("model"), rejected=bool(draft_create))
        mark, problem = field_problem(draft_create and error, invalid, "name")
        create = (f'<section id="create-alias" class="card create-card"><h2>Create an alias for {escape(caller["name"])}</h2>'
                  f'<form method="post">{fields("create")}'
                  rf'<label>Alias name<input name="name" value="{escape(draft_create.get("name", ""))}" pattern="[a-z][a-z0-9_\-]{{0,62}}" required maxlength="63"{mark}></label>{problem}'
                  f'{selector}<button{disabled}>Review new alias</button></form></section>')
        context = f'Editing {escape(caller["name"])}. Changes apply to every app listed in the preview.'
        if not targets:
            context += " No managed destinations are available for this application."
    else:
        create = ""
        apps = ", ".join(c["name"] for c in config.get("caller", [])) or "none"
        context = (f'Aliases are read-only. ALIAS_CALLER is "{escape(caller_name(config))}", which matches no application. '
                   f'Available apps: {escape(apps)}.')
    try:
        budgets = budget_forms(config, draft if draft.get("action") == "budget" else None, error, invalid, notice, target)
    except (OSError, KeyError, ValueError):
        budgets = '<p id="budgets">Budget data unavailable. Check the collector and spending directory.</p>'
    labels = card_labels(config)

    def error_link():
        """Name the card and field of the rejected form, and link to its card."""
        action, name = draft.get("action"), draft.get("name", "")
        if action == "create" and caller:
            card, label = "create-alias", "New alias"
        elif action in ("update", "delete", "undo") and name in aliases:
            card, label = "alias-" + name, name
        else:
            card = f'cap-{draft.get("scope")}-{name}' if action == "budget" else "key-" + name
            label = labels.get(card)
        if not label:
            return ""
        field = FIELD_LABELS.get(invalid)
        return f'<a href="#{quote(card)}">{escape(label)}{" · " + field if field else ""}</a> · '

    links = ('<a href="#budgets">Spending caps</a>' if budgets else '') + (
        '<a href="#provider-keys">Provider API keys</a>' if keys_section else '')
    nav = f'<nav aria-label="Operator settings">{links}</nav>' if links else ''
    reverse = ""
    if undo and undo[0] == revision:
        reverse = (f'<form method="post">{fields("undo", undo[1])}'
                   f'<button>Review undo for {escape(undo[1])}</button></form>')
    failure = f'<p id="form-error" tabindex="-1" autofocus role="alert">{error_link()}{escape(error)}</p>' if error else ""
    feedback = f'<p role="status">{escape(notice)}</p>' if notice and target not in labels else ""
    home = (f'<a class="brand" href="{escape(os.environ.get("DASHBOARD_URL", "/"), quote=True)}">'
            '<img src="favicon.ico?v=2" alt="">Svincolo dashboard</a>\n')
    return document("Operator settings", home, f"""<header class="title-lockup"><h1>Model aliases</h1><span class="fork-art" aria-hidden="true"></span></header>{nav}
{failure}{feedback}{review}<p>{context}</p>{application_status(text)}{reverse}
{create}<div id="aliases" class="alias-grid">{"".join(shared_cards)}{"".join(custom_cards)}</div>{keys_section}{budgets}
<footer><a href="https://github.com/vitofico/svincolo/blob/main/CHANGELOG.md" rel="noreferrer">What’s new</a></footer>
""")


class Handler(BaseHTTPRequestHandler):
    timeout = 30  # A silent client must not keep its thread forever.

    def log_message(self, *_):
        pass

    def send(self, status, body="", **headers):
        data = body.encode()
        self.send_response(status)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Content-Security-Policy",
                         "default-src 'none'; img-src 'self'; style-src 'unsafe-inline'; "
                         "form-action 'self'; frame-ancestors 'none'; base-uri 'none'; "
                         f"script-src 'sha256-{APPEARANCE_HASH}'")
        for k, v in headers.items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(data)

    def fail(self, status, message, **headers):
        if status == 503:
            headers["Retry-After"] = "10"
        self.send(status, error_page(message), **headers)

    def fail_with(self, exc, status, message):
        reason = {"status": exc.code} if isinstance(exc, HTTPError) else {"error": type(exc).__name__}
        log("editor_error", method=self.command, **reason)
        self.fail(status, message)

    def authorized(self):
        if urlsplit(self.path).path != PATH:
            self.send(404)
            return False
        scheme, _, encoded = self.headers.get("Authorization", "").partition(" ")
        try:
            raw = base64.b64decode(encoded, validate=True)
        except ValueError:
            raw = b""
        if scheme.lower() != "basic" or not hmac.compare_digest(hashlib.sha256(raw).hexdigest(), DIGEST.read_text().strip()):
            if encoded:
                LOGIN_FAILURES.add(self.client_address[0])
            self.fail(401, "Operator login required.", **{"WWW-Authenticate": 'Basic realm="Svincolo operator"'})
            return False
        return True

    def do_GET(self):
        if urlsplit(self.path).path == PATH + "favicon.ico":
            icon = Path(__file__).with_name("favicon.ico").read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "image/x-icon")
            self.send_header("Content-Length", str(len(icon)))
            self.end_headers()
            self.wfile.write(icon)
            return
        if not self.authorized():
            return
        try:
            rev, text, states = kubernetes(availability=True)
            query = parse_qs(urlsplit(self.path).query, keep_blank_values=True)
            notices = {"saved": "Spending cap saved.", "alias-saved": "Alias settings saved. Check application status below.",
                       "key-submitted": "Candidate submitted. Check the provider status for the verification result."}
            key = next((key for key in notices if key in query), None)
            body = page(text, rev, notices.get(key, ""), states, undo=self.undo, target=query[key][0] if key else "")
        except (OSError, ValueError, KeyError) as exc:
            self.fail_with(exc, 503, "Router configuration unavailable.")
            return
        self.send(200, body)

    undo = None

    def do_POST(self):
        if not self.authorized():
            return
        origin = self.headers.get("Origin")
        if origin is not None and origin not in ORIGINS:
            log("editor_error", method=self.command, error="unknown_origin", origin=origin[:200])
            self.fail(403, "The address of this page is not in ALIAS_ORIGIN. Add it to the editor settings to save changes.")
            return
        if origin is None or self.headers.get_content_type() != "application/x-www-form-urlencoded":
            log("editor_error", method=self.command, error="unexpected_form")
            self.fail(403, "Open the editor to submit this change.")
            return
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 4096:
                raise Invalid("Invalid form size.")
            try:
                body = self.rfile.read(size)
            except TimeoutError as exc:
                self.fail_with(exc, 408, "The form did not arrive in time. Open the editor and try again.")
                return
            values = parse_qs(body.decode(), strict_parsing=True, keep_blank_values=True, max_num_fields=11)
            if any(len(v) != 1 for v in values.values()):
                raise Invalid("Duplicate form field.")
            form = {k: v[0] for k, v in values.items()}
            with WRITE_LOCK:
                self.submit(form)
        except (ValueError, KeyError) as exc:
            self.fail_with(exc, 400, "Invalid form. Open the editor and try again.")
        except HTTPError as exc:
            self.fail_with(exc, 409 if exc.code in (409, 422) else 503, "Save failed. Open the editor and try again.")
        except OSError as exc:
            self.fail_with(exc, 503, "Router configuration unavailable.")

    def submit(self, form):
        action, name = form["action"], form["name"]
        if action not in {"create", "update", "delete", "undo", "provider_key", "budget"}:
            raise Invalid("Unknown action.")
        rev, text, states = kubernetes(availability=True)
        config = tomllib.loads(text)
        known = {r["name"] for r in config.get("route", [])}
        target = name if name in known else None
        before = rev

        def invalid(message, status=400, field=""):
            safe = {k: v for k, v in form.items() if k != "api_key"}
            audit(action, target, before, None, "conflict" if status == 409 else "rejected")
            self.send(status, page(text, rev, states=states, draft=safe, error=message, invalid=field))

        try:
            if action == "budget":
                import spend
                scope = form["scope"]
                configured = name in scopes(config).get(scope, ())
                policies = spend.read("limits.json")
                cleared = not any(form.get(key) for key, _ in cap_units(scope))
                if not configured and not (cleared and name in policies.get(scope, {})):
                    raise Invalid("Unknown app or provider.")
                target = scope + "/" + name
                before = spend.revision(policies)
                if form["revision"] != before:
                    invalid("This policy changed. Compare the current limits before resubmitting.", 409)
                    return
                warnings = prepare_budget(form)
                if warnings and form.get("confirm") != "yes":
                    review = review_budget(form, policies[scope].get(name, {}), warnings)
                    self.send(200, page(text, rev, states=states, review=review))
                    return
                options = {k: form[k] for k in ("token_soft", "token_hard") if scope == "app" and k in form}
                spend.save(before, scope, name, form["period"], form["soft"], form["hard"], **options)
                saved = spend.read("limits.json")
                audit(action, target, before, spend.revision(saved), "saved",
                      (policies[scope].get(name), saved[scope].get(name)))
                self.send(303, Location=PATH + "?saved=" + quote(f"cap-{scope}-{name}"))
                return
            if form["revision"] != rev:
                invalid("The catalog changed. Compare the displayed destination with the draft and review again.", 409)
                return
            if action == "provider_key":
                if not verifier_enabled():
                    raise Invalid("Configure the verification worker before staging a key.")
                target = name if name in PROVIDERS else None
                after = save_provider_key(config, rev, name, form["api_key"])
                audit(action, target, before, after, "staged")
                self.send(303, Location=PATH + "?key-submitted=key-" + name)
                return
            if action == "undo":
                updated = rollback(text, rev, name, self.undo)
            else:
                inactive = {key for key, status in states.items() if status.split(" · ")[0] != "Active"}
                updated = edit(text, action, name, form.get("model", ""), inactive)
            target = name
            if updated == text:
                self.send(200, page(text, rev, "No change needed.", states, undo=self.undo))
                return
            if form.get("confirm") != "yes":
                self.send(200, page(text, rev, states=states, review=preview(text, updated, form, rev)))
                return
            new_rev = kubernetes([{"op": "test", "path": "/metadata/resourceVersion", "value": rev},
                                  {"op": "replace", "path": "/data/svincolo.toml",
                                   "value": base64.b64encode(updated.encode()).decode()}])
            type(self).undo = None if action == "undo" else rollback_record(text, new_rev, name)
            audit(action, target, before, new_rev, "saved", (alias_state(text, name), alias_state(updated, name)))
            self.send(303, Location=PATH + "?alias-saved")
        except HTTPError as exc:
            if exc.code in (409, 422):
                invalid("The configuration changed during save. Reload before trying again.", 409)
            else:
                audit(action, target, before, None, "unavailable")
                raise
        except ValueError as exc:
            if isinstance(exc, Invalid) or (action == "budget" and type(exc) is ValueError):
                invalid(str(exc), 409 if "Another operator" in str(exc) else 400, getattr(exc, "field", ""))
            else:
                invalid("Unable to apply this edit safely. Review the current configuration.")


if __name__ == "__main__":
    if sys.argv[1:] == ["--check"]:
        print(json.dumps({"namespace": NAMESPACE, "secret_name": SECRET_NAME, "account_dir": str(ACCOUNT),
                          "operator_digest_file": str(DIGEST), "verifier_enabled": verifier_enabled(), "origins": sorted(ORIGINS),
                          "caller": os.environ.get("ALIAS_CALLER")}))
    elif len(sys.argv) > 1:
        raise SystemExit("Usage: editor.py [--check]")
    else:
        for path in (ACCOUNT / "ca.crt", ACCOUNT / "token", DIGEST):
            if not path.is_file() or not os.access(path, os.R_OK):
                raise SystemExit(f"Editor mount unavailable. Check {path}")
        def stop(*_):
            # A save in progress must still reach the audit log and the browser.
            WRITE_LOCK.acquire(timeout=20)
            sys.exit(0)

        # As PID 1 in a container the default action of SIGTERM would be ignored.
        for number in (signal.SIGTERM, signal.SIGINT):
            signal.signal(number, stop)
        ThreadingHTTPServer(("0.0.0.0", 8082), Handler).serve_forever()
