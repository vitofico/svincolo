"""Svincolo operator UI for managing aliases that are visible to Spunto."""

import base64
import copy
import hashlib
import hmac
import json
import os
import re
import ssl
import tomllib
from html import escape
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlsplit
from urllib.request import HTTPSHandler, HTTPRedirectHandler, Request, build_opener

PATH = "/svincolo/aliases/"
ORIGINS = set(os.environ.get("ALIAS_ORIGIN", "http://localhost:8082").split(","))
ACCOUNT = Path("/var/run/secrets/kubernetes.io/serviceaccount")
SECRET = "https://kubernetes.default.svc/api/v1/namespaces/svincolo/secrets/svincolo-config"
DIGEST = Path("/run/operator/digest")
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
APPEARANCE_HASH = base64.b64encode(hashlib.sha256(APPEARANCE_SCRIPT.encode()).digest()).decode()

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
"""


class Invalid(ValueError):
    pass


def route_index(config, inactive=()):
    spunto = next(c for c in config["caller"] if c["name"] == "spunto")
    routes = {r["name"]: r for r in config["route"] if r["name"] in spunto["routes"]}
    targets = {k: r for k, r in routes.items() if "upstream_model" not in r
               and r["upstream"] not in inactive and r["surfaces"].get("chat") == "managed"}
    aliases = {k: r for k, r in routes.items() if "upstream_model" in r
               and r["surfaces"].get("chat") == "managed"}
    return spunto, targets, aliases


def replace_section(text, table, name, transform):
    blocks = re.split(r"(?=^\[\[)", text, flags=re.M)
    matches = [i for i, block in enumerate(blocks) if block.startswith(f"[[{table}]]")
               and tomllib.loads(block)[table][0]["name"] == name]
    if len(matches) != 1:
        raise Invalid("The configuration changed. Reload the page.")
    i = matches[0]
    blocks[i] = transform(blocks[i])
    return "".join(blocks)


def toml_value(value):
    if isinstance(value, dict):
        return "{ " + ", ".join(k + " = " + toml_value(v) for k, v in value.items()) + " }"
    return json.dumps(value, ensure_ascii=False)


def route_text(route):
    return "[[route]]\n" + "".join(f"{k} = {toml_value(v)}\n" for k, v in route.items()) + "\n"


def callers_for(config, name):
    return [c["name"] for c in config["caller"] if name in c["routes"] or "*" in c["routes"]]


def edit(text, action, name, model, inactive=()):
    config = tomllib.loads(text)
    spunto, targets, aliases = route_index(config, inactive)
    existing = aliases.get(name)
    family = None
    if name in TIERS and action in ("create", "update") and not model.startswith("latest/"):
        raise Invalid("Choose a model family for this alias.")
    if model.startswith("latest/"):
        family = model.removeprefix("latest/")
        latest = dict(re.findall(r"^# svincolo-latest (sol|terra|haiku) ([a-z0-9.-]+)$", text, re.M))
        if family not in latest:
            raise Invalid("No current release available for this family.")
        model = latest[family]
    if action == "create":
        if not NAME.fullmatch(name) or name.startswith(("gpt-", "claude-")):
            raise Invalid("Use a short alias starting with a lowercase letter. Provider model names are reserved.")
        if any(r["name"] == name for r in config["route"]):
            raise Invalid("This route name is already in use.")
    elif action not in ("update", "delete") or not existing:
        raise Invalid("Select an existing alias.")
    if action == "delete":
        if name in TIERS or callers_for(config, name) != ["spunto"]:
            raise Invalid("Only custom aliases used exclusively by Spunto can be removed here.")
        config["route"].remove(existing)
        spunto["routes"].remove(name)
        text = replace_section(text, "route", name, lambda _: "")
    else:
        if model not in targets:
            raise Invalid("Choose a catalog model available to Spunto.")
        route = copy.deepcopy(targets[model])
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
                raise Invalid("This alias has provider-specific modes. Select a model from the same provider.")
            config["route"][config["route"].index(existing)] = route
            text = replace_section(text, "route", name, lambda _: serialize())
        else:
            config["route"].append(route)
            spunto["routes"].append(name)
            text = text.rstrip() + "\n\n" + serialize()
    if action in ("create", "delete"):
        def update_caller(block):
            return re.sub(r'^routes\s*=\s*\[[^\]]*\]', "routes = " + toml_value(spunto["routes"]),
                          block, count=1, flags=re.M)
        text = replace_section(text, "caller", "spunto", update_caller)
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
                states = {u["name"]: "Key required" for u in config.get("upstream", [])
                          if u["name"] in PROVIDERS}
                for name, file in provider_key_files(config).items():
                    states[name] = provider_state(data, name, file)
                return (*snapshot, states)
            return snapshot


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


def provider_state(data, provider, filename):
    active = base64.b64decode(data.get(filename, "")).strip()
    proof = base64.b64decode(data.get(provider + ".verified", ""))
    status = "Active" if active and hmac.compare_digest(hashlib.sha256(active).hexdigest().encode(), proof) else "Key required"
    if provider + ".pending" in data:
        return status + " · verification pending"
    if provider + ".rejected" in data:
        return status + " · last submission rejected"
    return status


def save_provider_key(config, revision, provider, value):
    filename = provider_key_files(config).get(provider)
    if filename is None:
        raise Invalid("Choose a configured provider.")
    if not re.fullmatch(r"[!-~]{1,1024}", value):
        raise Invalid("Enter a single API key without spaces.")
    kubernetes([{"op": "test", "path": "/metadata/resourceVersion", "value": revision},
                {"op": "add", "path": "/data/" + provider + ".pending",
                 "value": base64.b64encode(value.encode("ascii")).decode("ascii")}])


def scopes(config):
    return {"app": sorted(c["name"] for c in config["caller"]),
            "provider": sorted({u.get("provider", u["name"]) for u in config["upstream"]})}


def budget_forms(config):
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
            period = rule.get("period", "month")
            options = "".join(f'<option value="{p}" {"selected" if p == period else ""}>{p.title()}</option>'
                              for p in spend.PERIODS)
            usage = state["periods"][period][scope].get(name, 0)
            fields = "".join(f'<label>{kind.title()} cap (USD)<input aria-label="{kind} cap for {escape(name)}" '
                             f'inputmode="decimal" name="{kind}" placeholder="Unlimited" value="{spend.label(rule.get(kind))}"></label>'
                             for kind in ("soft", "hard"))
            cards.append(f'<section><h3>{scope.title()} · {escape(name)}</h3>'
                         f'<p>Recorded this {period}: ${spend.label(usage)}</p>'
                         f'<form method="post"><input type="hidden" name="action" value="budget">'
                         f'<input type="hidden" name="scope" value="{scope}"><input type="hidden" name="name" value="{escape(name,quote=True)}">'
                         f'<input type="hidden" name="revision" value="{version}"><label>Resets each<select name="period">{options}</select></label>'
                         f'{fields}<button>Save cap</button></form></section>')
    return ('<h2 id="budgets">Spending caps</h2><p>USD estimates reset on UTC calendar boundaries. Weeks start Monday. '
            'Soft caps warn on the dashboard. Hard caps block new calls once recorded spend reaches the limit. '
            'Usage refreshes every 30 seconds. Unpriced usage is excluded. Leave a limit blank for unlimited.</p>'
            + "".join(cards))


def page(text, revision, notice="", states=None):
    config = tomllib.loads(text)
    states = states or {}
    _, targets, aliases = route_index(config, {name for name, status in states.items() if status.split(" · ")[0] != "Active"})
    def fields(action, name=""):
        return (f'<input type="hidden" name="action" value="{action}">'
                f'<input type="hidden" name="revision" value="{escape(revision, quote=True)}">'
                + (f'<input type="hidden" name="name" value="{escape(name, quote=True)}">' if name else ""))
    key_forms = []
    for provider in sorted(provider_key_files(config)):
        label = PROVIDERS[provider][0]
        status = states.get(provider, "Key required")
        status_class = ("key-rejected" if "rejected" in status else
                        "key-active" if status == "Active" else "key-pending")
        key_forms.append(f'<form method="post">{fields("provider_key", provider)}'
                         f'<label><span class="{status_class}">{escape(label)} API key · {escape(status)}</span>'
                         '<input type="password" name="api_key" '
                         'autocomplete="new-password" spellcheck="false" maxlength="1024" required></label>'
                         '<button>Submit key</button></form>')
    keys_section = ('<section id="provider-keys"><h2>Provider API keys</h2>'
                    '<p>The hourly catalog check verifies submitted keys before activating them. A working key stays active during verification.</p>'
                    + "".join(key_forms) + "</section>") if key_forms else ""
    followers = {}
    for block in re.split(r"(?=^\[\[)", text, flags=re.M):
        following = re.search(r"^# svincolo-follow (sol|terra|haiku)$", block, re.M)
        if following and block.startswith("[[route]]"):
            followers[tomllib.loads(block)["route"][0]["name"]] = following[1]
    latest = dict(re.findall(r"^# svincolo-latest (sol|terra|haiku) ([a-z0-9.-]+)$", text, re.M))
    def select(current=None, family_only=False):
        label = "Model family" if family_only else "Destination model"
        choices = {}
        for family, dest in sorted(latest.items()):
            if dest in targets:
                choices["latest/" + family] = family.title() if family_only else f"Latest {family.title()} · {dest}"
        if not family_only:
            for model, route in sorted(targets.items()):
                choices[model] = f"{model} · {', '.join(route['surfaces'])}"
        options = []
        if current not in choices:
            prompt = "Choose a family" if family_only else "Choose a model"
            options.append(f'<option value="" selected disabled>{prompt}</option>')
        for value, caption in choices.items():
            selected = " selected" if value == current else ""
            options.append(f'<option value="{escape(value, quote=True)}"{selected}>{escape(caption)}</option>')
        return f'<select aria-label="{label}" name="model" required>' + "".join(options) + "</select>"
    cards = []
    for name, r in aliases.items():
        callers = callers_for(config, name)
        remove = ""
        if name not in TIERS and callers == ["spunto"]:
            remove = (f'<details><summary>Remove alias</summary><form method="post">{fields("delete", name)}'
                      f'<button>Confirm removal of {escape(name)}</button></form></details>')
        current = "latest/" + followers[name] if name in followers else r["upstream_model"]
        cards.append(f'<section class="route"><h2>{escape(name)}</h2><p>Used by {escape(", ".join(callers))}</p>'
                     f'<form method="post">{fields("update", name)}{select(current, family_only=name in TIERS)}'
                     f'<button>Save destination</button></form>{remove}</section>')
    budgets = budget_forms(config)
    links = ('<a href="#budgets">Spending caps</a>' if budgets else '') + (
        '<a href="#provider-keys">Provider API keys</a>' if key_forms else '')
    nav = f'<nav aria-label="Operator settings">{links}</nav>' if links else ''
    return rf"""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<link rel="icon" href="favicon.ico?v=2"><title>Operator settings · Svincolo</title>
<script id="appearance-script">{APPEARANCE_SCRIPT}</script><style>{EDITOR_CSS}</style></head>
<body><header class="top"><div class="top-inner">
<a class="brand" href="{escape(os.environ.get('DASHBOARD_URL', '/'), quote=True)}"><img src="favicon.ico?v=2" alt="">Svincolo dashboard</a>
{APPEARANCE_CONTROL}</div></header>
<main><header class="title-lockup"><h1>Model aliases</h1><span class="fork-art" aria-hidden="true"></span></header>{nav}
<p>New aliases appear in Spunto. Saving a shared alias changes its destination for every app listed.</p>
{('<p role="status">'+escape(notice)+'</p>') if notice else ''}
<section><h2>Create an alias</h2><form method="post">{fields("create")}<input aria-label="Alias name" name="name" placeholder="Alias name" pattern="[a-z][a-z0-9_\-]{{0,62}}" required maxlength="63">{select()}<button>Create alias</button></form></section>
{''.join(cards)}{keys_section}{budgets}
<footer><a href="https://github.com/vitofico/svincolo/blob/main/CHANGELOG.md">What’s new</a></footer>
</main></body></html>"""


class Handler(BaseHTTPRequestHandler):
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
            self.send(401, "Operator login required.", **{"WWW-Authenticate": 'Basic realm="Svincolo operator"'})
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
            self.send(200, page(text, rev, "Changes saved."
                                if self.path == PATH + "?saved" else "", states))
        except (OSError, ValueError, KeyError):
            self.send(503, "Router configuration unavailable.")

    def do_POST(self):
        if not self.authorized():
            return
        if self.headers.get("Origin") not in ORIGINS or self.headers.get_content_type() != "application/x-www-form-urlencoded":
            self.send(403, "Open the editor to submit this change.")
            return
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 4096:
                raise Invalid("Invalid form size.")
            form = parse_qs(self.rfile.read(size).decode(), strict_parsing=True, keep_blank_values=True, max_num_fields=7)
            if any(len(v) != 1 for v in form.values()):
                raise Invalid("Duplicate form field.")
            if form.get("action") in (["update"], ["create"]):
                rev, text, states = kubernetes(availability=True)
            else:
                rev, text = kubernetes()
                states = {}
            if form.get("action") == ["budget"]:
                import spend
                scope, name = form["scope"][0], form["name"][0]
                if name not in scopes(tomllib.loads(text)).get(scope, ()):
                    raise Invalid("Unknown app or provider.")
                try:
                    spend.save(form["revision"][0], scope, name, form["period"][0], form["soft"][0], form["hard"][0])
                except ValueError as exc:
                    raise Invalid(str(exc)) from exc
                self.send(303, Location=PATH + "?saved#budgets")
                return
            if form.get("revision") != [rev]:
                self.send(409, "The catalog changed. Reload the editor and submit again.")
                return
            if form.get("action") == ["provider_key"]:
                save_provider_key(tomllib.loads(text), rev, form["name"][0], form["api_key"][0])
                self.send(303, Location=PATH + "?saved#provider-keys")
                return
            updated = edit(text, form["action"][0], form["name"][0], form.get("model", [""])[0],
                           {name for name, status in states.items() if status.split(" · ")[0] != "Active"})
            if updated != text:
                kubernetes([{"op":"test", "path":"/metadata/resourceVersion", "value":rev},
                            {"op":"replace", "path":"/data/svincolo.toml",
                             "value":base64.b64encode(updated.encode()).decode()}])
            self.send(303, Location=PATH + "?saved")
        except Invalid as exc:
            self.send(400, escape(str(exc)))
        except (ValueError, KeyError):
            self.send(400, "Invalid form.")
        except HTTPError as exc:
            self.send(409 if exc.code in (409, 422) else 503, "Save failed. Reload the editor and try again.")
        except OSError:
            self.send(503, "Router configuration unavailable.")


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8082), Handler).serve_forever()
