import base64
from contextlib import contextmanager
import http.client
import importlib.util
import io
from pathlib import Path
import re
import runpy
import socket
import sys
import tempfile
from threading import Thread
import time
import tomllib
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError


spec = importlib.util.spec_from_file_location(
    "alias_editor", Path(__file__).resolve().parents[1] / "deploy/alias-ui/editor.py"
)
assert spec is not None and spec.loader is not None
editor = importlib.util.module_from_spec(spec)
spec.loader.exec_module(editor)

CONFIG = '''
# svincolo-latest sol sol
# svincolo-latest haiku haiku
[[caller]]
name = "spunto"
routes = ["high", "sol", "haiku"]
[[caller]]
name = "quire"
routes = ["high"]
[[route]]
name = "sol"
upstream = "openai"
locality = "cloud"
surfaces = { chat = "managed", responses = "raw" }
[[route]]
name = "haiku"
upstream = "anthropic"
locality = "cloud"
surfaces = { chat = "managed", messages = "raw" }
[[route]]
name = "high"
upstream_model = "sol"
upstream = "openai"
locality = "cloud"
default_max_tokens = 8192
validation_retries = 1
surfaces = { chat = "managed", responses = "raw" }
'''


LOGIN = {"Authorization": "Basic " + base64.b64encode(b"operator:fixture").decode()}


@contextmanager
def budgets(**used):
    """An editor and a spending directory with the same recorded usage in every period."""
    with tempfile.TemporaryDirectory() as d, patch.dict(editor.os.environ, {"SVINCOLO_SPEND_DIR": d}):
        module = SimpleNamespace(**runpy.run_path(str(Path(__file__).resolve().parents[1] / "deploy/cost-ui/spend.py")))
        module.initialize()
        window = dict(app=used, provider={}, app_tokens={}, app_unknown={}, end=1793491200)
        module.atomic("usage.json", {"periods": dict.fromkeys(module.PERIODS, window)})
        obj = object.__new__(editor.Handler)
        obj.send = Mock()
        log = io.StringIO()
        with patch.dict(sys.modules, {"spend": module}), patch("sys.stdout", log), \
                patch.object(editor, "kubernetes", return_value=("1", CONFIG, {})):
            yield obj, module, log


@contextmanager
def serving():
    """The real server, a login and a log. Kubernetes answers with CONFIG unless a test changes it."""
    with tempfile.TemporaryDirectory() as d:
        digest = Path(d) / "digest"
        digest.write_text(editor.hashlib.sha256(b"operator:fixture").hexdigest())
        server = editor.ThreadingHTTPServer(("127.0.0.1", 0), editor.Handler)
        log = io.StringIO()
        with server, patch.object(editor, "DIGEST", digest), patch("sys.stdout", log), \
                patch.object(editor, "LOGIN_FAILURES", editor.LoginFailures()), \
                patch.object(editor, "kubernetes", return_value=("1", CONFIG, {})) as kubernetes:
            Thread(target=server.serve_forever, daemon=True).start()

            def call(method="GET", body=None, **headers):
                link = http.client.HTTPConnection(*server.server_address, timeout=5)
                link.request(method, editor.PATH, body, {**LOGIN, **headers})
                response = link.getresponse()
                text = response.read().decode()
                link.close()
                return response, text

            try:
                yield call, kubernetes, log, server.server_address
            finally:
                server.shutdown()


class AliasEditorTest(unittest.TestCase):
    def test_appearance_settings_match_the_standalone_report(self):
        root = Path(__file__).resolve().parents[1]
        report = runpy.run_path(str(root / "scripts/cost-report.py"))
        self.assertEqual(editor.APPEARANCE_SCRIPT, report["APPEARANCE_SCRIPT"])
        self.assertEqual(editor.APPEARANCE_CONTROL, report["APPEARANCE_CONTROL"])
        html = editor.page(CONFIG, "123")
        self.assertIn('<select name="appearance"><option value="system">System</option>', html)
        self.assertIn('<select name="background"><option value="original">Original</option>', html)
        self.assertIn('<option value="fork">Blue fork</option>', html)

    def test_key_forms_and_inactive_destinations(self):
        config = CONFIG + """
[[upstream]]
name = "openai"
base_url = "https://api.openai.com/v1"
key_file = "openai.key"
[[upstream]]
name = "ollama"
base_url = "http://localhost:11434"
"""
        html = editor.page(config, "123", states={"openai": "Key rejected"})
        self.assertIn('<span class="fork-art" aria-hidden="true"></span>', html)
        self.assertIn('type="password"', html)
        self.assertIn('OpenAI API key · Key rejected', html)
        self.assertNotIn("Ollama API key", html)
        self.assertNotIn('value="latest/sol"', html)
        with self.assertRaises(editor.Invalid):
            editor.edit(config, "update", "high", "latest/sol", {"openai"})
        self.assertIn('value="latest/sol"', editor.page(config, "123", states={"openai": "Active"}))

    def test_submission_only_stages_a_candidate(self):
        cfg = {"upstream": [{"name": "openai", "base_url": editor.PROVIDERS["openai"][1],
                             "key_file": "openai.key"}]}
        with patch.object(editor, "kubernetes") as write:
            editor.save_provider_key(cfg, "v1", "openai", "synthetic")
            editor.save_provider_key(cfg, "v1", "openai", " synthetic \n")
            self.assertEqual(write.call_args_list[0], write.call_args_list[1])
            with self.assertRaises(editor.Invalid):
                editor.save_provider_key(cfg, "v1", "openai", "syn thetic")
            write.assert_called_with([
                {"op": "test", "path": "/metadata/resourceVersion", "value": "v1"},
                {"op": "add", "path": "/data/openai.pending", "value": base64.b64encode(b"synthetic").decode()},
            ])
        cfg["caller"] = [{"key_file": "openai.key"}]
        self.assertEqual(editor.provider_key_files(cfg), {})

    def test_only_validated_active_key_is_selectable_during_rotation(self):
        key = b"synthetic"
        data = {"openai.key": base64.b64encode(key), "openai.pending": base64.b64encode(b"next")}
        self.assertEqual(editor.provider_state(data, "openai", "openai.key"), "Key required · verification pending")
        data["openai.verified"] = base64.b64encode(editor.hashlib.sha256(key).hexdigest().encode())
        self.assertEqual(editor.provider_state(data, "openai", "openai.key"), "Active · verification pending")

    def test_keys_count_as_present_without_the_verification_worker(self):
        config = CONFIG + """
[[upstream]]
name = "openai"
base_url = "https://api.openai.com/v1"
key_file = "openai.key"
[[upstream]]
name = "anthropic"
base_url = "https://api.anthropic.com/v1"
key_env = "EXAMPLE_KEY"
"""
        parsed = tomllib.loads(config)
        data = {"openai.key": base64.b64encode(b"synthetic").decode()}
        with patch.dict(editor.os.environ, {"ALIAS_VERIFIER_ENABLED": "0"}):
            states = editor.provider_states(data, parsed)
            self.assertEqual(states, dict.fromkeys(("openai", "anthropic"), "Active · not verified"))
            self.assertNotIn("Current destination unavailable", editor.page(config, "1", states=states))
            self.assertEqual(editor.provider_states({}, parsed)["openai"], "Key required")
            self.assertEqual(editor.provider_states({"openai.key": ""}, parsed)["openai"], "Key required")
        with patch.dict(editor.os.environ, {"ALIAS_VERIFIER_ENABLED": "1"}):
            self.assertEqual(editor.provider_states(data, parsed), dict.fromkeys(("openai", "anthropic"), "Key required"))

    def test_primary_of_a_fallback_is_retargeted_but_not_removed(self):
        config = editor.edit(CONFIG, "create", "work", "sol")
        self.assertIn("Review removal of work", editor.page(config, "1"))
        config = '[server]\nchat_fallbacks = {work = "spare"}\n' + config + """
[[route]]
name = "spare"
upstream = "other"
locality = "cloud"
surfaces = { chat = "managed" }
"""
        with self.assertRaisesRegex(editor.Invalid, "chat_fallbacks"):
            editor.edit(config, "delete", "work", "")
        self.assertNotIn("Review removal of work", editor.page(config, "1"))
        self.assertIn('upstream_model = "haiku"', editor.edit(config, "update", "work", "haiku"))

    def test_comments_after_an_alias_survive_its_edits(self):
        config = editor.edit(CONFIG, "create", "work", "sol")
        note = "\n# svincolo-latest luna gpt-6-luna\n# Ask before changing the next route.\n"
        config = config.rstrip() + "\n" + note + '[[route]]\nname = "last"\nupstream = "x"\nlocality = "cloud"\nsurfaces = {}\n'
        updated = editor.edit(config, "update", "work", "haiku")
        removed = editor.edit(config, "delete", "work", "")
        for before, after in [(config, updated), (config, removed), (removed, config)]:
            self.assertIn(note, after)
            record = editor.rollback_record(before, "2", "work")
            self.assertIn(note, editor.rollback(after, "2", "work", record))
        # Edits do not pile up blank lines either.
        self.assertEqual(editor.edit(updated, "update", "work", "sol"), config)

    def test_protected_alias_and_restricted_catalog_entries(self):
        for config in (CONFIG + '\n[[contract]]\nroutes=["high"]\nsurface="chat"\n',
                       CONFIG.replace('name = "quire"', 'name = "quire"\nsurface_grants={high=["chat"]}')):
            self.assertIn("edit in configuration", editor.page(config, "1"))
            with self.assertRaises(editor.Invalid):
                editor.edit(config, "update", "high", "latest/haiku")
        for config in (CONFIG + '\n[[upstream]]\nname="openai"\ndisabled=true\n',
                       CONFIG.replace('name = "spunto"', 'name = "spunto"\nsurface_grants={sol=["chat"]}')):
            with self.assertRaises(editor.Invalid):
                editor.edit(config, "create", "notes", "sol")

    def test_create_retarget_and_delete(self):
        added = editor.edit(CONFIG, "create", "notes", "sol")
        config = tomllib.loads(added)
        self.assertEqual(config["caller"][0]["routes"][-1], "notes")
        self.assertEqual(config["caller"][1]["routes"], ["high"])
        changed = editor.edit(added, "update", "notes", "haiku")
        self.assertEqual(tomllib.loads(changed)["route"][-1]["surfaces"],
                         {"chat": "managed", "messages": "raw"})
        removed = editor.edit(changed, "delete", "notes", "")
        self.assertEqual(tomllib.loads(removed), tomllib.loads(CONFIG))

    def test_shared_tiers_only_accept_and_display_families(self):
        for tier in ("high", "medium", "low"):
            with self.subTest(tier=tier):
                config = CONFIG.replace('"high"', f'"{tier}"')
                with self.assertRaisesRegex(editor.Invalid, "family"):
                    editor.edit(config, "update", tier, "sol")
                updated = editor.edit(config, "update", tier, "latest/haiku")
                html = editor.page(updated, "1")
                card = html.split(f"<h2>{tier}</h2>")[1].split("</section>")[0]
                self.assertEqual(re.findall(r'<option value="([^"]*)"', card), ["latest/haiku", "latest/sol"])
                self.assertIn('value="latest/haiku" selected>Haiku</option>', card)
                self.assertIn("# svincolo-follow haiku", updated)

    def test_protects_route_and_preserves_tier_settings(self):
        for action, name, model in [("create", "high", "sol"), ("create", "claude-new", "sol"),
                                    ("update", "sol", "haiku"), ("delete", "high", ""),
                                    ("create", "notes", "high")]:
            with self.subTest(action=action, name=name), self.assertRaises(editor.Invalid):
                editor.edit(CONFIG, action, name, model)
        config = tomllib.loads(editor.edit(CONFIG, "update", "high", "latest/haiku"))
        self.assertEqual(config["route"][-1]["validation_retries"], 1)
        self.assertEqual(config["route"][-1]["default_max_tokens"], 8192)
        self.assertEqual(config["caller"], tomllib.loads(CONFIG)["caller"])

    def test_operator_selects_application_and_read_only_empty(self):
        empty = CONFIG[:CONFIG.index("[[caller]]")] + CONFIG[CONFIG.index("[[route]]"):]
        self.assertIn("Aliases are read-only", editor.page(empty, "1"))
        with self.assertRaises(editor.Invalid):
            editor.edit(empty, "create", "work", "sol")
        other = CONFIG.replace("spunto", "notes")
        html = editor.page(other, "1")
        self.assertIn('Aliases are read-only. ALIAS_CALLER is "spunto"', html)
        self.assertIn("Available apps: notes, quire.", html)
        self.assertIn("<h2>high</h2>", html)
        self.assertIn("Used by notes, quire", html)
        self.assertNotIn("<form", html)
        with self.assertRaises(editor.Invalid):
            editor.edit(other, "update", "high", "latest/haiku")
        with patch.dict(editor.os.environ, {"ALIAS_CALLER": "notes"}):
            self.assertIn("Create an alias for notes", editor.page(other, "1"))
            self.assertEqual(tomllib.loads(editor.edit(other, "create", "work", "sol"))["caller"][1]["routes"], ["high"])
        single = other[:other.index("[[caller]]", other.index("[[caller]]") + 1)] + other[other.index("[[route]]"):]
        self.assertIn("Create an alias for notes", editor.page(single, "1"))

    def test_all_route_forms_preserved(self):
        for routes in ('routes = ["*"]', ''):
            config = CONFIG.replace('routes = ["high", "sol", "haiku"]', routes)
            caller, targets, aliases = editor.route_index(tomllib.loads(config))
            self.assertTrue(editor.allows_all(caller))
            self.assertEqual(sorted(targets), ["haiku", "sol"])
            self.assertIn("high", aliases)
            added = editor.edit(config, "create", "new", "sol")
            self.assertEqual(tomllib.loads(added)["caller"], tomllib.loads(config)["caller"])
            self.assertEqual(tomllib.loads(editor.edit(added, "delete", "new", "")), tomllib.loads(config))

    def test_preview_undo_and_conflict(self):
        changed = editor.edit(CONFIG, "update", "high", "latest/haiku")
        review = editor.preview(CONFIG, changed, {"name":"high", "action":"update", "model":"latest/haiku"}, "1")
        for value in ("openai", "anthropic", "responses", "messages", "spunto", "quire", "Cancel"):
            self.assertIn(value, review)
        for before, after, name in [(CONFIG, changed, "high"),
                                    (CONFIG, editor.edit(CONFIG, "create", "test", "sol"), "test"),
                                    (editor.edit(CONFIG, "create", "test", "sol"), CONFIG, "test")]:
            record = editor.rollback_record(before, "2", name)
            with self.assertRaises(editor.Invalid):
                editor.rollback(after, "3", name, record)
            restored = editor.rollback(after, "2", name, record)
            self.assertEqual(tomllib.loads(restored), tomllib.loads(before))
        self.assertIn("Pinned · sol", editor.page(CONFIG, "1"))
        self.assertIn("Follows haiku", editor.page(changed, "1"))
        self.assertIn("Current destination unavailable", editor.page(CONFIG, "1", states={"openai": "Key required"}))
        self.assertEqual(editor.edit(changed, "update", "high", "latest/haiku"), changed)

    def test_revision_and_worker_feedback(self):
        import tempfile
        with tempfile.TemporaryDirectory() as d:
            data = Path(d) / "status"
            with patch.dict(editor.os.environ, {"SVINCOLO_STATUS_FILE":str(data), "ALIAS_VERIFIER_ENABLED":"0"}):
                self.assertIn("disabled", editor.worker_message())
                self.assertIn("unavailable", editor.application_status(CONFIG))
                for key, label in [("applied_config_sha256","applied"),("rejected_config_sha256","rejected")]:
                    data.write_text(editor.json.dumps({key:editor.hashlib.sha256(CONFIG.encode()).hexdigest()}))
                    self.assertIn(label, editor.application_status(CONFIG))
                digest = editor.hashlib.sha256(CONFIG.encode()).hexdigest()
                data.write_text(editor.json.dumps({"rejected_config_sha256": digest, "last_attempt_s": 1793491200,
                                                   "rejection_reason": "route <high> " + "x" * 400}))
                html = editor.page(CONFIG, "1")
                self.assertIn('<p role="alert">Configuration rejected.', html)
                self.assertIn("route &lt;high&gt; x", html)
                self.assertNotIn("x" * 300, html)
                data.write_text(editor.json.dumps({"applied_config_sha256": digest, "last_attempt_s": 1793491200}))
                html = editor.page(CONFIG, "1")
                self.assertIn("Checked at <time", html)
                self.assertNotIn('role="alert"', html)
                data.write_text('{"applied_config_sha256":"different"}')
                self.assertIn("pending", editor.application_status(CONFIG))
                data.write_text("1793491200")
                with patch.dict(editor.os.environ, {"ALIAS_WORKER_STATUS_FILE":str(data),"ALIAS_VERIFIER_ENABLED":"1"}):
                    self.assertIn("2026-11-01", editor.worker_message())
                    for hours, stopped in [(1, False), (5, True)]:
                        data.write_text(str(int(time.time()) - hours * 3600))
                        self.assertEqual("looks stopped" in editor.worker_message(), stopped)

    def test_handler_preview_confirmation_and_audit(self):
        from unittest.mock import Mock
        import io
        obj = object.__new__(editor.Handler)
        obj.send = Mock()
        obj.undo = None
        form = dict(name="high",action="update",model="latest/haiku",revision="1")
        log = io.StringIO()
        with patch.object(editor, "kubernetes", side_effect=[("1",CONFIG,{}),("1",CONFIG,{}),"2",("2",CONFIG,{})]) as writes, patch("sys.stdout", log):
            obj.submit(form)
            self.assertEqual(writes.call_count, 1)
            self.assertIn("Confirm update",obj.send.call_args.args[1])
            obj.submit(dict(form,confirm="yes"))
            self.assertEqual(writes.call_count, 3)
            self.assertEqual(obj.send.call_args.args[0],303)
            obj.submit(dict(form,action="provider_key",name="openai",api_key="fixture-value"))
            self.assertEqual(obj.send.call_args.args[0],409)
            self.assertNotIn("fixture-value",obj.send.call_args.args[1])
        self.assertNotIn("fixture-value",log.getvalue())
        saved, conflict = map(editor.json.loads, log.getvalue().splitlines())
        self.assertEqual((saved["outcome"], conflict["outcome"]), ("saved", "conflict"))
        self.assertEqual(saved["from"], {"upstream_model": "sol", "follows": None})
        self.assertEqual(saved["to"], {"upstream_model": "haiku", "follows": "haiku"})
        self.assertNotIn("to", conflict)

    def test_worker_staging_and_create_audit(self):
        from unittest.mock import Mock
        import io
        config = CONFIG + """
[[upstream]]
name = "openai"
base_url = "https://api.openai.com/v1"
key_file = "openai.key"
"""
        obj = object.__new__(editor.Handler)
        obj.send = Mock()
        log = io.StringIO()
        with patch.object(editor, "kubernetes", side_effect=[("1", config, {}), "2", ("2", config, {}), "3"]), \
                patch.dict(editor.os.environ, {"ALIAS_VERIFIER_ENABLED": "1"}), patch("sys.stdout", log):
            obj.submit(dict(action="create", name="notes", model="sol", revision="1", confirm="yes"))
            obj.submit(dict(action="provider_key", name="openai", api_key="fixture-value", revision="2"))
        self.assertEqual(obj.send.call_args.args[0], 303)
        self.assertEqual(obj.send.call_args.kwargs["Location"], editor.PATH + "?key-submitted=key-openai")
        self.assertNotIn("fixture-value", log.getvalue())
        entries = [editor.json.loads(x) for x in log.getvalue().splitlines()]
        self.assertEqual([(e["operation"], e["outcome"]) for e in entries],
                         [("create", "saved"), ("provider_key", "staged")])
        data = {"openai.pending": base64.b64encode(b"fixture-value")}
        self.assertIn("pending", editor.provider_state(data, "openai", "openai.key"))
        data["openai.rejected"] = data.pop("openai.pending")
        self.assertIn("rejected", editor.provider_state(data, "openai", "openai.key"))

    def test_editor_mount_preflight(self):
        import subprocess
        import sys
        import tempfile
        with tempfile.TemporaryDirectory() as directory:
            for name in ("alpha", "beta"):
                account = Path(directory) / name
                env = dict(editor.os.environ, ALIAS_NAMESPACE=name, ALIAS_ACCOUNT_DIR=str(account))
                cmd = [sys.executable, "-B", str(editor.__file__)]
                summary = editor.json.loads(subprocess.check_output([*cmd, "--check"], env=env))
                self.assertEqual(summary["namespace"], name)
                self.assertEqual(summary["account_dir"], str(account))
                failed = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=5)
                self.assertNotEqual(failed.returncode, 0)
                self.assertIn(str(account / "ca.crt"), failed.stderr)

    def test_origins_are_normalized_and_checked(self):
        import subprocess
        import sys
        def check(value):
            env = dict(editor.os.environ, ALIAS_ORIGIN=value)
            return subprocess.run([sys.executable, "-B", str(editor.__file__), "--check"],
                                  env=env, capture_output=True, text=True, timeout=5)
        result = check("https://A.example/, http://[::1]:8082")
        self.assertEqual(editor.json.loads(result.stdout)["origins"], ["http://[::1]:8082", "https://a.example"])
        for value in ("example.com", "https://a.example/path", "https://a.example,", ""):
            with self.subTest(value):
                result = check(value)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("ALIAS_ORIGIN", result.stderr)

    def test_unknown_origin_names_the_setting(self):
        from unittest.mock import Mock
        obj = object.__new__(editor.Handler)
        obj.send = Mock()
        obj.authorized = lambda: True
        obj.command = "POST"
        obj.headers = {"Origin": "https://elsewhere.example"}
        with patch("sys.stdout", io.StringIO()):
            obj.do_POST()
        self.assertEqual(obj.send.call_args.args[0], 403)
        self.assertIn("ALIAS_ORIGIN", obj.send.call_args.args[1])

    def test_leftover_caps_and_old_usage_are_visible(self):
        from types import SimpleNamespace
        from unittest.mock import Mock
        import io
        import sys
        import tempfile
        with tempfile.TemporaryDirectory() as d, patch.dict(editor.os.environ, {"SVINCOLO_SPEND_DIR": d}):
            module = SimpleNamespace(**runpy.run_path(str(Path(__file__).resolve().parents[1] / "deploy/cost-ui/spend.py")))
            rule = dict(period="week", soft=None, hard=3000000, token_soft=None, token_hard=200)
            module.atomic("limits.json", {"app": {"gone": rule}, "provider": {}})
            obj = object.__new__(editor.Handler)
            obj.send = Mock()
            with patch.dict(sys.modules, {"spend": module}), patch.object(editor, "kubernetes", return_value=("1", CONFIG, {})), \
                    patch("sys.stdout", io.StringIO()):
                for age in (10, 300):
                    module.atomic("usage.json", {"recorded_at": int(time.time()) - age,
                                                 "periods": {p: dict(app={}, provider={}) for p in module.PERIODS}})
                    html = editor.page(CONFIG, "1")
                    self.assertIn("Usage recorded at", html)
                    self.assertEqual("Usage is out of date" in html, age == 300)
                card = html.split("Caps without a matching app or provider")[1]
                self.assertIn("App · gone", card)
                self.assertIn("Current week caps · Soft USD unlimited · Hard USD 3", card)
                form = dict(re.findall(r'name="([a-z_]+)" value="([^"]*)"', card))
                obj.submit(dict(form, hard="5"))
                self.assertEqual(obj.send.call_args.args[0], 400)
                self.assertEqual(module.read("limits.json")["app"], {"gone": rule})
                obj.submit(form)
                self.assertEqual(obj.send.call_args.args[0], 303)
                self.assertEqual(module.read("limits.json")["app"], {})
                self.assertNotIn("Caps without a matching", editor.page(CONFIG, "1"))
                # A router without callers counts and caps every call as "anonymous".
                module.atomic("limits.json", {"app": {"anonymous": rule}, "provider": {}})
                html = editor.budget_forms({})
                self.assertIn("App · anonymous", html)
                self.assertNotIn("Caps without a matching", html)

    def test_errors_point_to_the_failing_field(self):
        def rejected(html):
            alert, = re.findall(r'<p id="form-error".*?</p>', html)
            self.assertEqual(html.count('aria-invalid="true"'), 1)
            self.assertEqual(html.count('id="field-error"'), 1)
            element, = re.findall(r'<(?:input|select)[^>]*aria-invalid="true"[^>]*>', html)
            return alert, element

        with budgets() as (obj, module, _):
            form = dict(action="budget", scope="app", name="spunto", period="week", soft="abc", hard="",
                        token_soft="", token_hard="", revision=module.revision(module.read("limits.json")))
            for change, field, label in [({}, "soft", "Soft USD"), ({"soft": "", "token_hard": "1.5"}, "token_hard", "Hard tokens")]:
                obj.submit({**form, **change})
                status, html = obj.send.call_args.args
                self.assertEqual(status, 400)
                alert, element = rejected(html)
                self.assertIn(f'<a href="#cap-app-spunto">App spunto · {label}</a>', alert)
                self.assertIn(f'name="{field}"', element)
                self.assertIn("for app spunto", element)
                self.assertIn('id="cap-app-spunto"', html)
            for change, field, target in [
                    (dict(action="create", name="Bad", model="sol"), "name", "create-alias"),
                    (dict(action="update", name="high", model="latest/none"), "model", "alias-high")]:
                obj.submit(dict(change, revision="1"))
                html = obj.send.call_args.args[1]
                alert, element = rejected(html)
                self.assertIn(f'<a href="#{target}">', alert)
                self.assertIn(f'id="{target}"', html)
                self.assertIn(f'name="{field}"', element)
            # A name that matches no card is not echoed as a link.
            obj.submit({**form, "name": "<other>"})
            self.assertNotIn("other", obj.send.call_args.args[1])

    def test_cap_review_compares_values_and_warns_about_refusals(self):
        with budgets(spunto=5_000_000) as (obj, module, log):
            def submit(**change):
                obj.submit(dict(dict(action="budget", scope="app", name="spunto", period="month", soft="", hard="50",
                                     token_soft="", token_hard="", revision=module.revision(module.read("limits.json"))), **change))
                return obj.send.call_args

            result = submit()
            self.assertEqual(result.args[0], 303)
            self.assertTrue(result.kwargs["Location"].endswith("?saved=cap-app-spunto"))
            review = submit(hard="4").args[1]
            for text in ("<b>Before</b> · month caps · Soft USD unlimited · Hard USD 50", "Hard USD 4 ",
                         "Recorded · $5 and 0 tokens this month", "New calls will be refused until <time", "2026-11-01"):
                self.assertIn(text, review)
            self.assertNotIn("refused until", submit(soft="4", hard="9").args[1])
            self.assertIn("until this cap is raised or removed", submit(hard="0").args[1])
            submit(hard="4", confirm="yes")
        first, second = map(editor.json.loads, log.getvalue().splitlines())
        self.assertIsNone(first["from"])
        self.assertEqual((second["from"]["hard"], second["to"]["hard"]), (50_000_000, 4_000_000))

    def test_saved_notice_is_shown_in_its_card(self):
        with budgets():
            def notice_in(target):
                html = editor.page(CONFIG, "1", "Spending cap saved.", target=target)
                self.assertEqual(html.count('role="status"'), 1)
                return html.split('role="status"')[0].rpartition("<section")[2]
            self.assertIn('id="cap-app-spunto"', notice_in("cap-app-spunto"))
            for unknown in ("", "cap-app-gone"):
                self.assertNotIn("budget-card", notice_in(unknown))

    def test_failures_are_logged_and_lead_back_to_the_editor(self):
        form = {"Content-Type": "application/x-www-form-urlencoded", "Origin": "http://localhost:8082"}
        gone = HTTPError("https://example.invalid", 403, "private details", http.client.HTTPMessage(), None)
        with serving() as (call, kubernetes, log, _):
            self.assertEqual(call()[0].status, 200)
            self.assertEqual(log.getvalue(), "")

            def check(status, entry, *args, broken=None, **headers):
                log.seek(log.truncate(0))
                kubernetes.side_effect = broken
                response, html = call(*args, **headers)
                self.assertEqual(response.status, status)
                self.assertEqual(response.headers["Retry-After"], "10" if status == 503 else None)
                for part in ("<title>", 'lang="en"', f'<a href="{editor.PATH}">'):
                    self.assertIn(part, html)
                self.assertNotIn("private details", html + log.getvalue())
                events = [editor.json.loads(line) for line in log.getvalue().splitlines()]
                self.assertEqual([{k: v for k, v in e.items() if k != "time"} for e in events], [entry] if entry else [])

            def event(method, **fields):
                return dict(event="editor_error", method=method, **fields)

            body = "action=update&name=high&model=latest/haiku&revision=1&confirm=yes"
            check(503, event("GET", status=403), broken=gone)
            check(503, event("GET", error="TimeoutError"), broken=TimeoutError())
            check(503, event("POST", status=403), "POST", body, broken=gone, **form)
            check(503, event("POST", error="TimeoutError"), "POST", body, broken=TimeoutError(), **form)
            check(400, event("POST", error="KeyError"), "POST", "action=update", **form)
            check(403, event("POST", error="unexpected_form"), "POST", body)
            check(403, event("POST", error="unknown_origin", origin="https://elsewhere.example"), "POST", body,
                  **dict(form, Origin="https://elsewhere.example"))
            check(401, None, Authorization="")
            check(401, dict(event="login_failed", peer="127.0.0.1", count=1), Authorization="Basic d3Jvbmc=")
            check(401, None, Authorization="Basic d3Jvbmc=")
            with patch.object(editor.time, "monotonic", return_value=time.monotonic() + 61):
                check(401, dict(event="login_failed", peer="127.0.0.1", count=2), Authorization="Basic d3Jvbmc=")

    def test_silent_clients_are_disconnected(self):
        head = (f"POST {editor.PATH} HTTP/1.0\r\nAuthorization: {LOGIN['Authorization']}\r\nOrigin: http://localhost:8082\r\n"
                "Content-Type: application/x-www-form-urlencoded\r\nContent-Length: 99\r\n\r\naction=")
        with patch.object(editor.Handler, "timeout", .2), serving() as (call, _, _, address):
            for sent, answer in [(b"", b""), (head.encode(), b"HTTP/1.0 408 ")]:
                with socket.create_connection(address, timeout=5) as link:
                    link.sendall(sent)
                    with link.makefile("rb") as stream:
                        self.assertEqual(stream.read()[:len(answer) or None], answer)
            self.assertEqual(call()[0].status, 200)

    def test_external_links_do_not_reveal_the_operator_host(self):
        report = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/cost-report.py"))
        output = io.StringIO()
        with patch("sys.stdout", output):
            report["write_html"]("2026-11", {}, 0)
        for html in (editor.page(CONFIG.replace('"sol"', '"gpt-6.2-sol"'), "1"), output.getvalue()):
            links = re.findall(r'<a [^>]*href="https?://[^>]*>', html)
            self.assertTrue(links)
            for link in links:
                self.assertIn('rel="noreferrer"', link)

    def test_reservations_are_visible_and_not_dropped_silently(self):
        with budgets() as (obj, module, _):
            rule = dict(period="month", soft=None, hard=5_000_000, reserve_micro_usd=100_000)
            module.atomic("limits.json", {"app": {"spunto": rule}, "provider": {}})
            self.assertEqual(editor.page(CONFIG, "1").count("Reserves $0.1 per call"), 1)
            form = dict(action="budget", scope="app", name="spunto", period="month", soft="1", hard="",
                        revision=module.revision(module.read("limits.json")))
            obj.submit(dict(form))
            self.assertIn("reservation of $0.1 per call is removed too", obj.send.call_args.args[1])
            self.assertEqual(module.read("limits.json")["app"]["spunto"], rule)
            obj.submit(dict(form, hard="4"))
            self.assertEqual(module.read("limits.json")["app"]["spunto"], dict(rule, soft=1_000_000, hard=4_000_000))

    def test_sigterm_ends_the_editor(self):
        import signal
        import subprocess
        script = f"""
import http.server, runpy
class Server(http.server.ThreadingHTTPServer):
    def __init__(self, _, handler):
        super().__init__(("127.0.0.1", 0), handler)
        print("listening", flush=True)
http.server.ThreadingHTTPServer = Server
runpy.run_path({str(editor.__file__)!r}, run_name="__main__")
"""
        with tempfile.TemporaryDirectory() as directory:
            for name in ("ca.crt", "token", "digest"):
                (Path(directory) / name).touch()
            env = dict(editor.os.environ, ALIAS_ACCOUNT_DIR=directory, ALIAS_DIGEST_FILE=directory + "/digest")
            with subprocess.Popen([sys.executable, "-B", "-c", script], env=env, stdout=subprocess.PIPE,
                                  stderr=subprocess.PIPE, text=True) as process:
                self.addCleanup(process.kill)
                assert process.stdout is not None and process.stderr is not None
                self.assertEqual(process.stdout.readline(), "listening\n")
                process.send_signal(signal.SIGTERM)
                self.assertEqual(process.wait(2), 0)
                self.assertEqual(process.stderr.read(), "")

    def test_sigterm_waits_for_a_save_in_progress(self):
        import hashlib
        import json
        import signal
        import subprocess
        from urllib.parse import urlencode
        script = f"""
import base64, http.server, io, json, runpy, ssl, time, urllib.request
class Server(http.server.ThreadingHTTPServer):
    def __init__(self, _, handler):
        super().__init__(("127.0.0.1", 0), handler)
        print(self.server_port, flush=True)
class Opener:
    def open(self, request, timeout):
        if request.method == "PATCH":
            print("saving", flush=True)
            time.sleep(1)
        data = {{"svincolo.toml": base64.b64encode({CONFIG!r}.encode()).decode()}}
        return io.BytesIO(json.dumps({{"metadata": {{"resourceVersion": "1"}}, "data": data}}).encode())
http.server.ThreadingHTTPServer = Server
ssl.create_default_context = lambda **_: None
urllib.request.build_opener = lambda *_: Opener()
runpy.run_path({str(editor.__file__)!r}, run_name="__main__")
"""
        with tempfile.TemporaryDirectory() as directory:
            for name in ("ca.crt", "token"):
                (Path(directory) / name).touch()
            (Path(directory) / "digest").write_text(hashlib.sha256(b"operator:fixture").hexdigest())
            env = dict(editor.os.environ, ALIAS_ACCOUNT_DIR=directory, ALIAS_DIGEST_FILE=directory + "/digest",
                       ALIAS_CALLER="spunto", ALIAS_ORIGIN="http://localhost:8082")
            with subprocess.Popen([sys.executable, "-B", "-c", script], env=env, stdout=subprocess.PIPE,
                                  stderr=subprocess.PIPE, text=True) as process:
                self.addCleanup(process.kill)
                assert process.stdout is not None and process.stderr is not None
                connection = http.client.HTTPConnection("127.0.0.1", int(process.stdout.readline()), timeout=5)
                self.addCleanup(connection.close)
                form = dict(action="update", name="high", model="latest/haiku", revision="1", confirm="yes")
                connection.request("POST", editor.PATH, urlencode(form), {
                    **LOGIN, "Origin": "http://localhost:8082", "Content-Type": "application/x-www-form-urlencoded"})
                self.assertEqual(process.stdout.readline(), "saving\n")
                process.send_signal(signal.SIGTERM)
                self.assertEqual(connection.getresponse().status, 303)
                self.assertEqual(json.loads(process.stdout.readline())["outcome"], "saved")
                self.assertEqual(process.wait(2), 0)
                self.assertEqual(process.stderr.read(), "")

    def test_app_token_and_comma_caps_round_trip(self):
        from types import SimpleNamespace
        from unittest.mock import Mock
        import io
        import sys
        import tempfile
        with tempfile.TemporaryDirectory() as d, patch.dict(editor.os.environ, {"SVINCOLO_SPEND_DIR": d}):
            module = SimpleNamespace(**runpy.run_path(str(Path(__file__).resolve().parents[1] / "deploy/cost-ui/spend.py")))
            module.initialize()
            module.atomic("usage.json", {"periods": {p: dict(app={}, provider={}) for p in module.PERIODS}})
            obj = object.__new__(editor.Handler)
            obj.send = Mock()
            form = dict(action="budget", scope="app", name="spunto", period="week", soft="0,25", hard="3",
                        token_soft="100", token_hard="200", revision=module.revision(module.read("limits.json")))
            with patch.dict(sys.modules, {"spend": module}), patch.object(editor, "kubernetes", return_value=("1", CONFIG, {})), \
                    patch("sys.stdout", io.StringIO()):
                obj.submit(form)
                self.assertIn("Confirm caps", obj.send.call_args.args[1])
                self.assertEqual(module.read("limits.json")["app"], {})
                obj.submit(dict(form, confirm="yes"))
                self.assertEqual(obj.send.call_args.args[0], 303)
                self.assertEqual(module.read("limits.json")["app"]["spunto"],
                                 dict(period="week", soft=250000, hard=3000000, token_soft=100, token_hard=200))

    def test_budget_periods_and_decimal_handling(self):
        import sys
        import tempfile
        from types import SimpleNamespace
        with tempfile.TemporaryDirectory() as d:
            module = SimpleNamespace(**runpy.run_path(str(Path(__file__).resolve().parents[1] / "deploy/cost-ui/spend.py")))
            periods = {p:dict(app={"spunto":i*1000000}, provider={}, end=1793491200,
                              app_tokens={"spunto":i*500}, app_unknown={}) for i,p in enumerate(module.PERIODS, 1)}
            module.read = lambda name: {"periods":periods} if name=="usage.json" else {"app":{}, "provider":{}}
            with patch.dict(sys.modules, {"spend":module}), patch.dict(editor.os.environ, {"SVINCOLO_SPEND_DIR":d}):
                html = editor.page(CONFIG,"1",error="Fix the cap",draft={"action":"budget", "scope":"app", "name":"spunto", "period":"week","soft":"0,25"})
                for value in ("Day · $1", "Week · $2", "Month · $3", 'value="week" selected','value="0,25"', 'role="alert"'):
                    self.assertIn(value,html)
                for value in ["1,000", "1.1234567", "1,000,000"]:
                    with self.assertRaises(ValueError):
                        editor.prepare_budget(dict(scope="app",name="spunto",period="day",soft=value,hard=""))
                form=dict(scope="app",name="spunto",period="day",soft="0,25",hard="0")
                self.assertTrue(editor.prepare_budget(form))
                self.assertEqual(form["soft"],"0.25")
                self.assertFalse(editor.prepare_budget(dict(form,soft="",hard="2.5")))


if __name__ == "__main__":
    unittest.main()


class TierPolicyTests(unittest.TestCase):
    def test_chat_fallback(self):
        config = '[server]\nchat_fallbacks = {high = "haiku"}\n' + CONFIG
        self.assertIn("Automatic Chat fallback · haiku", editor.page(config, "1"))
        self.assertIn("Fallback unavailable", editor.page(config, "1", states={"anthropic":"Key required"}))
        self.assertIn("Managed Chat fallback · Off", editor.page(CONFIG, "1"))
        with self.assertRaisesRegex(editor.Invalid, "different provider"):
            editor.edit(config, "update", "high", "latest/haiku")
