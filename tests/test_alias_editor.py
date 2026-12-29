import base64
import importlib.util
from pathlib import Path
import re
import runpy
import time
import tomllib
import unittest
from unittest.mock import patch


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
        self.assertEqual([editor.json.loads(x)["outcome"] for x in log.getvalue().splitlines()], ["saved","conflict"])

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
        obj.headers = {"Origin": "https://elsewhere.example"}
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
