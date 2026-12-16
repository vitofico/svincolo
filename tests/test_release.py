"""Rehearse release retries using fixture archives and local command substitutes."""
import hashlib
import io
import json
import os
from pathlib import Path
import runpy
import sqlite3
from contextlib import closing
import subprocess
import sys
import tarfile
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
release = runpy.run_path(str(ROOT / "scripts/prepare-release.py"))

FAKES = '''
import os, sys
command = os.path.basename(sys.argv[0])
state = os.environ["STATE"]
args = sys.argv[1:]
with open(os.environ["CALLS"], "a") as out:
    print(command, *args, file=out)
if command == "git":
    if "--points-at" in args and state != "fresh":
        print("2026.01.4")
elif command == "gh":
    if args[0] == "api":
        if "--paginate" in args:
            print("[]")
        elif "--method" not in args:
            print("other" if state == "superseded" else "rev")
    elif args[:2] == ["run", "download"]:
        import shutil
        arch = args[args.index("--name")+1].split("-")[-1]
        shutil.copytree(os.path.join(os.environ["CANDIDATES"], arch), args[-1])
elif command == "jq":
    sys.stdin.read()
    if state in ("draft","published"):
        print(state)
elif command == "docker":
    sys.stdin.read()
elif command == "skopeo":
    from pathlib import Path
    if args[0] == "copy" and args[-2].startswith("oci:"):
        import json, shutil
        layout = Path(args[-2].split(":")[1])
        digest = json.loads((layout / "index.json").read_bytes())["manifests"][0]["digest"]
        shutil.copyfile(layout / "blobs/sha256" / digest.split(":")[1], os.environ["INDEX"])
    elif args[0] == "inspect":
        sys.stdout.buffer.write(Path(os.environ["INDEX"]).read_bytes())
'''


def candidate(root, arch):
    folder = root / arch
    folder.mkdir(parents=True)
    index = {"manifests": [{"mediaType": "application/vnd.oci.image.manifest.v1+json",
                            "platform": {"os": "linux", "architecture": arch},
                            "digest": "sha256:" + hashlib.sha256(arch.encode()).hexdigest()}]}
    with tarfile.open(folder / f"svincolo-{arch}.oci.tar", "w") as archive:
        content = json.dumps(index).encode()
        info = tarfile.TarInfo("index.json")
        info.size = len(content)
        archive.addfile(info, io.BytesIO(content))
    (folder / "svincolo").write_text(arch)
    info = {"predicate": {"runDetails": {"metadata": {"buildkit_metadata": {"vcs": {"revision": "rev"}}}}}}
    info["subject"] = [{"digest": {"sha256": hashlib.sha256(arch.encode()).hexdigest()}}]
    (folder / "provenance.intoto.json").write_text(json.dumps(info))
    (folder / "stress.json").write_text('{"startup_ms": 31}')
    (folder / "metadata.json").write_text('{"packages":[{"name":"foo","version":"1","license":"MIT"}]}')
    (folder / "sbom.spdx.json").write_text('{"packages":[{"name":"foo","versionInfo":"1"}]}')
    sums = "".join(f"{hashlib.sha256(p.read_bytes()).hexdigest()}  {p.name}\n" for p in folder.iterdir())
    (folder / "SHA256SUMS").write_text(sums)


class ReleaseTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        for arch in release["ARCHES"]:
            candidate(self.root / "candidates", arch)

    def test_type_check_compares_counts_without_line_numbers(self):
        checker = runpy.run_path(str(ROOT / "scripts/check-python.py"))
        before = "scripts/a.py:12:8: error[wrong] A"
        after = "scripts/a.py:15:8: error[wrong] A\nscripts/a.py:16:9: error[wrong] B"
        self.assertEqual(list(checker["difference"](before, after)),
                         [("scripts/a.py", "16", "9", "error[wrong] B")])

    def test_verify_and_mismatch(self):
        digest = release["prepare"](self.root / "candidates", self.root, "rev", "2026.01.4")
        assets = self.root / "assets"
        release["verify"](assets)
        manifest = json.loads((assets / "release.json").read_bytes())
        self.assertEqual(manifest["index"], digest)
        self.assertEqual(manifest["version"], "2026.01.4")
        self.assertIn("2026.01.4", (assets / "RELEASE.md").read_text())
        self.assertEqual(json.loads((assets / "ATTRIBUTION.json").read_bytes())["arm64"][0]["license"], "MIT")
        with tarfile.open(assets / "svincolo-collector.tar.gz") as bundle:
            bundle.extractall(self.root / "collector", filter="data")
        folder = self.root / "collector"
        for filename in ["collector.py", "spend.py", "cost-report.py", "cost-dashboard.css", "favicon.ico"]:
            self.assertTrue((folder / "app" / filename).is_file())
        output = subprocess.check_output(
            [sys.executable, "-B", "app/cost-report.py", "--month", "2026-11", "--prices",
             "config/prices.example.json", "--html", "example.jsonl"], cwd=folder, text=True)
        self.assertIn("quinio", output)
        self.assertIn("0.0002", output)
        command = [sys.executable, "-B", "app/collector.py", "import-jsonl",
                   "--data-dir", "data", "--spend-dir", "spend",
                   "--prices", "config/prices.example.json", "example.jsonl"]
        for category in ("accepted", "duplicate"):
            report = json.loads(subprocess.check_output(command, cwd=folder))
            self.assertEqual(report["records"], {category: 1})
            self.assertTrue(report["published"])
        with closing(sqlite3.connect(folder / "data/usage.sqlite3")) as reader:
            self.assertEqual(reader.execute("SELECT COUNT(*) FROM usage").fetchone(), (1,))
        snapshot = json.loads((folder / "spend/usage.json").read_bytes())
        self.assertEqual(snapshot["recorded_at"], 1793491200)
        platform = manifest["platforms"]["amd64"]
        original = platform["manifest"]
        platform["manifest"] = manifest["platforms"]["arm64"]["manifest"]
        (assets / "release.json").write_text(json.dumps(manifest))
        with self.assertRaisesRegex(ValueError, "platform mismatch"):
            release["verify"](assets)
        platform["manifest"] = original
        (assets / "release.json").write_text(json.dumps(manifest))
        (assets / "svincolo-linux-amd64").write_bytes(b"changed")
        with self.assertRaisesRegex(ValueError, "asset mismatch"):
            release["verify"](assets)

    def test_publish_steps_are_idempotent(self):
        for command in ["gh", "git", "skopeo", "docker", "jq", "cosign"]:
            fake = self.root / command
            fake.write_text(f"#!{sys.executable} -S\n{FAKES}")
            fake.chmod(0o755)
        for state in ("fresh", "reserved", "draft", "published", "superseded"):
            with self.subTest(state=state):
                calls = self.root / f"{state}.log"
                env = dict(PATH=f"{self.root}:{os.environ['PATH']}", STATE=state,
                           GITHUB_REPOSITORY="fixture/svincolo", GITHUB_SHA="rev", GITHUB_ACTOR="fixture",
                           GITHUB_RUN_ID="unit", GH_TOKEN="synthetic", TMPDIR=str(self.root),
                           CANDIDATES=str(self.root / "candidates"), CALLS=str(calls), INDEX=str(self.root / "index"))
                result = subprocess.run(["bash", "scripts/publish-release.sh"], cwd=ROOT, env=env,
                                        capture_output=True, text=True, timeout=30)
                self.assertEqual(result.returncode, 0, result.stderr)
                log = calls.read_text()
                self.assertEqual(log.count("gh api --method POST"), int(state == "fresh"))
                self.assertEqual(log.count("gh release create"), int(state in ("fresh", "reserved")))
                self.assertEqual(log.count("gh release upload"), int(state in ("fresh", "reserved", "draft")))
                self.assertEqual(log.count(":stable"), int(state != "superseded"))
