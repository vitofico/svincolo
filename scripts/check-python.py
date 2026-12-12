"""Show ty diagnostics added since a chosen parent, ignoring line movement."""
from collections import Counter
import io
import os
from pathlib import Path
import re
import subprocess
import sys
import tarfile
import tempfile

ROOT = Path(__file__).resolve().parents[1]
LINE = re.compile(r"^([^:]+):(\d+):(\d+): (.+)$")


def diagnostics(output):
    for line in output.splitlines():
        match = LINE.match(line)
        if match:
            path, row, column, diagnostic = match.groups()
            yield (path, diagnostic), row, column


def difference(before, after):
    baseline = Counter(key for key, *_ in diagnostics(before))
    for key, row, column in diagnostics(after):
        if baseline[key]:
            baseline[key] -= 1
        else:
            yield key[0], row, column, key[1]


def check(root):
    result = subprocess.run(
        ["ty", "check", "--output-format", "concise", "--config",
         'environment.extra-paths=["deploy/cost-ui"]', "scripts", "deploy", "tests"],
        cwd=root, text=True, stdout=subprocess.PIPE,
    )
    if result.returncode and (result.returncode != 1 or not list(diagnostics(result.stdout))):
        raise SystemExit(result.stdout or "ty failed to run")
    return result.stdout


def main(base, enforce):
    with tempfile.TemporaryDirectory() as directory:
        archive = subprocess.check_output(["git", "archive", base, "scripts", "deploy", "tests"], cwd=ROOT)
        with tarfile.open(fileobj=io.BytesIO(archive)) as files:
            files.extractall(directory, filter="data")
        before = check(directory)
    after = check(ROOT)
    new = list(difference(before, after))
    summary = (f"Python diagnostics · {len(list(diagnostics(after)))} current, "
               f"{len(list(diagnostics(before)))} in {base}, {len(new)} new")
    print(summary)
    if dest := os.environ.get("GITHUB_STEP_SUMMARY"):
        with Path(dest).open("a", encoding="utf-8") as file:
            print(summary, file=file)
    for path, row, column, message in new:
        print(f"{path}:{row}:{column}: {message}")
        if os.environ.get("GITHUB_ACTIONS"):
            print(f"::warning file={path},line={row},col={column}::{message}")
    return int(bool(new) and enforce)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1] if len(sys.argv) > 1 else "HEAD", "--enforce" in sys.argv[2:]))
