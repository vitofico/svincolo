"""Cross-check the repository's canary budget against its simple deployment manifest."""
from pathlib import Path
import re
import sys
import tomllib

K8S = Path(__file__).resolve().parents[1] / "deploy/k8s"


def check(config, manifest):
    server = tomllib.loads(config)["server"]

    def field(name, suffix=""):
        values = re.findall(rf"^\s*{name}:\s*(\d+){suffix}\s*$", manifest, re.M)
        if len(values) != 1:
            raise ValueError(f"expected a single {name} field in the canary")
        return int(values[0])

    stop = field("terminationGracePeriodSeconds")
    if server.get("drain_delay_s", 5) + server.get("grace_s", 300) + 5 > stop:
        raise ValueError("canary needs five seconds of termination headroom")
    limits = re.search(r"^\s*limits:\s*\n(?: *cpu:.*\n)? *memory: *(\d+)Mi\s*$", manifest, re.M)
    if not limits:
        raise ValueError("expected a canary memory limit in Mi")
    ceiling = int(limits[1]) * 1024 * 1024
    budget = server.get("max_buffered_bytes", 128 * 1024 * 1024)
    if server.get("max_body_bytes", 16 * 1024 * 1024) > budget or budget > ceiling // 4:
        raise ValueError("canary body allowance must fit a buffer budget of at most 25% of pod memory")
    if server.get("max_in_flight", 64) > ceiling // (24 * 1024 * 1024):
        raise ValueError("canary concurrency exceeds the example's 24 MiB per-slot sizing rule")


if __name__ == "__main__":
    path = Path(sys.argv[1]) if len(sys.argv) > 1 else K8S / "svincolo.toml"
    check(path.read_text(), (K8S / "canary.yaml").read_text())
    print("Canary settings fit the example deployment")
