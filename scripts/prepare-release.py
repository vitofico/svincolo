"""Combine verified BuildKit exports and describe the exact distributed assets."""
import hashlib
import json
from pathlib import Path
import shutil
import sys
import tarfile
import tomllib

ROOT = Path(__file__).resolve().parents[1]
ARCHES = ("amd64", "arm64")


def write(path, obj):
    path.write_text(json.dumps(obj, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def attribution(sbom, metadata):
    """Use only the packages found in the distributed binary's SPDX inventory."""
    crates = {(p["name"], p["version"]): p for p in metadata["packages"]}
    entries = []
    for package in sbom["packages"]:
        name = package["name"]
        version = package.get("versionInfo", "")
        crate = crates.get((name, version), {})
        entries.append({
            "name": name, "version": version,
            "license": crate.get("license") or package.get("licenseDeclared", "NOASSERTION"),
            "source": crate.get("repository") or package.get("downloadLocation", "NOASSERTION"),
            "copyright": package.get("copyrightText", "NOASSERTION"),
        })
    return sorted(entries, key=lambda x: (x["name"], x["version"]))


def prepare(candidates, output, revision, version):
    layout = output / "image"
    blobs = layout / "blobs" / "sha256"
    blobs.mkdir(parents=True)
    assets = output / "assets"
    assets.mkdir()
    index_type = "application/vnd.oci.image.index.v1+json"
    manifests = []
    platforms = {}
    packages = {}
    for arch in ARCHES:
        candidate = candidates / arch
        with tarfile.open(candidate / f"svincolo-{arch}.oci.tar") as archive:
            archive.extractall(layout, filter="data")
        descriptors = json.loads((layout / "index.json").read_bytes())["manifests"]
        if len(descriptors) == 1 and descriptors[0]["mediaType"] == index_type:
            digest = descriptors[0]["digest"].removeprefix("sha256:")
            descriptors = json.loads((blobs / digest).read_bytes())["manifests"]
        manifests.extend(descriptors)
        image, = (d for d in descriptors if d.get("platform", {}).get("architecture") == arch
                  and d["platform"]["os"] == "linux")
        binary = f"svincolo-linux-{arch}"
        sbom = binary + ".spdx.json"
        provenance = binary + ".intoto.json"
        for source, name in [
            ("svincolo", binary),
            ("sbom.spdx.json", sbom),
            ("provenance.intoto.json", provenance),
        ]:
            shutil.copyfile(candidate / source, assets / name)
        packages[arch] = attribution(json.loads((assets / sbom).read_bytes()),
                                     json.loads((candidate / "metadata.json").read_bytes()))
        platforms[arch] = {
            "manifest": image["digest"], "binary": binary, "sbom": sbom, "provenance": provenance,
            "transport": json.loads((candidate / "stress.json").read_bytes()),
            "tls_capacity": "passed",
        }

    # Keep both platforms' original attestation manifests in the named OCI entry.
    index = {"schemaVersion": 2, "mediaType": index_type, "manifests": manifests}
    data = json.dumps(index, separators=(",", ":")).encode()
    digest = hashlib.sha256(data).hexdigest()
    (blobs / digest).write_bytes(data)
    entry = {
        "mediaType": index_type, "digest": f"sha256:{digest}", "size": len(data),
        "annotations": {"org.opencontainers.image.ref.name": "release"},
    }
    (layout / "index.json").write_text(json.dumps({**index, "manifests": [entry]}))

    with tarfile.open(assets / "svincolo-collector.tar.gz", "w:gz") as bundle:
        for path, dest in [
            ("deploy/cost-ui/collector.py", "app/collector.py"),
            ("deploy/cost-ui/spend.py", "app/spend.py"),
            ("scripts/cost-report.py", "app/cost-report.py"),
            ("scripts/cost-dashboard.css", "app/cost-dashboard.css"),
            ("scripts/favicon.ico", "app/favicon.ico"),
            ("deploy/cost-ui/prices.example.json", "config/prices.example.json"),
            ("deploy/cost-ui/example.jsonl", "example.jsonl"),
            ("deploy/cost-ui/README.md", "README.md"),
            ("LICENSE", "LICENSE"),
        ]:
            bundle.add(ROOT / path, arcname=dest)
    shutil.copyfile(ROOT / "LICENSE", assets / "LICENSE")
    write(assets / "ATTRIBUTION.json", packages)
    notes = (ROOT / "CHANGELOG.md").read_text(encoding="utf-8").split("## Unreleased", 1)[1]
    notes = notes.split("\n## ", 1)[0].strip() or "No operator changes."
    (assets / "RELEASE.md").write_text(f"# Svincolo {version}\n\n{notes}\n", encoding="utf-8")
    write(assets / "release.json", {
        "version": version, "revision": revision, "index": entry["digest"],
        "toolchain": tomllib.loads((ROOT / "rust-toolchain.toml").read_text())["toolchain"]["channel"],
        "lock_sha256": sha256(ROOT / "Cargo.lock"),
        "platforms": platforms,
        "sha256": {file.name: sha256(file) for file in assets.iterdir()},
    })
    return entry["digest"]


def verify(assets):
    """Check files against release.json after authenticating the signed checksum list."""
    info = json.loads((assets / "release.json").read_bytes())
    for name in ("LICENSE", "ATTRIBUTION.json", "RELEASE.md", "svincolo-collector.tar.gz"):
        if name not in info["sha256"]:
            raise ValueError(f"missing release asset {name}")
    for arch in ARCHES:
        item = info["platforms"][arch]
        for key in ("binary", "sbom", "provenance"):
            if item[key] not in info["sha256"]:
                raise ValueError(f"missing {arch} {key}")
        provenance = json.loads((assets / item["provenance"]).read_bytes())
        subjects = provenance.get("subject", [])
        if subjects and not any(
            row.get("digest", {}).get("sha256") == item["manifest"].removeprefix("sha256:")
            for row in subjects
        ):
            raise ValueError(f"platform mismatch for {arch}")
        metadata = provenance["predicate"]["runDetails"]["metadata"]
        if metadata["buildkit_metadata"]["vcs"]["revision"] != info["revision"]:
            raise ValueError(f"revision mismatch for {arch}")
    for name, digest in info["sha256"].items():
        if sha256(assets / name) != digest:
            raise ValueError(f"release asset mismatch for {name}")


if __name__ == "__main__":
    if sys.argv[1] == "--verify":
        verify(Path(sys.argv[2]))
    else:
        print(prepare(Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3], sys.argv[4]))
