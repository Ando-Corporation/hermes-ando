"""Verify an exported public commit and package only its manifest's files."""

import argparse
import gzip
import hashlib
import io
import json
from pathlib import Path, PurePosixPath
import re
import subprocess
import tarfile

import yaml


def verify(root, commit):
    root = Path(root).resolve()
    if not re.fullmatch(r"[0-9a-f]{40}", commit):
        raise ValueError("Supply the full public commit SHA")
    actual = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip()
    if actual != commit:
        raise ValueError("Checkout does not match the requested public commit")
    manifest = json.loads((root / "release-manifest.json").read_text())
    if manifest.get("source_dirty") is not False or manifest.get("license_supplied") is not True:
        raise ValueError("Release requires a clean source export with its approved license")
    if not re.fullmatch(r"[0-9a-f]{40}", manifest.get("ando_commit", "")):
        raise ValueError("Missing source provenance")
    version = manifest.get("version", "")
    if not re.fullmatch(r"\d+\.\d+\.\d+(?:-[A-Za-z0-9.-]+)?", version):
        raise ValueError("Invalid release version")
    hashes = manifest.get("sha256", {})
    if not {"LICENSE", "plugin.yaml", "plugin/plugin.yaml", "__init__.py"} <= hashes.keys():
        raise ValueError("Required release files are missing")
    for name, expected in hashes.items():
        relative = PurePosixPath(name)
        path = root / name
        if relative.is_absolute() or ".." in relative.parts or "\\" in name:
            raise ValueError(f"Unsafe manifest path: {name}")
        if path.is_symlink() or not path.resolve().is_relative_to(root) or not path.is_file():
            raise ValueError(f"Invalid release file: {name}")
        if hashlib.sha256(path.read_bytes()).hexdigest() != expected:
            raise ValueError(f"Hash mismatch: {name}")
    tracked = subprocess.check_output(["git", "ls-files", "-z"], cwd=root).decode().split("\0")
    extras = [p for p in tracked if p and p not in hashes and p != "release-manifest.json"
              and not p.startswith((".github/", "ci/"))]
    if extras:
        raise ValueError(f"Unmanifested release files: {extras}")
    for name in ("plugin.yaml", "plugin/plugin.yaml"):
        metadata = yaml.safe_load((root / name).read_text())
        if str(metadata["version"]) != version or metadata["name"] != "ando-platform":
            raise ValueError(f"Manifest identity/version mismatch: {name}")
    if subprocess.run(["git", "diff", "--quiet", "HEAD", "--"], cwd=root).returncode:
        raise ValueError("Release checkout has tracked modifications")
    return manifest


def package(root, output, commit):
    root, output = Path(root).resolve(), Path(output)
    manifest = verify(root, commit)
    output.mkdir(parents=True, exist_ok=True)
    archive = output / f"hermes-ando-{manifest['version']}.tar.gz"
    # Stable bytes across OSes and retries. Do not include .git, CI code, or caches.
    with archive.open("wb") as raw, gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0) as zipped:
        with tarfile.open(fileobj=zipped, mode="w") as tar:
            for name in sorted(set(manifest["sha256"]) | {"release-manifest.json"}):
                data = (root / name).read_bytes()
                info = tarfile.TarInfo(f"hermes-ando/{name}")
                info.size, info.mode = len(data), 0o644
                tar.addfile(info, io.BytesIO(data))
    digest = hashlib.sha256(archive.read_bytes()).hexdigest()
    (output / "SHA256SUMS").write_text(f"{digest}  {archive.name}\n")
    return manifest


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("commit")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    manifest = package(args.root, args.output, args.commit) if args.output else verify(args.root, args.commit)
    print(json.dumps({"version": manifest["version"], "public_commit": args.commit,
                      "ando_commit": manifest["ando_commit"]}))
