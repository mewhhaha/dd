#!/usr/bin/env python3
"""Refresh the verified compiler sources and bootstrap binaries used by build.sh."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess
import urllib.request


def github(path):
    return json.loads(subprocess.check_output(["gh", "api", f"repos/mewhhaha/{path}"]))


def archive_digest(repo, revision):
    url = f"https://codeload.github.com/mewhhaha/{repo}/tar.gz/{revision}"
    with urllib.request.urlopen(url, timeout=90) as response:
        return hashlib.sha256(response.read()).hexdigest()


def refresh_release(build, repo, variable, pattern):
    release = github(f"{repo}/releases/latest")
    latest = release["tag_name"]
    print(repo, "bootstrap", latest)
    if not re.fullmatch(pattern, latest):
        raise ValueError(f"Unrecognized {repo} release {latest}")
    version = re.search(rf'^{variable}="([^"]+)"', build, re.M)[1]
    if version == latest:
        return build
    assets = {asset["name"]: asset["digest"] for asset in release["assets"]}
    placeholder = "${" + variable + "}"
    targets = re.findall(rf'(?:pkg|asset)="([^"]+{re.escape(placeholder)}[^"]+)"\s+sha="(\w+)"', build)
    if not targets:
        raise ValueError(f"No release assets found for {variable}")
    for template, old in targets:
        name = template.replace(placeholder, latest)
        if not name.endswith(".tar.gz"):
            name += ".tar.gz"
        digest = assets[name]
        if not digest or not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
            raise ValueError(f"Missing SHA-256 for {name}")
        build = build.replace(old, digest.removeprefix("sha256:"))
    return build.replace(f'{variable}="{version}"', f'{variable}="{latest}"')


def refresh(build, notice):
    for repo in ("scriptw", "wtime"):
        latest = github(f"{repo}/commits/main")["sha"]
        section = build.split(f"prepare_{repo}() {{", 1)[1].split("\n}", 1)[0]
        revision = re.search(r"local rev=([0-9a-f]{40})", section)[1]
        print(repo, latest)
        if revision != latest:
            digest = re.search(r"\b[0-9a-f]{64}\b", section)[0]
            build = build.replace(revision, latest).replace(digest, archive_digest(repo, latest))
            notice = notice.replace(revision, latest)

    build = refresh_release(build, "goose-to-wasm", "GOOSE_VERSION", r"v\d{4}\.\d+-\d+")
    build = refresh_release(build, "wtime", "WTIME_VERSION", r"v\d+\.\d+\.\d+")
    return build, notice


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="fail if an update is available")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    files = [root / "build.sh", root / "NOTICE"]
    current = tuple(path.read_text() for path in files)
    updated = refresh(*current)
    if updated != current:
        if args.check:
            raise SystemExit("Run python3 scripts/update-compilers.py and verify with just test")
        for path, data in zip(files, updated):
            path.write_text(data)


if __name__ == "__main__":
    main()
