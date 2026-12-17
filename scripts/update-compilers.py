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


def refresh(build, notice):
    for repo, branch in (("scriptw", "main"), ("wtime", "rewrite/goose")):
        latest = github(f"{repo}/commits/{branch}")["sha"]
        section = build.split(f"prepare_{repo}() {{", 1)[1].split("\n}", 1)[0]
        revision = re.search(r"local rev=([0-9a-f]{40})", section)[1]
        print(repo, latest)
        if revision != latest:
            digest = re.search(r"\b[0-9a-f]{64}\b", section)[0]
            build = build.replace(revision, latest).replace(digest, archive_digest(repo, latest))
            notice = notice.replace(revision, latest)

    release = github("wtime/releases/latest")
    latest = release["tag_name"]
    print("wtime-aot bootstrap", latest)
    if not re.fullmatch(r"v\d+\.\d+\.\d+", latest):
        raise ValueError(f"Unrecognized wtime-aot release {latest}")
    version = re.search(r'^WTIME_VERSION="([^"]+)"', build, re.M)[1]
    if version != latest:
        assets = {asset["name"]: asset["digest"] for asset in release["assets"]}
        for target, old in re.findall(r'asset="wtime-aot-\$\{WTIME_VERSION\}-(.+)"\s+sha="(\w+)"', build):
            digest = assets[f"wtime-aot-{latest}-{target}"]
            if not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
                raise ValueError(f"Missing SHA-256 for {target}")
            build = build.replace(old, digest.split(":")[1])
        build = build.replace(f'WTIME_VERSION="{version}"', f'WTIME_VERSION="{latest}"')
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
