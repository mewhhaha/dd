"""Assemble DD's worker compiler from the verified Scriptw archive and local adapters."""

import re
import shutil
import subprocess
import sys
import tarfile
from pathlib import Path


def extract_compiler(archive, revision, compiler):
    prefix = f"scriptw-{revision}/"
    notices = {"LICENSE", "THIRD-PARTY-NOTICES.md"}
    sources = []
    with tarfile.open(archive, "r:gz") as tar:
        for member in tar:
            # Git archives emit each directory as a contiguous subtree. Once
            # we have both notices and leave src/, don't walk all of Test262.
            if sources and not notices and not member.name.startswith(prefix + "src/"):
                break
            if not member.isfile() or not member.name.startswith(prefix):
                continue
            name = member.name.removeprefix(prefix)
            if name in notices:
                notices.remove(name)
                path = compiler / name
            elif re.fullmatch(r"src/\w+\.goose", name) and name != "src/main.goose":
                path = compiler / Path(name).name
                sources.append(path)
            else:
                continue
            path.write_bytes(tar.extractfile(member).read())
    if notices:
        raise RuntimeError(f"Missing Scriptw notices: {sorted(notices)}")
    if not sources:
        raise RuntimeError("Missing Scriptw compiler sources")
    return sources


def main(archive, revision, wtime):
    source = Path("src")
    adapters = source / "scriptw"
    stage = Path("out") / f"scriptw-{revision}"
    compiler = stage / "scriptw"
    # Rebuild staging so removed sources cannot survive a dependency update.
    if stage.exists():
        shutil.rmtree(stage)
    compiler.mkdir(parents=True)
    runtime = stage / "wtime"
    for package in ("types", "runtime", "decode", "validate"):
        (runtime / package).mkdir(parents=True)
        for path in (Path(wtime) / package).glob("*.goose"):
            code = re.sub(r"^import (types|runtime|decode|validate)\.", r"import wtime.\1.",
                          path.read_text(), flags=re.MULTILINE)
            (runtime / package / path.name).write_text(code)
    subprocess.run(["git", "apply", f"--directory={runtime}", source / "wtime/upstream.patch"], check=True)

    # Keep the linker, replacing its filesystem loader with the deployment manifest.
    sources = extract_compiler(archive, revision, compiler)
    subprocess.run(["git", "apply", f"--directory={compiler}", adapters / "upstream.patch"], check=True)
    linker = (compiler / "modules.goose").read_text()
    if "read_file(" in linker or "import os;" in linker or "manifest_read(" not in linker:
        raise RuntimeError("Scriptw must resolve imports from the deployment manifest only")
    for path in sources:
        # The CLI puts everything in one namespace. Isolate that namespace
        # and qualify local imports without changing stdlib import paths.
        code = re.sub(r"^import (?!std;|binary;|json;|os;)(\w+);", r"import scriptw.\1;",
                      path.read_text(), flags=re.MULTILINE)
        path.write_text("namespace sw;\n" + code)

    for path in adapters.glob("*.goose"):
        shutil.copyfile(path, compiler / path.name)
    for path in source.iterdir():
        if path.name in {"scriptw", "wtime"}:
            continue
        link = stage / path.name
        if link.is_symlink():
            link.unlink()
        link.symlink_to(Path("../..") / path, target_is_directory=path.is_dir())


if __name__ == "__main__":
    main(*sys.argv[1:])
