"""Assemble the preview compiler under out/, separate from vendored Scriptw."""

import re
import shutil
import subprocess
import sys
import tarfile
from pathlib import Path


def main(archive, revision):
    source = Path("src")
    preview = source / "scriptw/preview"
    stage = Path("out/scriptw-preview")
    compiler = stage / "scriptw"
    compiler.mkdir(parents=True, exist_ok=True)
    # Copy only compiler sources. Worker imports must never resolve against
    # the server filesystem, so omit the CLI and its module loader.
    prefix = f"scriptw-{revision}/"
    sources = []
    with tarfile.open(archive, "r:gz") as tar:
        for member in tar:
            if not member.isfile() or not member.name.startswith(prefix):
                continue
            name = member.name.removeprefix(prefix)
            if name in {"LICENSE", "THIRD-PARTY-NOTICES.md"}:
                path = compiler / name
            elif re.fullmatch(r"src/\w+\.goose", name) and name not in {"src/main.goose", "src/modules.goose"}:
                path = compiler / Path(name).name
                sources.append(path)
            else:
                continue
            path.write_bytes(tar.extractfile(member).read())

    subprocess.run(["git", "apply", f"--directory={compiler}", preview / "upstream.patch"], check=True)
    for path in sources:
        # The CLI puts everything in one namespace. Isolate that namespace
        # and qualify local imports without changing stdlib import paths.
        code = re.sub(r"^import (?!std;|binary;|json;)(\w+);", r"import scriptw.\1;",
                      path.read_text(), flags=re.MULTILINE)
        path.write_text("namespace sw;\n" + code)

    shared = [source / "scriptw" / name for name in ("host.goose", "storage.goose", "http.goose", "web.goose")]
    for path in [*preview.glob("*.goose"), *shared]:
        shutil.copyfile(path, compiler / path.name)
    for path in source.iterdir():
        if path.name == "scriptw":
            continue
        link = stage / path.name
        if link.is_symlink():
            link.unlink()
        link.symlink_to(Path("../..") / path, target_is_directory=path.is_dir())


if __name__ == "__main__":
    main(*sys.argv[1:])
