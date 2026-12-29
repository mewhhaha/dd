"""Compare the build's short scan with every member of a Scriptw pin."""
from pathlib import Path
import runpy
import sys
import tarfile
from tempfile import TemporaryDirectory


def check(archive):
    revision = archive.name.removeprefix("scriptw-").removesuffix(".tar.gz")
    prefix = f"scriptw-{revision}/"
    script = Path(__file__).resolve().parents[1] / "scripts/prepare-scriptw.py"
    extract = runpy.run_path(str(script))["extract_compiler"]
    with TemporaryDirectory() as temp:
        dest = Path(temp)
        sources = extract(archive, revision, dest)
        expected = {}
        with tarfile.open(archive, "r:gz") as tar:
            for member in tar:
                if not member.isfile() or not member.name.startswith(prefix):
                    continue
                name = member.name[len(prefix):]
                source = Path(name)
                if name in {"LICENSE", "THIRD-PARTY-NOTICES.md"} or (
                    source.parent == Path("src") and source.suffix == ".goose" and source.name != "main.goose"
                ):
                    assert source.name not in expected, name
                    expected[source.name] = tar.extractfile(member).read()
        files = {path.name for path in dest.iterdir()}
        assert files == expected.keys(), files ^ expected.keys()
        names = {path.name for path in sources}
        compiler = {name for name in expected if name.endswith(".goose")}
        assert names == compiler, names ^ compiler
        adapters = script.parents[1] / "src/scriptw"
        for path in sources:
            assert not (adapters / path.name).exists(), path.name
        for name, data in expected.items():
            assert (dest / name).read_bytes() == data, name
        print(f"{revision}: {len(sources)} sources and both notices match the full archive")


if __name__ == "__main__":
    if len(sys.argv) < 2:
        raise SystemExit("usage: python3 tests/scriptw-archive.py toolchain/scriptw-*.tar.gz")
    for path in sys.argv[1:]:
        check(Path(path))
