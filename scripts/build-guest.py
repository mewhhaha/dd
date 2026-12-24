"""Add dd's guest driver to the pinned Goose wtime embedding library."""
from hashlib import sha256
from pathlib import Path
import shutil
import sys
import tempfile

root, goosew, aot = map(Path, sys.argv[1:])
sys.path.insert(0, str(root / "scripts"))
import build

# The library passes raw memory 0 addresses to the host. Since v2026.6-16
# goosew can otherwise put data stacks in other memories.
build.WASM_BIG_FLAGS = [*build.WASM_BIG_FLAGS, "--wasm-fixed-regions"]
build.WASM_OPT_FLAGS = [*build.WASM_OPT_FLAGS, "--wasm-fixed-regions"]

# The directory name includes the verified upstream revision. Rebuild only
# when the embedding code, local compiler patches or bootstrap tools change.
dest = root / "dd-guest.so"
stamp = dest.with_suffix(".sha256")
digest = sha256()
sources = sorted(Path("src/guest").glob("*.goose"))
patches = sorted(Path("src/wtime").glob("*.patch"))
for path in [Path(__file__), goosew, aot, *patches, *sources]:
    digest.update(sha256(path.read_bytes()).digest())
if dest.exists() and stamp.exists() and stamp.read_text() == digest.hexdigest():
    sys.exit(0)

stage = root / "src/guest"
stage.mkdir(exist_ok=True)
for path in sources:
    shutil.copyfile(path, stage / path.name)
with tempfile.TemporaryDirectory(dir=root) as tmp:
    library = Path(tmp) / dest.name
    build.build_c_library(str(goosew), str(aot), "-O2", Path("out/goose-cache").resolve(),
                          library, entrypoint="guest/library.goose")
    library.replace(dest)
stamp.write_text(digest.hexdigest())
