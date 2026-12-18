"""Stage the private codec sources beside a separate copy of the server."""
from pathlib import Path
import json
import os
import shutil
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
REV = json.loads((ROOT/"experiments/standalone/providers.json").read_text())["codecs"]
repo = Path(os.environ.get("GOOSE_CODECS", "../goose-codecs"))
if not repo.is_dir():
    sys.exit("Set GOOSE_CODECS to a checkout of mewhhaha/goose-codecs")
archive = subprocess.check_output(["git", "-C", repo, "archive", REV, "src/codecs"])
stage = Path(sys.argv[1])
dest = stage.with_name(stage.name + "-codecs")
if dest.exists():
    shutil.rmtree(dest)
shutil.copytree(stage, dest, symlinks=True)
(dest / "dd_encoder.goose").unlink()
shutil.copyfile("experiments/dd_encoder.goose", dest / "dd_encoder.goose")
subprocess.run(["tar", "-xf", "-", "--strip-components=1", "-C", dest], input=archive, check=True)
