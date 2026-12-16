"""Create a source-independent workspace from cargo metadata --no-deps."""

import json
import shutil
import sys
from pathlib import Path

metadata = json.load(sys.stdin)
root = Path(metadata["workspace_root"])
recipe = Path(sys.argv[1])


def destination(source):
    path = recipe / Path(source).relative_to(root)
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


# Keep Cargo's target discovery and feature unification identical to the real build.
for name in ("Cargo.toml", "Cargo.lock", ".cargo/config.toml"):
    shutil.copyfile(root / name, destination(root / name))

for package in metadata["packages"]:
    manifest = package["manifest_path"]
    shutil.copyfile(manifest, destination(manifest))
    for target in package["targets"]:
        main = target["kind"] in (["bin"], ["custom-build"])
        destination(target["src_path"]).write_text("fn main() {}\n" if main else "")
