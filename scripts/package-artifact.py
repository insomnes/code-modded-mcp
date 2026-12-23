"""Package a native binary and dependency notices for CI."""

import json
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile


def package(target, binary, output):
    metadata = json.loads(subprocess.check_output([
        "cargo", "metadata", "--locked", "--format-version", "1", "--filter-platform", target,
    ]))
    rust_sysroot = Path(subprocess.check_output(["rustc", "--print", "sysroot"], text=True).strip())
    with tempfile.TemporaryDirectory() as directory:
        bundle = Path(directory) / "code-modded-mcp"
        bundle.mkdir()
        shutil.copy2(binary, bundle / "code-modded-mcp")
        shutil.copy2("LICENSE", bundle)
        shutil.copy2("README.md", bundle)
        shutil.copytree("examples", bundle / "examples")
        (bundle / "tests").mkdir()
        shutil.copy2("tests/fixture.py", bundle / "tests")
        notices = bundle / "licenses"
        notices.mkdir()
        shutil.copy2("guest/LICENSE-QuickJS", notices)
        for notice in ("COPYRIGHT.html", "COPYRIGHT-library.html"):
            shutil.copy2(rust_sysroot / "share/doc/rust" / notice, notices)

        for crate in metadata["packages"]:
            if crate["source"] is None:
                continue
            root = Path(crate["manifest_path"]).parent
            destination = notices / f"{crate['name']}-{crate['version']}"
            paths = {path for path in root.rglob("*") if path.is_file()
                     and path.name.upper().startswith(("LICENSE", "COPYING", "COPYRIGHT", "NOTICE", "UNLICENSE"))}
            if crate["license_file"]:
                paths.add(root / crate["license_file"])
            for path in sorted(paths):
                output_path = destination / path.relative_to(root)
                output_path.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(path, output_path)

        with tarfile.open(output, "w:gz") as archive:
            archive.add(bundle, arcname=bundle.name)


if __name__ == "__main__":
    package(*sys.argv[1:])
