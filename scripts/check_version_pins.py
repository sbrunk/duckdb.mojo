#!/usr/bin/env python3
"""Check the package version against the release tag.

Run with `pixi exec -s python -- python3 scripts/check_version_pins.py`. CI sets
`GITHUB_REF_NAME` on tag pushes.

`[package] version` inherits `[workspace] version`, and the publish workflow
sets the version from the `v*` tag.
"""

import os
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def main() -> int:
    version = tomllib.loads((ROOT / "pixi.toml").read_text())["workspace"]["version"]

    problems = []
    ref = os.environ.get("GITHUB_REF_NAME", "")
    if ref.startswith("v") and ref[1:].split("-")[0] != version:
        problems.append(f"tag {ref} does not name package version {version}")

    if problems:
        print("\n".join(problems))
        return 1

    print(f"version pins agree: {version}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
