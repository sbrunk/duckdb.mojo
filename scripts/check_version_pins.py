#!/usr/bin/env python3
"""Check package version pins and tag versions.

Run with `pixi run -q python3 scripts/check_version_pins.py`. CI sets
`GITHUB_REF_NAME` on tag pushes.
"""

import os
import sys
import tomllib
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]


def main() -> int:
    pixi = tomllib.loads((ROOT / "pixi.toml").read_text())["package"]["version"]

    declared = {"pixi.toml": pixi}
    for name in ("conda.recipe/recipe.yaml", "conda.recipe/recipe.local.yaml"):
        path = ROOT / name
        if path.exists():
            declared[name] = yaml.safe_load(path.read_text())["context"]["version"]

    problems = [
        f"{name} says {value}, expected {pixi}"
        for name, value in declared.items()
        if value != pixi
    ]

    ref = os.environ.get("GITHUB_REF_NAME", "")
    if ref.startswith("v") and ref[1:].split("-")[0] != pixi:
        problems.append(f"tag {ref} does not name package version {pixi}")

    if problems:
        print("\n".join(problems))
        return 1

    print(f"version pins agree: {pixi}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
