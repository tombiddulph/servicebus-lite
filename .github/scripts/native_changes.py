#!/usr/bin/env python3
"""Select Native AOT CI for pull requests targeting main."""

import argparse
import os
import sys
from pathlib import Path

RELEVANT_PREFIXES = (
    "src/",
    "tests/native/",
    "tests/architecture/",
)
RELEVANT_PATHS = {
    ".editorconfig",
    ".github/workflows/native-aot.yml",
    ".github/scripts/native-aot.sh",
    ".github/scripts/test-native-aot-gate.sh",
    ".github/scripts/native_changes.py",
    ".github/scripts/test_native_changes.py",
    ".github/scripts/test-architecture-guard.sh",
    "Directory.Build.props",
    "global.json",
}


def safe_path(path):
    if not path or path.startswith("/") or "\\" in path:
        return False
    return all(part not in ("", ".", "..") for part in path.split("/"))


def relevant(path):
    return path in RELEVANT_PATHS or path.startswith(RELEVANT_PREFIXES)


def should_run(paths, project_exists):
    if not project_exists:
        return False
    if not paths:
        return True
    for path in paths:
        if not safe_path(path):
            return True
        if relevant(path):
            return True
    return False


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--project", required=True, type=Path)
    args = parser.parse_args()
    paths = [os.fsdecode(item) for item in sys.stdin.buffer.read().split(b"\0") if item]
    print(f"run={str(should_run(paths, args.project.is_file())).lower()}")


if __name__ == "__main__":
    main()
