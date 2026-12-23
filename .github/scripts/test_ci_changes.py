#!/usr/bin/env python3
"""Tests for ci_changes.py."""

import subprocess
import sys
import unittest
from pathlib import Path

SCRIPT = Path(__file__).with_name("ci_changes.py")
KEYS = ("dotnet", "java", "python", "javascript", "go", "rust", "pack")
ALL = {key: True for key in KEYS}
NONE = {key: False for key in KEYS}


def run(paths, trailing_nul=True):
    if isinstance(paths, (str, bytes)):
        paths = [paths]
    data = b"\0".join(p.encode() if isinstance(p, str) else p for p in paths)
    if paths and trailing_nul:
        data += b"\0"
    result = subprocess.run(
        [sys.executable, str(SCRIPT)],
        input=data,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=True,
    )
    lines = result.stdout.decode().splitlines()
    keys = tuple(line.split("=", 1)[0] for line in lines)
    if keys != KEYS:
        raise AssertionError(f"unexpected keys/order: {keys!r}")
    return {
        key: value == "true"
        for key, value in (line.split("=", 1) for line in lines)
    }


def sdk(*names):
    selected = set(names)
    result = {key: key in selected for key in KEYS if key != "pack"}
    result["pack"] = bool(selected - {"dotnet"})
    return result


class CiChangesTests(unittest.TestCase):
    def assertMapped(self, paths, expected, **kwargs):
        self.assertEqual(run(paths, **kwargs), expected)

    def test_empty_is_full(self):
        self.assertMapped([], ALL)
        self.assertMapped([b""], ALL)
        self.assertMapped(b"", ALL)

    def test_ordinary_docs_skip_all(self):
        for path in (
            "README.md",
            "CONTRIBUTING.md",
            "CODE_OF_CONDUCT.md",
            "SECURITY.md",
            "docs/guide.md",
            "docs/images/explorer-orders.png",
            "docs/design/architecture.md",
            "docs/maintainers/arm64.md",
        ):
            with self.subTest(path=path):
                self.assertMapped(path, NONE)

    def test_dotnet_only(self):
        for path in (
            "docs/testing.md",
            "CHANGELOG.md",
            "tests/ServiceBusLite.Conformance/SessionTests.cs",
            "tests/identity/run.sh",
        ):
            with self.subTest(path=path):
                self.assertMapped(path, sdk("dotnet"))

    def test_sensitive_docs_and_release_inputs_are_full(self):
        for path in (
            "docs/release-notes/0.1.0-preview.1.md",
            "docs/maintainers/release-policy.md",
            "docs/maintainers/release-runbook.md",
            "src/ServiceBusLite/README.md",
            "src/ServiceBusLite.Aspire.Hosting/README.md",
            "THIRD-PARTY-NOTICES.md",
            "LICENSE",
            "Dockerfile",
            ".dockerignore",
            "global.json",
            "tools/release/generate_notices.py",
            ".github/workflows/test.yml",
            "src/ServiceBusLite/Program.cs",
            "tests/benchmarks/README.md",
            "samples/Aspire/README.md",
        ):
            with self.subTest(path=path):
                self.assertMapped(path, ALL)

    def test_each_sdk_test_directory_is_isolated(self):
        for sdk_name in ("python", "javascript", "go", "java", "rust"):
            with self.subTest(sdk=sdk_name):
                self.assertMapped(
                    f"tests/{sdk_name}/whatever",
                    sdk(sdk_name),
                )

    def test_mixed_union(self):
        self.assertMapped(
            ["README.md", "tests/python/smoke_test.py", "tests/go/suite_test.go"],
            sdk("python", "go"),
        )
        self.assertMapped(
            ["docs/guide.md", "tests/rust/src/main.rs"],
            sdk("rust"),
        )
        self.assertMapped(
            ["tests/java/pom.xml", "src/ServiceBusLite/Program.cs"],
            ALL,
        )
        self.assertMapped(
            ["README.md", "tests/python/smoke_test.py", "unknown.txt"],
            ALL,
        )

    def test_renames_union_old_and_new_paths(self):
        # git diff --no-renames reports both sides of a rename.
        self.assertMapped(
            ["tests/python/old.py", "tests/go/new.go"],
            sdk("python", "go"),
        )
        self.assertMapped(
            ["docs/old.md", "tests/javascript/smoke.js"],
            sdk("javascript"),
        )
        self.assertMapped(
            ["tests/java/LiveTest.java", "docs/new.md"],
            sdk("java"),
        )

    def test_weird_and_similar_prefix_paths_are_safe(self):
        self.assertMapped(b"tests/python/a\nb.py", sdk("python"))
        self.assertMapped("tests/go/a b\tc.go", sdk("go"))
        self.assertMapped(b"tests/javascript/\xff.js", sdk("javascript"))
        for path in (
            "tests/python-extra/x.py",
            "xtests/python/x.py",
            "tests/python",
            "tests/python/",
            "tests/python//x.py",
            "tests/python/../go/x.go",
            "tests/python/./x.py",
            "./tests/python/x.py",
            "/tests/python/x.py",
            "tests\\python\\x.py",
            "docs/../src/ServiceBusLite/Program.cs",
            "tests/Python/x.py",
        ):
            with self.subTest(path=path):
                self.assertMapped(path, ALL)

    def test_nul_delimited_without_trailing_nul(self):
        self.assertMapped(
            ["tests/java/pom.xml", "tests/rust/Cargo.toml"],
            sdk("java", "rust"),
            trailing_nul=False,
        )


if __name__ == "__main__":
    unittest.main()
