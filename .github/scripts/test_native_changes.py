#!/usr/bin/env python3
"""Tests for native_changes.py."""

from __future__ import annotations

import importlib.util
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).with_name("native_changes.py")
SPEC = importlib.util.spec_from_file_location("native_changes", SCRIPT)
assert SPEC and SPEC.loader
changes = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(changes)


class NativeChangesTests(unittest.TestCase):
    def test_project_must_exist(self):
        self.assertFalse(changes.should_run(["src/ServiceBusLite.Native/Program.cs"], False))
        self.assertTrue(changes.should_run(["src/ServiceBusLite.Native/Program.cs"], True))

    def test_relevant_paths_run(self):
        for path in (
            "src/ServiceBusLite.Native/Program.cs",
            "src/ServiceBusLite.Broker/MessageQueue.cs",
            "tests/native/driver.py",
            "tests/architecture/guard.cs",
            "tests/architecture/fixtures/AotIncompatible/Program.cs",
            ".github/scripts/native-aot.sh",
            ".github/workflows/native-aot.yml",
            "Directory.Build.props",
            "global.json",
        ):
            with self.subTest(path=path):
                self.assertTrue(changes.should_run([path], True))

    def test_unrelated_and_docs_only_skip(self):
        for path in (
            "README.md",
            "docs/testing.md",
            "docs/maintainers/arm64.md",
            "tests/python/smoke_test.py",
            "tests/ServiceBusLite.Tests/QueueTests.cs",
        ):
            with self.subTest(path=path):
                self.assertFalse(changes.should_run([path], True))

    def test_unsafe_paths_fail_safe(self):
        for path in ("../src/ServiceBusLite.Native/Program.cs", "/src/x", "src\\x"):
            with self.subTest(path=path):
                self.assertTrue(changes.should_run([path], True))

    def test_cli_nul_delimited(self):
        with tempfile.TemporaryDirectory() as temporary:
            project = Path(temporary) / "Native.csproj"
            project.write_text("<Project />", encoding="utf-8")
            def run(paths):
                data = b"\0".join(p.encode() for p in paths)
                if paths:
                    data += b"\0"
                result = subprocess.run(
                    [sys.executable, str(SCRIPT), "--project", str(project)],
                    input=data,
                    stdout=subprocess.PIPE,
                    check=True,
                )
                return result.stdout.decode().strip()
            self.assertEqual(run(["README.md"]), "run=false")
            self.assertEqual(run(["src/ServiceBusLite.Native/Program.cs"]), "run=true")
            project.unlink()
            self.assertEqual(run(["src/ServiceBusLite.Native/Program.cs"]), "run=false")


if __name__ == "__main__":
    unittest.main()
