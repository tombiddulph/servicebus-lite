#!/usr/bin/env python3
"""Tests for ci_changes.py."""

import importlib.util
import subprocess
import sys
import unittest
import xml.etree.ElementTree as ET
from pathlib import Path

SCRIPT = Path(__file__).with_name("ci_changes.py")
ROOT = SCRIPT.resolve().parents[2]
SPEC = importlib.util.spec_from_file_location("ci_changes", SCRIPT)
ci_changes = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(ci_changes)
KEYS = ("dotnet", "java", "python", "javascript", "go", "rust", "browser", "pack")
ALL = {key: True for key in KEYS}
ALL_NO_BROWSER = {key: key != "browser" for key in KEYS}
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
    result["pack"] = bool(selected & set(ci_changes.SDKS))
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
            "tools/docs/package.json",
            "tools/docs/package-lock.json",
            "tools/docs/astro.config.mjs",
            "tools/docs/sync-docs.mjs",
            "tools/docs/sync-docs.test.mjs",
            "tools/docs/src/pages/index.astro",
        ):
            with self.subTest(path=path):
                self.assertMapped(path, NONE)
        self.assertMapped(
            ["README.md", "docs/guide.md", "tools/docs/src/styles/site.css"],
            NONE,
        )

    def test_dotnet_only(self):
        for path in (
            "docs/testing.md",
            "CHANGELOG.md",
            "tests/ServiceBusLite.Tests/MessageQueueTests.cs",
            "tests/ServiceBusLite.Native.Tests/DecodeTests.cs",
            "tests/ServiceBusLite.Management.Tests/MessageSearchTests.cs",
            "tests/ServiceBusLite.Mcp.Tests/McpHostTests.cs",
            "tests/ServiceBusLite.Explorer.Host.Tests/ExplorerHostTests.cs",
            "tests/ServiceBusLite.Testcontainers.Tests/BuilderTests.cs",
            "tests/ServiceBusLite.Aspire.Hosting.Tests/ServiceBusLiteTopologyTests.cs",
            "tests/ServiceBusLite.Aspire.Hosting.Azure.Tests/AzureServiceBusLiteTests.cs",
            "tests/ServiceBusLite.Aspire.Hosting.InProcess.Tests/InProcessAspireTests.cs",
            "tests/ServiceBusLite.Conformance/SessionTests.cs",
            "tests/LifecycleWorker/Program.cs",
            "tests/identity/run.sh",
            "tests/architecture/guard.cs",
        ):
            with self.subTest(path=path):
                self.assertMapped(path, sdk("dotnet"))

    def test_ui_tests_select_dotnet_and_browser_only(self):
        for path in (
            "tests/ServiceBusLite.UI.Tests/OverviewTests.cs",
            "tests/ServiceBusLite.UI.Tests/ServiceBusLite.UI.Tests.csproj",
            "tests/ServiceBusLite.UI.Tests/README.md",
        ):
            with self.subTest(path=path):
                self.assertMapped(path, sdk("dotnet", "browser"))

    def test_non_ui_src_projects_skip_browser(self):
        for path in (
            "src/ServiceBusLite/README.md",
            "src/ServiceBusLite/Program.cs",
            "src/ServiceBusLite.Broker/MessageQueue.cs",
            "src/ServiceBusLite.Native/Program.cs",
            "src/ServiceBusLite.Tool/ServiceBusLite.Tool.csproj",
            "src/ServiceBusLite.Mcp/Program.cs",
            "src/ServiceBusLite.Testing/EmbeddedServiceBus.cs",
            "src/ServiceBusLite.Testcontainers/ServiceBusLiteBuilder.cs",
            "src/ServiceBusLite.Aspire.Hosting/README.md",
            "src/ServiceBusLite.Aspire.Hosting/ServiceBusLiteResource.cs",
            "src/ServiceBusLite.Aspire.Hosting.Azure/AzureServiceBusLiteExtensions.cs",
            "src/ServiceBusLite.Aspire.Hosting.InProcess/InProcessServiceBusLiteExtensions.cs",
        ):
            with self.subTest(path=path):
                self.assertMapped(path, ALL_NO_BROWSER)

    def test_ui_src_projects_trigger_browser(self):
        for path in (
            "src/ServiceBusLite.Explorer/Pages/Index.razor",
            "src/ServiceBusLite.Explorer.Host/Program.cs",
            "src/ServiceBusLite.Management/MessageSearch.cs",
        ):
            with self.subTest(path=path):
                self.assertMapped(path, ALL)

    def test_sensitive_docs_and_release_inputs_are_full(self):
        for path in (
            "docs/release-notes/0.1.0-preview.1.md",
            "docs/maintainers/release-policy.md",
            "docs/maintainers/release-runbook.md",
            "THIRD-PARTY-NOTICES.md",
            "LICENSE",
            "Dockerfile",
            ".dockerignore",
            "global.json",
            "Directory.Build.props",
            "Directory.Packages.props",
            "NuGet.config",
            "NuGet.Config",
            "ServiceBusLite.slnx",
            "tools/release/generate_notices.py",
            "tools/json-editor/package.json",
            "tools/TraceReference.cs",
            ".github/workflows/test.yml",
            ".github/workflows/docs.yml",
            ".github/scripts/ci_changes.py",
            ".github/scripts/test_ci_changes.py",
            "src/container-supervisor.c",
            "src/ServiceBusLite.Unknown/Program.cs",
            "tests/Fixtures/ManagementExamples.cs",
            "tests/aspire-distributed/Program.cs",
            "tests/native/archive.cs",
            "tests/native-baseline/corpus/legacy-corpus.json",
            "tests/integration.cs",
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
            ["tools/docs/package.json", "tests/ServiceBusLite.Native.Tests/DecodeTests.cs"],
            sdk("dotnet"),
        )
        self.assertMapped(
            ["tools/docs/src/pages/index.astro", "tests/python/smoke_test.py"],
            sdk("python"),
        )
        self.assertMapped(
            [
                "tests/ServiceBusLite.Explorer.Host.Tests/ExplorerHostTests.cs",
                "tests/rust/src/main.rs",
            ],
            sdk("dotnet", "rust"),
        )
        self.assertMapped(
            [
                "tests/ServiceBusLite.UI.Tests/OverviewTests.cs",
                "tests/python/smoke_test.py",
            ],
            sdk("dotnet", "browser", "python"),
        )
        self.assertMapped(
            ["tests/java/pom.xml", "src/ServiceBusLite/Program.cs"],
            ALL_NO_BROWSER,
        )
        self.assertMapped(
            ["README.md", "src/ServiceBusLite.Broker/MessageQueue.cs"],
            ALL_NO_BROWSER,
        )
        self.assertMapped(
            [
                "src/ServiceBusLite.Broker/MessageQueue.cs",
                "src/ServiceBusLite.Explorer/Pages/Index.razor",
            ],
            ALL,
        )
        self.assertMapped(
            [
                "src/ServiceBusLite.Native/Program.cs",
                "tests/ServiceBusLite.UI.Tests/OverviewTests.cs",
            ],
            ALL,
        )
        self.assertMapped(
            ["tools/docs/package.json", "tools/json-editor/package.json"],
            ALL,
        )
        self.assertMapped(
            [
                "tests/ServiceBusLite.Native.Tests/DecodeTests.cs",
                "tests/Fixtures/ManagementExamples.cs",
            ],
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
        self.assertMapped(
            ["tools/docs/old.mjs", "tests/ServiceBusLite.Aspire.Hosting.Azure.Tests/AzureServiceBusLiteTests.cs"],
            sdk("dotnet"),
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
            "tests/ServiceBusLite.Native.Tests",
            "tests/ServiceBusLite.Native.Tests/",
            "tests/ServiceBusLite.UI.Tests",
            "tests/ServiceBusLite.UI.Tests/",
            "src/ServiceBusLite.Broker",
            "src/ServiceBusLite.Broker/",
            "src/ServiceBusLite.Broker//Queue.cs",
            "src/ServiceBusLite.Broker/../ServiceBusLite.Explorer/Index.razor",
            "src/ServiceBusLite.Broker-extra/Queue.cs",
            "tools/docs",
            "tools/docs/",
            "tools/docs//package.json",
            "tools/docs/../release/promotion.py",
            "tools/docs-extra/package.json",
            "tools/Docs/package.json",
        ):
            with self.subTest(path=path):
                self.assertMapped(path, ALL)

    def test_nul_delimited_without_trailing_nul(self):
        self.assertMapped(
            ["tests/java/pom.xml", "tests/rust/Cargo.toml"],
            sdk("java", "rust"),
            trailing_nul=False,
        )

    def test_solution_projects_and_selector_directories(self):
        for name in (*ci_changes.SDKS, *ci_changes.DOTNET_TESTS, "ServiceBusLite.UI.Tests"):
            with self.subTest(directory=f"tests/{name}"):
                self.assertTrue((ROOT / "tests" / name).is_dir())
        for name in (ci_changes.NON_UI_SRC_PROJECTS - {"ServiceBusLite"}) | ci_changes.UI_SRC_PROJECTS:
            with self.subTest(directory=f"src/{name}"):
                self.assertTrue((ROOT / "src" / name).is_dir())
        self.assertTrue(ci_changes.NON_UI_SRC_PROJECTS.isdisjoint(ci_changes.UI_SRC_PROJECTS))

        solution = ET.parse(ROOT / "ServiceBusLite.slnx").getroot()
        test_projects = [
            node.attrib["Path"]
            for node in solution.findall(".//Project")
            if node.attrib.get("Path", "").startswith("tests/")
        ]
        self.assertGreaterEqual(len(test_projects), 9)
        for project in test_projects:
            with self.subTest(project=project):
                self.assertMapped(project, sdk("dotnet"))

        src_projects = [
            node.attrib["Path"]
            for node in solution.findall(".//Project")
            if node.attrib.get("Path", "").startswith("src/")
        ]
        self.assertGreaterEqual(len(src_projects), 12)
        for project in src_projects:
            project_dir = project.split("/")[1]
            with self.subTest(project=project):
                if project_dir in ci_changes.UI_SRC_PROJECTS:
                    self.assertMapped(project, ALL)
                else:
                    self.assertIn(project_dir, ci_changes.NON_UI_SRC_PROJECTS)
                    self.assertMapped(project, ALL_NO_BROWSER)

    def test_workflow_keeps_full_main_and_emits_pack_version_once(self):
        workflow = (ROOT / ".github/workflows/test.yml").read_text(encoding="utf-8")
        self.assertIn("branches: [main]", workflow)
        self.assertIn("if: github.event_name == 'pull_request'", workflow)
        self.assertEqual(workflow.count("-getProperty:PackageVersion"), 1)
        self.assertIn("version: ${{ steps.pack.outputs.version }}", workflow)
        self.assertIn(
            "VERSION: ${{ needs.pack.result == 'success' && needs.pack.outputs.version || '' }}",
            workflow,
        )
        self.assertIn('test -n "$ARTIFACT" && test -n "$VERSION"', workflow)
        self.assertIn("VERSION: ${{ needs.pack.outputs.version }}", workflow)
        self.assertIn('--version "$VERSION"', workflow)
        self.assertIn("name: Explorer UI (Playwright)", workflow)
        self.assertIn(
            "if: \"!cancelled() && (github.event_name == 'push' || needs.changes.result != 'success' || needs.changes.outputs.browser == 'true')\"",
            workflow,
        )
        self.assertIn("LANE: browser", workflow)
        self.assertIn("dotnet run --file tests/integration.cs -c Release", workflow)
        self.assertIn("if: matrix.os == 'ubuntu-24.04'", workflow)
        self.assertIn("bash tests/embedded/run.sh", workflow)
        for key in KEYS:
            self.assertIn(f"{key}: ${{{{ steps.select.outputs.{key} }}}}", workflow)


if __name__ == "__main__":
    unittest.main()
