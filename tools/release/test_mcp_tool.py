#!/usr/bin/env python3
"""Tests for tools/release/mcp_tool.py."""

from __future__ import annotations

from pathlib import Path
import tempfile
import unittest
import zipfile

import mcp_tool


VERSION = "0.1.1"


class McpToolTests(unittest.TestCase):
    def setUp(self) -> None:
        self._temp = tempfile.TemporaryDirectory()
        self.root = Path(self._temp.name)
        (self.root / "Directory.Build.props").write_text(
            f"<Project><PropertyGroup><Version>{VERSION}</Version></PropertyGroup></Project>",
            encoding="utf-8",
        )
        project = self.root / mcp_tool.MCP_PROJECT
        project.parent.mkdir(parents=True)
        project.write_text("<Project><PropertyGroup></PropertyGroup></Project>", encoding="utf-8")
        (self.root / mcp_tool.MCP_README).write_text("# ServiceBusLite.Mcp\n", encoding="utf-8")
        broker_readme = self.root / "src/ServiceBusLite.Tool/README.md"
        broker_readme.parent.mkdir(parents=True)
        broker_readme.write_text("# ServiceBusLite\n", encoding="utf-8")
        (self.root / "LICENSE").write_bytes(b"Apache License 2.0\n")
        (self.root / "THIRD-PARTY-NOTICES.md").write_bytes(b"# Third-party notices\n")

    def tearDown(self) -> None:
        self._temp.cleanup()

    def nuspec(self, package_id: str = mcp_tool.MCP_ID, license_expr: str = "Apache-2.0") -> bytes:
        return (
            '<?xml version="1.0" encoding="utf-8"?>'
            '<package xmlns="http://schemas.microsoft.com/packaging/2012/06/nuspec.xsd"><metadata>'
            f"<id>{package_id}</id><version>{VERSION}</version><authors>Tom Biddulph</authors>"
            f'<license type="expression">{license_expr}</license><readme>README.md</readme>'
            "<description>Read-only diagnostics</description>"
            "<packageTypes><packageType name=\"DotnetTool\" /></packageTypes>"
            f'<repository type="git" url="{mcp_tool.REPO_URL}" commit="{"a" * 40}" />'
            "</metadata></package>"
        ).encode("utf-8")

    def settings(self, name: str = mcp_tool.MCP_COMMAND) -> bytes:
        return (
            '<?xml version="1.0" encoding="utf-8"?><DotNetCliTool Version="1"><Commands>'
            f'<Command Name="{name}" EntryPoint="ServiceBusLite.Mcp.dll" Runner="dotnet" />'
            "</Commands></DotNetCliTool>"
        ).encode("utf-8")

    def package(
        self,
        *,
        package_id: str = mcp_tool.MCP_ID,
        license_expr: str = "Apache-2.0",
        command: str = mcp_tool.MCP_COMMAND,
        remove: str | None = None,
        extra: dict[str, bytes] | None = None,
        readme: bytes | None = None,
    ) -> Path:
        path = self.root / f"{package_id}.{VERSION}.nupkg"
        readme_path = (
            self.root / mcp_tool.MCP_README
            if package_id == mcp_tool.MCP_ID
            else self.root / "src/ServiceBusLite.Tool/README.md"
        )
        entries: dict[str, bytes] = {
            f"{package_id}.nuspec": self.nuspec(package_id, license_expr),
            "README.md": readme if readme is not None else readme_path.read_bytes(),
            "LICENSE": (self.root / "LICENSE").read_bytes(),
            "THIRD-PARTY-NOTICES.md": (self.root / "THIRD-PARTY-NOTICES.md").read_bytes(),
            "tools/net11.0/any/DotnetToolSettings.xml": self.settings(command),
        }
        if package_id == mcp_tool.MCP_ID:
            for name in mcp_tool.REQUIRED_MCP_FILES:
                entries.setdefault(name, b"payload")
            entries["tools/net11.0/any/ServiceBusLite.Management.dll"] = b"payload"
        else:
            entries["tools/net11.0/any/ServiceBusLite.Tool.dll"] = b"payload"
        if remove is not None:
            entries.pop(remove, None)
        entries.update(extra or {})
        with zipfile.ZipFile(path, "w") as archive:
            for name, content in entries.items():
                archive.writestr(name, content)
        return path

    def test_verifies_valid_optional_package_and_existing_broker_independence(self) -> None:
        package = self.package()
        result = mcp_tool.verify_mcp_package(package, self.root, VERSION)
        self.assertEqual(result["id"], mcp_tool.MCP_ID)
        self.assertEqual(result["command"], mcp_tool.MCP_COMMAND)

        broker = self.package(
            package_id=mcp_tool.BROKER_ID,
            remove="tools/net11.0/any/DotnetToolSettings.xml",
        )
        mcp_tool.verify_broker_package_independent(broker, self.root, VERSION)

    def test_rejects_missing_or_forbidden_mcp_package_contents(self) -> None:
        bad = [
            self.package(remove="README.md"),
            self.package(extra={"tools/net11.0/any/ServiceBusLite.Native.dll": b"native"}),
            self.package(extra={"tools/net11.0/any/ServiceBusLite.Mcp.pdb": b"pdb"}),
            self.package(extra={"secrets.json": b"{}"}),
            self.package(license_expr="MIT"),
            self.package(command="wrong-command"),
            self.package(readme=b"different"),
        ]
        for package in bad:
            with self.subTest(package=package.name, contents=sorted(zipfile.ZipFile(package).namelist())):
                with self.assertRaises(mcp_tool.McpPackageError):
                    mcp_tool.verify_mcp_package(package, self.root, VERSION)

    def test_broker_package_rejects_mcp_dependencies(self) -> None:
        broker = self.package(
            package_id=mcp_tool.BROKER_ID,
            remove="tools/net11.0/any/DotnetToolSettings.xml",
            extra={"tools/net11.0/any/ModelContextProtocol.dll": b"mcp"},
        )
        with self.assertRaisesRegex(mcp_tool.McpPackageError, "MCP payload marker"):
            mcp_tool.verify_broker_package_independent(broker, self.root, VERSION)

    def test_central_version_rules_and_pack_flags(self) -> None:
        project = self.root / mcp_tool.MCP_PROJECT
        project.write_text("<Project><PropertyGroup><Version>9.9.9</Version></PropertyGroup></Project>")
        with self.assertRaisesRegex(mcp_tool.McpPackageError, "must not declare Version"):
            mcp_tool.read_version(self.root)

        project.write_text("<Project><PropertyGroup></PropertyGroup></Project>")
        commands: list[list[str]] = []

        def fake_run(command: list[str], cwd: Path, env: dict[str, str] | None = None) -> str:
            commands.append(command)
            if command[1] == "pack":
                feed = Path(command[command.index("-o") + 1])
                feed.mkdir(parents=True, exist_ok=True)
                (feed / f"{mcp_tool.MCP_ID}.{VERSION}.nupkg").write_bytes(b"package")
            return ""

        package = mcp_tool.pack_mcp(
            self.root, self.root / "feed", self.root / "work", version=VERSION, run_fn=fake_run
        )
        self.assertTrue(package.is_file())
        self.assertEqual([cmd[1] for cmd in commands], ["restore", "pack"])
        pack = commands[1]
        self.assertIn("--no-restore", pack)
        self.assertIn("-warnaserror", pack)
        self.assertIn("-p:DebugType=None", pack)
        self.assertIn("-p:ContinuousIntegrationBuild=true", pack)


if __name__ == "__main__":
    unittest.main()
