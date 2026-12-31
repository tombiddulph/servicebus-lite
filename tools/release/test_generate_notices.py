#!/usr/bin/env python3
"""Unit and offline restore tests for desktop Native AOT and Explorer notices."""

from __future__ import annotations

import gzip
import json
import platform
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import unittest
from xml.sax.saxutils import escape as xml_escape

import generate_notices as gn


def _extract_fenced_block(markdown: str, heading: str) -> str:
    match = re.search(
        rf"### {re.escape(heading)}\n\n.*?\n```text\n(.*?)```\n",
        markdown,
        flags=re.S,
    )
    assert match is not None, f"Missing fenced block for heading {heading!r}"
    return match.group(1)


def _load_verified_source_bytes() -> dict[str, bytes]:
    md = gn.NOTICES_PATH.read_text(encoding="utf-8")
    apache_crlf = _extract_fenced_block(md, "Apache License 2.0").replace("\n", "\r\n").encode("utf-8")
    otel_notice_crlf = (
        _extract_fenced_block(md, "OpenTelemetry third-party notices")
        .replace("\n", "\r\n")
        .encode("utf-8")
    )
    dotnet_notice_lf = _extract_fenced_block(
        md, ".NET runtime and Native AOT third-party notices"
    ).encode("utf-8")
    dotnet_notice_crlf = dotnet_notice_lf.replace(b"\n", b"\r\n")
    mit_lf = (gn.MIT_TEXT + "\n").encode("utf-8")
    mit_crlf = mit_lf.replace(b"\n", b"\r\n")

    aspnet_lines = _extract_fenced_block(
        md, "ASP.NET Core runtime pack third-party notices"
    ).splitlines()
    for line_number in (381, 404, 405, 406, 407, 408, 409, 437, 438, 439, 445, 446, 671):
        aspnet_lines[line_number - 1] += " "
    aspnet_notice_lf = ("\n".join(aspnet_lines) + "\n\n").encode("utf-8")
    aspnet_notice_crlf = aspnet_notice_lf.replace(b"\n", b"\r\n")
    sqlite_license = b"\nSQLite is Public Domain\n\nhttps://sqlite.org/copyright.html\n\n"

    return {
        "1eb85fc97224598dad1852b5d6483bbcf0aa8608790dcc657a5a2a761ae9c8c6": apache_crlf,
        "3e8336cb4ab3ad8ecd2433c871648df7da03a2a7d62311896b25a0226a309fd3": otel_notice_crlf,
        gn.DOTNET_RUNTIME_NOTICE_LF_SHA256: dotnet_notice_lf,
        gn.DOTNET_RUNTIME_NOTICE_CRLF_SHA256: dotnet_notice_crlf,
        gn.RUNTIME_MIT_LF_SHA256: mit_lf,
        gn.RUNTIME_MIT_CRLF_SHA256: mit_crlf,
        gn.ASPNET_RUNTIME_NOTICE_LF_SHA256: aspnet_notice_lf,
        gn.ASPNET_RUNTIME_NOTICE_CRLF_SHA256: aspnet_notice_crlf,
        "99464c3a88df7b708ce59e462cdcb85f72dfc9b1335b4fcc68be56131b634b95": sqlite_license,
    }


VERIFIED_FILES_BY_SHA256 = _load_verified_source_bytes()


class GenerateNoticesTests(unittest.TestCase):
    def setUp(self) -> None:
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.temp = Path(work.name)
        self.packages = self.temp / "packages"
        self.packages.mkdir()

    def write_nuspec(self, package_dir: Path, name: str, info: dict[str, object]) -> Path:
        if name == "SQLite":
            license_xml = '<license type="file">LICENSE.txt</license>'
        else:
            license_xml = f'<license type="expression">{xml_escape(str(info["license"]))}</license>'
        repo = info.get("repository") or {}
        assert isinstance(repo, dict)
        repo_xml = ""
        if repo:
            attrs = " ".join(f'{k}="{xml_escape(str(v))}"' for k, v in repo.items())
            repo_xml = f"<repository {attrs} />"
        nuspec_path = package_dir / f"{name.lower()}.nuspec"
        nuspec_path.write_text(
            '<?xml version="1.0" encoding="utf-8"?>'
            '<package xmlns="http://schemas.microsoft.com/packaging/2013/05/nuspec.xsd">'
            "<metadata>"
            f"<id>{xml_escape(name)}</id>"
            f"<version>{xml_escape(str(info['version']))}</version>"
            f"<authors>{xml_escape(str(info['authors']))}</authors>"
            f"{license_xml}"
            f"<copyright>{xml_escape(str(info['copyright']))}</copyright>"
            f"{repo_xml}"
            "</metadata></package>",
            encoding="utf-8",
        )
        return nuspec_path

    def populate_packages(
        self, expected: dict[str, dict[str, object]], *, rids: tuple[str, ...] = ()
    ) -> None:
        for name, info in expected.items():
            pkg_dir = self.packages / name.lower() / str(info["version"])
            pkg_dir.mkdir(parents=True, exist_ok=True)
            self.write_nuspec(pkg_dir, name, info)
            local_files = info.get("local_files", {})
            assert isinstance(local_files, dict)
            for filename, digest in local_files.items():
                (pkg_dir / filename).write_bytes(VERIFIED_FILES_BY_SHA256[digest])
            if name == "SQLite":
                for rid in rids:
                    binary = gn.SQLITE_NATIVE_ASSET_BY_RID[rid]
                    target = pkg_dir / "runtimes" / rid / "native" / binary
                    target.parent.mkdir(parents=True, exist_ok=True)
                    target.write_bytes(b"sqlite-native-binary")
            if name == "Microsoft.AspNetCore.App.Internal.Assets":
                swa = pkg_dir / "staticwebassets" / "_framework"
                swa.mkdir(parents=True, exist_ok=True)
                (swa / "blazor.web.js").write_bytes(b"blazor-web-js")
                (swa / "blazor.server.js").write_bytes(b"blazor-server-js")

    def write_native_assets(
        self,
        rid: str,
        *,
        extra_packages: dict[str, str] | None = None,
        extra_downloads: list[tuple[str, str]] | None = None,
        packages_path: Path | None = None,
        project_name: str = gn.NATIVE_PROJECT_NAME,
    ) -> Path:
        expected = gn.expected_packages({rid})
        self.populate_packages(expected, rids=(rid,))
        libraries: dict[str, dict[str, str]] = {
            f"{name}/{info['version']}": {"type": "package"}
            for name, info in gn.PACKAGES.items()
        }
        libraries[f"runtime.{rid}.Microsoft.DotNet.ILCompiler/11.0.1"] = {"type": "package"}
        for proj in sorted(gn.NATIVE_PROJECT_LIBRARIES):
            libraries[f"{proj}/1.0.0"] = {"type": "project"}
        for extra_id, extra_ver in (extra_packages or {}).items():
            libraries[f"{extra_id}/{extra_ver}"] = {"type": "package"}

        downloads = [
            {
                "name": template.format(rid=rid),
                "version": f"[{info['version']}, {info['version']}]",
            }
            for template, info in gn.RID_PACKAGES.items()
        ]
        for dl_name, dl_ver in extra_downloads or []:
            downloads.append({"name": dl_name, "version": dl_ver})

        assets_path = self.temp / f"native-{rid}" / "project.assets.json"
        assets_path.parent.mkdir(parents=True, exist_ok=True)
        assets_path.write_text(
            json.dumps(
                {
                    "project": {
                        "restore": {
                            "projectName": project_name,
                            "packagesPath": str(packages_path or self.packages),
                        },
                        "frameworks": {"net11.0": {"downloadDependencies": downloads}},
                    },
                    "libraries": libraries,
                }
            ),
            encoding="utf-8",
        )
        return assets_path

    def write_explorer_assets(
        self,
        *,
        extra_packages: dict[str, str] | None = None,
        project_libraries: set[str] | None = None,
        project_name: str = gn.EXPLORER_PROJECT_NAME,
    ) -> Path:
        self.populate_packages(gn.EXPLORER_PACKAGES)
        libraries: dict[str, dict[str, str]] = {
            f"{name}/{info['version']}": {"type": "package"}
            for name, info in gn.EXPLORER_PACKAGES.items()
        }
        for proj in sorted(
            gn.EXPLORER_PROJECT_LIBRARIES if project_libraries is None else project_libraries
        ):
            libraries[f"{proj}/1.0.0"] = {"type": "project"}
        for extra_id, extra_ver in (extra_packages or {}).items():
            libraries[f"{extra_id}/{extra_ver}"] = {"type": "package"}

        assets_path = self.temp / "explorer" / "project.assets.json"
        assets_path.parent.mkdir(parents=True, exist_ok=True)
        assets_path.write_text(
            json.dumps(
                {
                    "project": {
                        "restore": {
                            "projectName": project_name,
                            "packagesPath": str(self.packages),
                        },
                        "frameworks": {"net11.0": {}},
                    },
                    "libraries": libraries,
                }
            ),
            encoding="utf-8",
        )
        return assets_path

    def write_mcp_assets(
        self,
        *,
        extra_packages: dict[str, str] | None = None,
        project_libraries: set[str] | None = None,
        project_name: str = gn.MCP_PROJECT_NAME,
    ) -> Path:
        self.populate_packages(gn.MCP_PACKAGES)
        libraries: dict[str, dict[str, str]] = {
            f"{name}/{info['version']}": {"type": "package"}
            for name, info in gn.MCP_PACKAGES.items()
        }
        for proj in sorted(
            gn.MCP_PROJECT_LIBRARIES if project_libraries is None else project_libraries
        ):
            libraries[f"{proj}/1.0.0"] = {"type": "project"}
        for extra_id, extra_ver in (extra_packages or {}).items():
            libraries[f"{extra_id}/{extra_ver}"] = {"type": "package"}

        assets_path = self.temp / "mcp" / "project.assets.json"
        assets_path.parent.mkdir(parents=True, exist_ok=True)
        assets_path.write_text(
            json.dumps(
                {
                    "project": {
                        "restore": {
                            "projectName": project_name,
                            "packagesPath": str(self.packages),
                        },
                        "frameworks": {"net11.0": {}},
                    },
                    "libraries": libraries,
                }
            ),
            encoding="utf-8",
        )
        return assets_path

    def write_explorer_publish(self, version: str = "0.1.0") -> Path:
        publish = self.temp / "publish-explorer-host"
        if publish.exists():
            shutil.rmtree(publish)
        publish.mkdir(parents=True)
        for name in (
            "ServiceBusLite.Explorer.Host.dll",
            "ServiceBusLite.Explorer.Host.runtimeconfig.json",
            "ServiceBusLite.Explorer.Host.staticwebassets.endpoints.json",
            "ServiceBusLite.Explorer.dll",
            "ServiceBusLite.Management.dll",
        ):
            (publish / name).write_bytes(b"managed-payload")
        (publish / "ServiceBusLite.Explorer.Host.deps.json").write_text(
            json.dumps(
                {
                    "targets": {
                        ".NETCoreApp,Version=v11.0": {
                            f"ServiceBusLite.Explorer.Host/{version}": {},
                            "ServiceBusLite.Explorer/1.0.0": {},
                            "ServiceBusLite.Management/1.0.0": {},
                        }
                    },
                    "libraries": {
                        f"ServiceBusLite.Explorer.Host/{version}": {"type": "project"},
                        "ServiceBusLite.Explorer/1.0.0": {"type": "project"},
                        "ServiceBusLite.Management/1.0.0": {"type": "project"},
                    },
                }
            ),
            encoding="utf-8",
        )
        fw = publish / "wwwroot/_framework"
        fw.mkdir(parents=True)
        (fw / "blazor.web.js").write_bytes(b"blazor-web-js")
        (fw / "blazor.web.js.gz").write_bytes(gzip.compress(b"blazor-web-js"))
        (fw / "blazor.server.js").write_bytes(b"blazor-server-js")
        content = publish / "wwwroot/_content/ServiceBusLite.Explorer"
        content.mkdir(parents=True)
        editor_bytes = gn.EDITOR_BUNDLE.read_bytes()
        (content / "json-editor.js").write_bytes(editor_bytes)
        (content / "json-editor.js.gz").write_bytes(gzip.compress(editor_bytes))
        (content / "json-editor.js.br").write_bytes(b"brotli-editor")
        return publish

    def test_all_five_rids_verify_and_render_identical_checked_in_notices(self) -> None:
        checked_in = gn.NOTICES_PATH.read_text(encoding="utf-8")
        self.assertEqual(
            gn.SUPPORTED_RIDS,
            ("linux-x64", "linux-arm64", "osx-arm64", "win-x64", "win-arm64"),
        )
        explorer_assets = self.write_explorer_assets()
        publish = self.write_explorer_publish("0.1.0")
        for rid in gn.SUPPORTED_RIDS:
            with self.subTest(rid=rid):
                assets = self.write_native_assets(rid)
                expected, rids = gn.verify_assets(assets, self.packages, expected_rid=rid)
                self.assertEqual(len(expected), 18)
                self.assertEqual(rids, {rid})
                gn.verify_packages(self.packages, expected, rids=rids)
                rendered = gn.render(self.packages, rids)
                self.assertEqual(rendered, checked_in)
                rc = gn.main(
                    [
                        "--check",
                        "--rid",
                        rid,
                        "--assets",
                        str(assets),
                        "--explorer-assets",
                        str(explorer_assets),
                        "--explorer-publish",
                        str(publish),
                        "--explorer-version",
                        "0.1.0",
                        "--packages",
                        str(self.packages),
                    ]
                )
                self.assertEqual(rc, 0)

    def test_mcp_tool_assets_verify_and_reject_restore_or_metadata_drift(self) -> None:
        self.assertEqual(len(gn.MCP_PACKAGES), 23)
        assets = self.write_mcp_assets()
        expected, _texts = gn.verify_mcp_assets(assets, self.packages)
        self.assertEqual(set(expected), set(gn.MCP_PACKAGES))
        self.assertEqual(
            gn.main(["--check", "--mcp-assets", str(assets), "--packages", str(self.packages)]),
            0,
        )

        extra = self.write_mcp_assets(extra_packages={"YamlDotNet": "18.1.2"})
        with self.assertRaisesRegex(gn.NoticeError, "MCP tool restore graph does not match"):
            gn.verify_mcp_assets(extra, self.packages)

        wrong_project = self.write_mcp_assets(project_name="ServiceBusLite.Tool")
        with self.assertRaisesRegex(gn.NoticeError, "expected 'ServiceBusLite.Mcp'"):
            gn.verify_mcp_assets(wrong_project, self.packages)

        wrong_projects = self.write_mcp_assets(
            project_libraries={"ServiceBusLite.Mcp", "ServiceBusLite.Management", "ServiceBusLite.Broker"}
        )
        with self.assertRaisesRegex(gn.NoticeError, "Project reference graph mismatch"):
            gn.verify_mcp_assets(wrong_projects, self.packages)

        drift_assets = self.write_mcp_assets()
        metadata = dict(gn.MCP_PACKAGES["ModelContextProtocol"])
        metadata["license"] = "MIT"
        self.write_nuspec(
            self.packages / "modelcontextprotocol/1.4.1", "ModelContextProtocol", metadata
        )
        with self.assertRaisesRegex(gn.NoticeError, "Licence change for ModelContextProtocol"):
            gn.verify_mcp_assets(drift_assets, self.packages)

    def test_windows_and_unix_rids_enforce_exact_platform_file_hashes(self) -> None:
        win_assets = self.write_native_assets("win-x64")
        expected, rids = gn.verify_assets(win_assets, self.packages, expected_rid="win-x64")
        # Overwriting Windows CRLF runtime LICENSE.TXT with Unix LF bytes must fail raw hash check.
        win_runtime_license = (
            self.packages / "microsoft.netcore.app.runtime.win-x64/11.0.1/LICENSE.TXT"
        )
        win_runtime_license.write_bytes(VERIFIED_FILES_BY_SHA256[gn.RUNTIME_MIT_LF_SHA256])
        with self.assertRaisesRegex(gn.NoticeError, "Hash mismatch"):
            gn.verify_packages(self.packages, expected, rids=rids)

        osx_assets = self.write_native_assets("osx-arm64")
        osx_expected, osx_rids = gn.verify_assets(osx_assets, self.packages, expected_rid="osx-arm64")
        # Overwriting macOS LF ASP.NET Core notices with Windows CRLF bytes must fail raw hash check.
        osx_aspnet_notices = (
            self.packages / "microsoft.aspnetcore.app.runtime.osx-arm64/11.0.1/THIRD-PARTY-NOTICES.TXT"
        )
        osx_aspnet_notices.write_bytes(VERIFIED_FILES_BY_SHA256[gn.ASPNET_RUNTIME_NOTICE_CRLF_SHA256])
        with self.assertRaisesRegex(gn.NoticeError, "Hash mismatch"):
            gn.verify_packages(self.packages, osx_expected, rids=osx_rids)

    def test_headless_windows_graph_rejects_desktop_runtime(self) -> None:
        for rid in ("win-x64", "win-arm64"):
            with self.subTest(rid=rid):
                assets = self.write_native_assets(
                    rid, extra_downloads=[(f"Microsoft.WindowsDesktop.App.Runtime.{rid}", "[11.0.1, 11.0.1]")]
                )
                with self.assertRaisesRegex(gn.NoticeError, "Microsoft.WindowsDesktop.App.Runtime"):
                    gn.verify_assets(assets, self.packages, expected_rid=rid)

    def test_reject_wrong_rid_mixed_rids_and_unsupported_rids(self) -> None:
        osx_assets = self.write_native_assets("osx-arm64")
        with self.assertRaisesRegex(gn.NoticeError, "does not match --rid"):
            gn.verify_assets(osx_assets, self.packages, expected_rid="win-arm64")

        mixed = self.write_native_assets(
            "osx-arm64",
            extra_downloads=[("runtime.linux-x64.Microsoft.DotNet.ILCompiler", "[11.0.1, 11.0.1]")],
        )
        with self.assertRaisesRegex(gn.NoticeError, "Expected exactly one Native AOT target RID"):
            gn.verify_assets(mixed, self.packages)

        unsupported = self.write_native_assets(
            "linux-x64",
            extra_downloads=[("runtime.freebsd-x64.Microsoft.DotNet.ILCompiler", "[11.0.1, 11.0.1]")],
        )
        with self.assertRaisesRegex(gn.NoticeError, "Unsupported Native AOT restore RID"):
            gn.verify_assets(unsupported, self.packages)

    def test_reject_missing_sqlite_native_runtime_asset_or_nuspec_provenance_drift(self) -> None:
        assets = self.write_native_assets("win-arm64")
        expected, rids = gn.verify_assets(assets, self.packages, expected_rid="win-arm64")
        sqlite_dll = self.packages / "sqlite/3.53.4/runtimes/win-arm64/native/e_sqlite3.dll"
        sqlite_dll.unlink()
        with self.assertRaisesRegex(gn.NoticeError, "Missing target-RID native SQLite"):
            gn.verify_packages(self.packages, expected, rids=rids)

        sqlite_dll.write_bytes(b"restored")
        spl_info = dict(expected["SQLitePCLRaw.core"])
        spl_info["repository"] = {
            "type": "git",
            "url": "https://github.com/ericsink/SQLitePCL.raw",
            "commit": "0" * 40,
        }
        self.write_nuspec(self.packages / "sqlitepclraw.core/3.0.5", "SQLitePCLRaw.core", spl_info)
        with self.assertRaisesRegex(gn.NoticeError, "repository metadata change"):
            gn.verify_packages(self.packages, expected, rids=rids)

    def test_standalone_explorer_verification_and_boundary_guards(self) -> None:
        explorer_assets = self.write_explorer_assets()
        publish = self.write_explorer_publish("0.1.0")
        rc = gn.main(
            [
                "--check",
                "--explorer-assets",
                str(explorer_assets),
                "--explorer-publish",
                str(publish),
                "--explorer-version",
                "0.1.0",
                "--packages",
                str(self.packages),
            ]
        )
        self.assertEqual(rc, 0)

        bad_proj = self.write_explorer_assets(
            project_libraries={"ServiceBusLite.Explorer", "ServiceBusLite.Management", "ServiceBusLite.Broker"}
        )
        with self.assertRaisesRegex(gn.NoticeError, "Project reference graph mismatch"):
            gn.verify_explorer_assets(bad_proj, self.packages)

        extra_pkg = self.write_explorer_assets(extra_packages={"YamlDotNet": "18.1.2"})
        with self.assertRaisesRegex(gn.NoticeError, "Portable Explorer restore graph does not match"):
            gn.verify_explorer_assets(extra_pkg, self.packages)

        wrong_project = self.write_explorer_assets(project_name="ServiceBusLite.Tool")
        with self.assertRaisesRegex(gn.NoticeError, "expected 'ServiceBusLite.Explorer.Host'"):
            gn.verify_explorer_assets(wrong_project, self.packages)

        _expected, texts = gn.verify_explorer_assets(self.write_explorer_assets(), self.packages)
        aspnet_norm = texts["Microsoft.AspNetCore.App.Internal.Assets"]["THIRD-PARTY-NOTICES.TXT"]
        leaked = "Microsoft.AspNetCore.App.Internal.Assets\n" + gn.NOTICES_PATH.read_text(encoding="utf-8")
        with self.assertRaisesRegex(gn.NoticeError, "must not appear in the native broker section"):
            gn.verify_explorer_notices_document(leaked, aspnet_norm)

    def test_csproj_version_resolves_from_project_or_ancestor_directory_build_props(self) -> None:
        repo = self.temp / "version-repo"
        csproj_dir = repo / "src" / "App"
        csproj_dir.mkdir(parents=True)
        csproj = csproj_dir / "App.csproj"
        props = repo / "Directory.Build.props"
        props.write_text(
            "<Project><PropertyGroup><Version>1.2.3</Version></PropertyGroup></Project>",
            encoding="utf-8",
        )
        csproj.write_text("<Project><PropertyGroup></PropertyGroup></Project>", encoding="utf-8")
        self.assertEqual(gn.read_csproj_version(csproj), "1.2.3")

        csproj.write_text(
            "<Project><PropertyGroup><Version>4.5.6</Version></PropertyGroup></Project>",
            encoding="utf-8",
        )
        self.assertEqual(gn.read_csproj_version(csproj), "4.5.6")

        csproj.write_text(
            "<Project><PropertyGroup><Version>4.5.6</Version><Version>7.8.9</Version></PropertyGroup></Project>",
            encoding="utf-8",
        )
        with self.assertRaisesRegex(gn.NoticeError, "Expected one Version"):
            gn.read_csproj_version(csproj)

        csproj.write_text("<Project><PropertyGroup></PropertyGroup></Project>", encoding="utf-8")
        props.write_text(
            "<Project><PropertyGroup><Version>1.2.3</Version><Version>4.5.6</Version></PropertyGroup></Project>",
            encoding="utf-8",
        )
        with self.assertRaisesRegex(gn.NoticeError, "Expected one Version"):
            gn.read_csproj_version(csproj)

        props.write_text("<Project><PropertyGroup></PropertyGroup></Project>", encoding="utf-8")
        with self.assertRaisesRegex(gn.NoticeError, "Expected one Version"):
            gn.read_csproj_version(csproj)

        orphan = self.temp / "no-props" / "src" / "App" / "App.csproj"
        orphan.parent.mkdir(parents=True)
        orphan.write_text("<Project><PropertyGroup></PropertyGroup></Project>", encoding="utf-8")
        with self.assertRaisesRegex(gn.NoticeError, "Directory.Build.props"):
            gn.read_csproj_version(orphan)

    def test_editor_bundle_and_lockfile_verification_rejects_drift(self) -> None:
        modules = gn.verify_editor_bundle()
        self.assertEqual(len(modules), 16)

        bad_bundle = self.temp / "json-editor.js"
        bad_bundle.write_bytes(gn.EDITOR_BUNDLE.read_bytes() + b"\n")
        with self.assertRaisesRegex(gn.NoticeError, "hash mismatch"):
            gn.verify_editor_bundle(bundle_path=bad_bundle)

        bad_lock = self.temp / "package-lock.json"
        lock_data = json.loads(gn.EDITOR_LOCKFILE.read_text(encoding="utf-8"))
        lock_data["packages"]["node_modules/@codemirror/view"]["license"] = "Apache-2.0"
        bad_lock.write_text(json.dumps(lock_data), encoding="utf-8")
        with self.assertRaisesRegex(gn.NoticeError, "non-MIT"):
            gn.verify_editor_bundle(lockfile_path=bad_lock)

        lock_data = json.loads(gn.EDITOR_LOCKFILE.read_text(encoding="utf-8"))
        lock_data["packages"]["node_modules/extra-dep"] = {"version": "1.0.0", "license": "MIT"}
        bad_lock.write_text(json.dumps(lock_data), encoding="utf-8")
        with self.assertRaisesRegex(gn.NoticeError, "do not match embedded bundle notices"):
            gn.verify_editor_bundle(lockfile_path=bad_lock)

    def test_live_offline_dotnet_restore_for_linux_and_explorer(self) -> None:
        if platform.system() != "Linux" or platform.machine() not in ("x86_64", "amd64"):
            self.skipTest("linux-x64 restore graph requires a linux-x64 SDK host")
        dotnet = shutil.which("dotnet")
        home_packages = Path.home() / ".nuget" / "packages"
        if not dotnet or not (home_packages / "microsoft.aspnetcore.app.internal.assets/11.0.1").is_dir():
            self.skipTest("Offline NuGet cache is not populated on this host")
        if not (home_packages / "microsoft.aspnetcore.app.runtime.linux-x64/11.0.1").is_dir():
            self.skipTest("linux-x64 runtime pack is not cached on this host")
        if any(not (home_packages / name.lower() / str(info["version"])).is_dir()
               for name, info in gn.TOOL_PACKAGES.items()):
            self.skipTest("Tool dependencies are not cached on this host")

        native_art = self.temp / "live-native"
        explorer_art = self.temp / "live-explorer"
        mcp_art = self.temp / "live-mcp"
        tool_art = self.temp / "live-tool"
        for project, extra, art in (
            ("src/ServiceBusLite.Native/ServiceBusLite.Native.csproj", ["-r", "linux-x64"], native_art),
            ("src/ServiceBusLite.Explorer.Host/ServiceBusLite.Explorer.Host.csproj", [], explorer_art),
            ("src/ServiceBusLite.Mcp/ServiceBusLite.Mcp.csproj", [], mcp_art),
            ("src/ServiceBusLite.Tool/ServiceBusLite.Tool.csproj", [], tool_art),
        ):
            subprocess.run(
                [
                    dotnet,
                    "restore",
                    project,
                    *extra,
                    "--artifacts-path",
                    str(art),
                    "--packages",
                    str(home_packages),
                    "-s",
                    str(home_packages),
                    "--no-http-cache",
                    "--disable-build-servers",
                    "-p:NuGetAudit=false",
                ],
                cwd=gn.ROOT,
                check=True,
                capture_output=True,
            )
        native_assets = native_art / "obj/ServiceBusLite.Native/project.assets.json"
        explorer_assets = explorer_art / "obj/ServiceBusLite.Explorer.Host/project.assets.json"
        mcp_assets = mcp_art / "obj/ServiceBusLite.Mcp/project.assets.json"
        tool_assets = tool_art / "obj/ServiceBusLite.Tool/project.assets.json"
        # Preserve existing Linux/offline invocation (--assets only) and combined invocation.
        self.assertEqual(
            gn.main(["--check", "--assets", str(native_assets), "--packages", str(home_packages)]),
            0,
        )
        self.assertEqual(
            gn.main(
                [
                    "--check",
                    "--rid",
                    "linux-x64",
                    "--assets",
                    str(native_assets),
                    "--explorer-assets",
                    str(explorer_assets),
                    "--mcp-assets",
                    str(mcp_assets),
                    "--tool-assets",
                    str(tool_assets),
                    "--packages",
                    str(home_packages),
                ]
            ),
            0,
        )
        self.assertEqual(gn.main(["--check", "--tool-assets", str(tool_assets), "--packages", str(home_packages)]), 0)


if __name__ == "__main__":
    unittest.main()
