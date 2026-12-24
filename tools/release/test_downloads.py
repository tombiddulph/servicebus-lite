import gzip
import io
import json
from pathlib import Path
import re
import tarfile
import tempfile
import unittest
from unittest.mock import patch
import zipfile

import downloads as d
import generate_notices as notices


VERSION = "0.1.0"


def reconstruct_aspnet_internal_assets_notices() -> bytes:
    text = (d.release.ROOT / "THIRD-PARTY-NOTICES.md").read_text(encoding="utf-8")
    match = re.search(
        r"### ASP\.NET Core runtime pack third-party notices\n\n.*?\n```text\n(.*?)```\n",
        text,
        flags=re.S,
    )
    assert match is not None
    lines = match.group(1).splitlines()
    for line_number in (381, 404, 405, 406, 407, 408, 409, 437, 438, 439, 445, 446, 671):
        lines[line_number - 1] += " "
    return ("\r\n".join(lines) + "\r\n\r\n").encode("utf-8")


ASPNET_INTERNAL_ASSETS_NOTICE_BYTES = reconstruct_aspnet_internal_assets_notices()


class DownloadTests(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.temp = Path(work.name)
        self.assets = self.temp / "assets"
        self.assets.mkdir()

    def native(self, rid, extra=None, attributes=0x20, crlf_notices=False, notice_override=None,
               version=VERSION):
        source = self.temp / "native" / f"candidate-{rid}"
        source.mkdir(parents=True, exist_ok=True)
        path = source / d.native_name(version, rid)
        files = {}
        for name in d.NOTICES:
            raw = (d.release.ROOT / name).read_bytes()
            if crlf_notices:
                raw = raw.replace(b"\n", b"\r\n")
            files[name] = raw
        if notice_override:
            files.update(notice_override)
        files["README.txt"] = f"Service Bus Lite {version} ({rid})\n".encode()
        if extra:
            files[extra] = b"unexpected"
        if rid.startswith("win-"):
            with zipfile.ZipFile(path, "w") as archive:
                broker = zipfile.ZipInfo("ServiceBusLite.Native.exe")
                broker.create_system = 0
                broker.external_attr = attributes
                archive.writestr(broker, b"test")
                archive.writestr("e_sqlite3.dll", b"test")
                for name, data in files.items():
                    archive.writestr(name, data)
        else:
            files["ServiceBusLite.Native"] = b"test"
            files["libe_sqlite3.dylib" if rid.startswith("osx-") else "libe_sqlite3.so"] = b"test"
            with tarfile.open(path, "w:gz") as archive:
                for name, data in files.items():
                    info = tarfile.TarInfo(name)
                    info.size = len(data)
                    info.mode = 0o755
                    archive.addfile(info, io.BytesIO(data))
        (source / (path.name + ".sha256")).write_text(f"{d.release.sha256_file(path)}  {path.name}\n")
        return path

    def explorer(self, *, extra_restore_pkg=None, license_expr="MIT", notice_bytes=None,
                 version=VERSION):
        rehearsal_dir = self.temp / "rehearsal"
        packages = rehearsal_dir / "packages"
        pkg_dir = packages / "microsoft.aspnetcore.app.internal.assets" / "11.0.1"
        swa_dir = pkg_dir / "staticwebassets" / "_framework"
        swa_dir.mkdir(parents=True, exist_ok=True)
        (pkg_dir / "microsoft.aspnetcore.app.internal.assets.nuspec").write_text(
            '<?xml version="1.0" encoding="utf-8"?>'
            '<package xmlns="http://schemas.microsoft.com/packaging/2012/06/nuspec.xsd">'
            "<metadata>"
            "<id>Microsoft.AspNetCore.App.Internal.Assets</id>"
            "<version>11.0.1</version>"
            "<authors>Microsoft</authors>"
            f'<license type="expression">{license_expr}</license>'
            "<copyright>© Microsoft Corporation. All rights reserved.</copyright>"
            f'<repository type="git" url="https://github.com/dotnet/dotnet" commit="{notices.DOTNET_COMMIT}" />'
            "</metadata></package>",
            encoding="utf-8",
        )
        (pkg_dir / "THIRD-PARTY-NOTICES.TXT").write_bytes(
            ASPNET_INTERNAL_ASSETS_NOTICE_BYTES if notice_bytes is None else notice_bytes
        )
        (swa_dir / "blazor.web.js").write_bytes(b"blazor-web-fixture")
        (swa_dir / "blazor.server.js").write_bytes(b"blazor-server-fixture")

        libraries = {
            "Microsoft.AspNetCore.App.Internal.Assets/11.0.1": {"type": "package"},
            "ServiceBusLite.Explorer/1.0.0": {"type": "project"},
            "ServiceBusLite.Management/1.0.0": {"type": "project"},
        }
        if extra_restore_pkg is not None:
            libraries[extra_restore_pkg] = {"type": "package"}
        assets_file = rehearsal_dir / "build-explorer-host" / "obj" / d.HOST / "project.assets.json"
        assets_file.parent.mkdir(parents=True, exist_ok=True)
        assets_file.write_text(
            json.dumps(
                {
                    "project": {
                        "restore": {
                            "projectName": d.HOST,
                            "packagesPath": str(packages),
                        },
                        "frameworks": {"net11.0": {}},
                    },
                    "libraries": libraries,
                }
            ),
            encoding="utf-8",
        )

        folder = rehearsal_dir / "publish-explorer-host"
        for name in d.release.EXPLORER_HOST_REQUIRED_FILES:
            path = folder / name
            path.parent.mkdir(parents=True, exist_ok=True)
            if name == "wwwroot/_framework/blazor.web.js":
                path.write_bytes(b"blazor-web-fixture")
            elif name == "wwwroot/_framework/blazor.server.js":
                path.write_bytes(b"blazor-server-fixture")
            elif name.endswith("json-editor.js"):
                path.write_bytes((d.release.ROOT / "src/ServiceBusLite.Explorer/wwwroot/json-editor.js").read_bytes())
            elif name.endswith(".deps.json"):
                path.write_text(
                    json.dumps(
                        {
                            "targets": {
                                ".NETCoreApp,Version=v11.0": {
                                    f"{d.HOST}/{version}": {},
                                    "ServiceBusLite.Explorer/1.0.0": {},
                                    "ServiceBusLite.Management/1.0.0": {},
                                }
                            },
                            "libraries": {
                                f"{d.HOST}/{version}": {"type": "project"},
                                "ServiceBusLite.Explorer/1.0.0": {"type": "project"},
                                "ServiceBusLite.Management/1.0.0": {"type": "project"},
                            },
                        }
                    ),
                    encoding="utf-8",
                )
            else:
                path.write_bytes(b"fixture")
        return folder

    def test_four_broker_downloads_and_extracted_explorer_smoke(self):
        for rid in ("linux-x64", "linux-arm64", "win-x64", "win-arm64"):
            self.native(rid, crlf_notices=rid.startswith("win-"))
        folder = self.explorer()
        # Precompressed static assets matching verified uncompressed files are allowed.
        editor_bytes = (folder / "wwwroot/_content/ServiceBusLite.Explorer/json-editor.js").read_bytes()
        (folder / "wwwroot/_content/ServiceBusLite.Explorer/json-editor.js.gz").write_bytes(
            gzip.compress(editor_bytes)
        )
        (folder / "wwwroot/_content/ServiceBusLite.Explorer/json-editor.js.br").write_bytes(b"brotli")

        def smoke(command, cwd, check):
            self.assertTrue(check)
            for path in command[-2:]:
                self.assertTrue(path.is_file())

        with patch.object(d.subprocess, "run", side_effect=smoke) as run:
            d.stage(self.temp, self.assets, VERSION)
            run.assert_called_once()
        self.assertEqual(set(d.names(VERSION)), {p.name for p in self.assets.iterdir()})
        self.assertNotIn(f"servicebus-lite-{VERSION}-osx-arm64.tar.gz", d.names(VERSION))
        explorer_zip = self.assets / d.names(VERSION)[-1]
        d.check_explorer(explorer_zip, VERSION)
        with zipfile.ZipFile(explorer_zip) as archive:
            self.assertTrue(set(d.NOTICES).issubset(archive.namelist()))

    def test_five_broker_downloads_include_macos_for_0_1_1(self):
        version = "0.1.1"
        rids = ("linux-x64", "linux-arm64", "win-x64", "win-arm64", "osx-arm64")
        self.assertEqual(set(d.release_rids(version)), set(rids))
        for rid in rids:
            self.native(rid, crlf_notices=rid.startswith("win-"), version=version)
        self.explorer(version=version)

        def smoke(command, cwd, check):
            self.assertTrue(check)
            for path in command[-2:]:
                self.assertTrue(path.is_file())

        with patch.object(d.subprocess, "run", side_effect=smoke) as run:
            d.stage(self.temp, self.assets, version)
            run.assert_called_once()
        expected = set(d.names(version))
        self.assertEqual(expected, {p.name for p in self.assets.iterdir()})
        macos_name = f"servicebus-lite-{version}-osx-arm64.tar.gz"
        self.assertIn(macos_name, expected)
        macos_archive = self.assets / macos_name
        d.check_native(macos_archive, version, "osx-arm64")
        with tarfile.open(macos_archive, "r:gz") as archive:
            self.assertEqual(
                set(archive.getnames()),
                {
                    "ServiceBusLite.Native",
                    "libe_sqlite3.dylib",
                    "README.txt",
                    "LICENSE",
                    "THIRD-PARTY-NOTICES.md",
                },
            )
        explorer_zip = self.assets / d.names(version)[-1]
        self.assertEqual(explorer_zip.name, f"servicebus-lite-{version}-explorer.zip")
        d.check_explorer(explorer_zip, version)

    def test_reject_windows_directory_and_reparse_point(self):
        for rid, attributes in (("win-x64", 0x10), ("win-arm64", 0x420)):
            path = self.native(rid, attributes=attributes)
            with self.assertRaisesRegex(d.release.CheckError, "payload"):
                d.collect_native(path.parent, self.assets, VERSION, rid)

    def test_reject_changed_runner_artifact(self):
        path = self.native("win-x64")
        path.write_bytes(b"changed")
        with self.assertRaisesRegex(d.release.CheckError, "altered"):
            d.collect_native(path.parent, self.assets, VERSION, "win-x64")

    def test_reject_unexpected_archive_members_even_with_matching_checksum(self):
        for rid in ("linux-arm64", "win-arm64", "osx-arm64"):
            path = self.native(rid, "../extra")
            with self.assertRaisesRegex(d.release.CheckError, "payload"):
                d.collect_native(path.parent, self.assets, VERSION, rid)

    def test_reject_desktop_archive_with_wrong_notice_or_license(self):
        for rid in ("osx-arm64", "win-x64", "win-arm64"):
            for notice_name in d.NOTICES:
                path = self.native(rid, notice_override={notice_name: b"tampered\n"})
                with self.assertRaisesRegex(d.release.CheckError, f"Wrong {notice_name}"):
                    d.collect_native(path.parent, self.assets, VERSION, rid)

    def test_reject_platform_specific_explorer_and_wrong_version(self):
        folder = self.explorer()
        target = self.assets / "explorer.zip"
        with self.assertRaisesRegex(d.release.CheckError, "version"):
            d.package_explorer(folder, target, "1.0.0")
        (folder / d.HOST).write_bytes(b"apphost")
        with self.assertRaisesRegex(d.release.CheckError, "Unexpected"):
            d.package_explorer(folder, target, VERSION)

    def test_reject_missing_or_unreviewed_explorer_restore_metadata(self):
        folder = self.explorer(extra_restore_pkg="Unreviewed.Package/1.0.0")
        with self.assertRaisesRegex(d.release.CheckError, "manifest"):
            d.package_explorer(folder, self.assets / "extra-pkg.zip", VERSION)

        folder = self.explorer(license_expr="GPL-3.0-only")
        with self.assertRaisesRegex(d.release.CheckError, "Licence change"):
            d.package_explorer(folder, self.assets / "bad-license.zip", VERSION)

        folder = self.explorer(notice_bytes=b"tampered third-party notices\r\n")
        with self.assertRaisesRegex(d.release.CheckError, "Hash mismatch"):
            d.package_explorer(folder, self.assets / "bad-notice.zip", VERSION)

        assets_path = self.temp / "rehearsal/build-explorer-host/obj" / d.HOST / "project.assets.json"
        assets_path.unlink()
        with self.assertRaisesRegex(d.release.CheckError, "Missing Explorer restore assets"):
            d.package_explorer(folder, self.assets / "missing-assets.zip", VERSION)

    def test_reject_unreviewed_runtime_dependency_or_wwwroot_asset_in_explorer(self):
        folder = self.explorer()
        deps_path = folder / f"{d.HOST}.deps.json"
        deps = json.loads(deps_path.read_text(encoding="utf-8"))
        deps["libraries"]["Newtonsoft.Json/13.0.3"] = {"type": "package"}
        deps_path.write_text(json.dumps(deps), encoding="utf-8")
        with self.assertRaisesRegex(d.release.CheckError, "Unreviewed runtime dependency"):
            d.package_explorer(folder, self.assets / "pkg-dep.zip", VERSION)

        folder = self.explorer()
        (folder / "wwwroot/_framework/blazor.web.js").write_bytes(b"tampered-blazor")
        with self.assertRaisesRegex(d.release.CheckError, "does not match restored"):
            d.package_explorer(folder, self.assets / "bad-blazor.zip", VERSION)

        folder = self.explorer()
        vendor = folder / "wwwroot/vendor/unreviewed.js"
        vendor.parent.mkdir(parents=True, exist_ok=True)
        vendor.write_bytes(b"console.log(1);")
        with self.assertRaisesRegex(d.release.CheckError, "Unexpected"):
            d.package_explorer(folder, self.assets / "vendor.zip", VERSION)

        folder = self.explorer()
        (folder / "wwwroot/_framework/blazor.web.js.gz").write_bytes(gzip.compress(b"wrong-payload"))
        with self.assertRaisesRegex(d.release.CheckError, "Precompressed"):
            d.package_explorer(folder, self.assets / "bad-gzip.zip", VERSION)

    def test_check_explorer_rejects_tampered_archive_notices_or_bundle(self):
        folder = self.explorer()
        valid_zip = self.assets / "valid-explorer.zip"
        d.package_explorer(folder, valid_zip, VERSION)

        for field, replacement, pattern in (
            ("THIRD-PARTY-NOTICES.md", b"altered notices\n", "Wrong THIRD-PARTY-NOTICES.md"),
            ("LICENSE", b"altered license\n", "Wrong LICENSE"),
            ("wwwroot/_content/ServiceBusLite.Explorer/json-editor.js", b"/* stripped */\n", "Wrong wwwroot"),
            ("README.txt", b"Service Bus Lite Explorer 9.9.9\n", "Wrong build"),
        ):
            mutated = self.assets / f"mutated-{Path(field).name}.zip"
            with zipfile.ZipFile(valid_zip) as src, zipfile.ZipFile(mutated, "w") as dst:
                for info in src.infolist():
                    data = replacement if info.filename == field else src.read(info.filename)
                    dst.writestr(info, data)
            with self.assertRaisesRegex(d.release.CheckError, pattern):
                d.check_explorer(mutated, VERSION)


if __name__ == "__main__":
    unittest.main()
