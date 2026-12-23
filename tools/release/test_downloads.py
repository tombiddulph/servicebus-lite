import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest.mock import patch
import zipfile

import downloads as d


VERSION = "0.1.0"


class DownloadTests(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.temp = Path(work.name)
        self.assets = self.temp / "assets"
        self.assets.mkdir()

    def native(self, rid, extra=None, attributes=0x20):
        source = self.temp / "native" / f"candidate-{rid}"
        source.mkdir(parents=True)
        path = source / d.native_name(VERSION, rid)
        files = {name: (d.release.ROOT / name).read_bytes() for name in d.NOTICES}
        files["README.txt"] = f"Service Bus Lite {VERSION} ({rid})\n".encode()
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

    def explorer(self):
        folder = self.temp / "rehearsal/publish-explorer-host"
        for name in d.release.EXPLORER_HOST_REQUIRED_FILES:
            path = folder / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(b"fixture")
            if name.endswith("json-editor.js"):
                path.write_bytes((d.release.ROOT / "src/ServiceBusLite.Explorer/wwwroot/json-editor.js").read_bytes())
            elif name.endswith(".deps.json"):
                path.write_text(json.dumps({"libraries": {f"{d.HOST}/{VERSION}": {}}}))
        return folder

    def test_all_six_downloads_and_extracted_smoke(self):
        for rid in d.RIDS:
            self.native(rid)
        self.explorer()

        def smoke(command, cwd, check):
            self.assertTrue(check)
            for path in command[-2:]:
                self.assertTrue(path.is_file())

        with patch.object(d.subprocess, "run", side_effect=smoke) as run:
            d.stage(self.temp, self.assets, VERSION)
            run.assert_called_once()
        self.assertEqual(set(d.names(VERSION)), {p.name for p in self.assets.iterdir()})
        with zipfile.ZipFile(self.assets / d.names(VERSION)[-1]) as archive:
            self.assertTrue(set(d.NOTICES).issubset(archive.namelist()))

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
        for rid in ("linux-arm64", "win-arm64"):
            path = self.native(rid, "../extra")
            with self.assertRaisesRegex(d.release.CheckError, "payload"):
                d.collect_native(path.parent, self.assets, VERSION, rid)

    def test_reject_platform_specific_explorer_and_wrong_version(self):
        folder = self.explorer()
        target = self.assets / "explorer.zip"
        with self.assertRaisesRegex(d.release.CheckError, "version"):
            d.package_explorer(folder, target, "1.0.0")
        (folder / d.HOST).write_bytes(b"apphost")
        with self.assertRaisesRegex(d.release.CheckError, "Unexpected"):
            d.package_explorer(folder, target, VERSION)
