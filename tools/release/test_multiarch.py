import io
import unittest
from unittest.mock import Mock

import multiarch


class MultiarchTests(unittest.TestCase):
    def test_exact_platforms(self):
        def image(arch):
            return {"mediaType": multiarch.MANIFEST, "platform": {"os": "linux", "architecture": arch}}

        amd, arm = image("amd64"), image("arm64")
        self.assertEqual(multiarch.platforms({"manifests": [arm, amd]}), {"amd64": amd, "arm64": arm})
        for entries in ([arm], [amd, amd], [amd, arm, image("arm")], [amd, arm, arm]):
            with self.assertRaises(multiarch.release.CheckError):
                multiarch.platforms({"manifests": entries})

    def test_tampered_blob(self):
        archive = Mock()
        archive.extractfile.return_value = io.BytesIO(b"changed")
        with self.assertRaises(multiarch.release.CheckError):
            multiarch.blob(archive, {"size": 7, "digest": "sha256:" + "0" * 64})

    def test_architecture_independent_app_files(self):
        amd = {
            "app/ServiceBusLite.Native": "amd-executable",
            "app/libe_sqlite3.so": "amd-sqlite",
            "app/LICENSE": "license",
            "app/THIRD-PARTY-NOTICES.md": "notices",
        }
        arm = dict(amd)
        arm.update({
            "app/ServiceBusLite.Native": "arm-executable",
            "app/libe_sqlite3.so": "arm-sqlite",
        })
        self.assertEqual(
            multiarch.architecture_independent_app_files(amd),
            multiarch.architecture_independent_app_files(arm))
        self.assertEqual(
            {"app/LICENSE": "license", "app/THIRD-PARTY-NOTICES.md": "notices"},
            multiarch.architecture_independent_app_files(amd))

    def test_elf_payload_matches_platform_architecture(self):
        def image(arch):
            executable_machine = {"amd64": 62, "arm64": 183}[arch]
            return {
                "appEntries": {
                    "app/ServiceBusLite.Native": {
                        "type": "file",
                        "elf": {"class": 2, "endian": 1, "type": 3, "machine": executable_machine},
                    },
                    "app/libe_sqlite3.so": {
                        "type": "file",
                        "elf": {"class": 2, "endian": 1, "type": 3, "machine": executable_machine},
                    },
                }
            }

        for arch in ("amd64", "arm64"):
            with self.subTest(arch=arch):
                self.assertEqual(multiarch.elf_payload_diagnostics(image(arch), arch), [])
        self.assertTrue(multiarch.elf_payload_diagnostics(image("amd64"), "arm64"))
        self.assertTrue(multiarch.elf_payload_diagnostics(image("arm64"), "amd64"))
        broken = image("amd64")
        broken["appEntries"]["app/ServiceBusLite.Native"]["elf"]["type"] = 1
        self.assertTrue(multiarch.elf_payload_diagnostics(broken, "amd64"))
        missing = image("amd64")
        del missing["appEntries"]["app/libe_sqlite3.so"]
        self.assertTrue(multiarch.elf_payload_diagnostics(missing, "amd64"))
