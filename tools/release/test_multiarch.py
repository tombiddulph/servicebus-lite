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
