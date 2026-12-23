import io
import unittest
from unittest.mock import patch
from urllib.error import HTTPError
from zipfile import ZipFile

import recover_preview_2 as recovery


def package(payload=b"approved", signed=False):
    stream = io.BytesIO()
    with ZipFile(stream, "w") as archive:
        archive.writestr("lib/test.dll", payload)
        if signed:
            archive.writestr(".signature.p7s", b"repository signature")
    stream.seek(0)
    return stream


class RecoveryTests(unittest.TestCase):
    def test_only_missing_unstarted_job_can_push(self):
        job = dict(id=158497277396, status="queued", runner_name=None, steps=[], conclusion=None)
        self.assertTrue(recovery.check_missing(job, False, "nuget"))
        self.assertFalse(recovery.check_missing(job, True, "nuget"))
        self.assertFalse(recovery.check_missing(job, True, "release"))
        with self.assertRaises(recovery.CheckError):
            recovery.check_missing(job, False, "release")
        for change in (dict(id=1), dict(steps=[{}]), dict(status="in_progress"),
                       dict(runner_name="runner"), dict(conclusion="success")):
            with self.subTest(change=change), self.assertRaises(recovery.CheckError):
                recovery.check_missing({**job, **change}, False, "nuget")

    def test_only_repository_signature_may_differ(self):
        with patch.object(recovery, "urlopen", return_value=package(signed=True)):
            self.assertTrue(recovery.matches_feed(package()))
        with patch.object(recovery, "urlopen", return_value=package(b"changed", signed=True)):
            with self.assertRaises(recovery.CheckError):
                recovery.matches_feed(package())

    def test_only_404_means_absent(self):
        for code in (404, 403, 500):
            with patch.object(recovery, "urlopen", side_effect=HTTPError("", code, "", {}, None)):
                if code == 404:
                    self.assertFalse(recovery.matches_feed(package()))
                else:
                    with self.assertRaises(HTTPError):
                        recovery.matches_feed(package())

    def test_reject_unrelated_changes_or_different_source(self):
        comparison = dict(status="ahead", merge_base_commit={"sha": recovery.COMMIT},
                          files=[{"status": "modified", "filename": "src/broker.cs"}])
        with patch.object(recovery.promotion, "api", return_value=comparison):
            with self.assertRaises(recovery.CheckError):
                recovery.check_source("9" * 40)
            comparison["files"][0]["filename"] = ".github/workflows/nuget.yml"
            comparison["merge_base_commit"]["sha"] = "1" * 40
            with self.assertRaises(recovery.CheckError):
                recovery.check_source("9" * 40)
