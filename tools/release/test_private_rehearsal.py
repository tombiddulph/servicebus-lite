#!/usr/bin/env python3
"""Targeted tests for the private release rehearsal approval-record checks."""

from __future__ import annotations

import importlib.util
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock

MODULE_PATH = Path(__file__).with_name("private_rehearsal.py")
SPEC = importlib.util.spec_from_file_location("private_rehearsal", MODULE_PATH)
assert SPEC and SPEC.loader
rehearsal = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(rehearsal)

TRUSTED = "https://tracker.example/private-records/123"
TRUSTED_URLS = {
    "nuget-tool": TRUSTED,
    "nuget-aspire": f"{TRUSTED}/aspire",
    "oci-image": f"{TRUSTED}/oci",
}


class ApprovalRecordConfigTests(unittest.TestCase):
    def write_config(self, directory: Path, data: object, name: str = "records.json") -> Path:
        path = directory / name
        path.write_text(json.dumps(data), encoding="utf-8")
        return path

    def valid_config(self) -> dict:
        return {
            "format": rehearsal.APPROVAL_RECORD_CONFIG_FORMAT,
            "records": dict(TRUSTED_URLS),
        }

    def test_missing_path_fails_closed(self) -> None:
        trusted, diagnostics = rehearsal.load_approval_record_config(None)
        self.assertEqual(trusted, {})
        self.assertTrue(rehearsal.has_diagnostic(diagnostics, "missing-approval-record-config"))

    def test_missing_file_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            trusted, diagnostics = rehearsal.load_approval_record_config(Path(temp) / "absent.json")
        self.assertEqual(trusted, {})
        self.assertTrue(rehearsal.has_diagnostic(diagnostics, "missing-approval-record-config"))

    def test_valid_config_loads_exact_urls(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            path = self.write_config(Path(temp), self.valid_config())
            trusted, diagnostics = rehearsal.load_approval_record_config(path)
        self.assertEqual(diagnostics, [])
        self.assertEqual(trusted, TRUSTED_URLS)

    def test_malformed_json_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "records.json"
            path.write_text("{not json", encoding="utf-8")
            trusted, diagnostics = rehearsal.load_approval_record_config(path)
        self.assertEqual(trusted, {})
        self.assertTrue(rehearsal.has_diagnostic(diagnostics, "invalid-approval-record-config"))

    def test_wrong_format_fails_closed(self) -> None:
        data = self.valid_config()
        data["format"] = "servicebus-lite-release-approval/v1"
        with tempfile.TemporaryDirectory() as temp:
            path = self.write_config(Path(temp), data)
            trusted, diagnostics = rehearsal.load_approval_record_config(path)
        self.assertEqual(trusted, {})
        self.assertTrue(rehearsal.has_diagnostic(diagnostics, "invalid-approval-record-config"))

    def test_missing_destination_fails_closed(self) -> None:
        data = self.valid_config()
        del data["records"]["oci-image"]
        with tempfile.TemporaryDirectory() as temp:
            path = self.write_config(Path(temp), data)
            trusted, diagnostics = rehearsal.load_approval_record_config(path)
        self.assertEqual(trusted, {})
        self.assertTrue(rehearsal.has_diagnostic(diagnostics, "invalid-approval-record-config"))

    def test_unknown_destination_fails_closed(self) -> None:
        data = self.valid_config()
        data["records"]["other-destination"] = TRUSTED
        with tempfile.TemporaryDirectory() as temp:
            path = self.write_config(Path(temp), data)
            trusted, diagnostics = rehearsal.load_approval_record_config(path)
        self.assertEqual(trusted, {})
        self.assertTrue(rehearsal.has_diagnostic(diagnostics, "invalid-approval-record-config"))

    def test_invalid_trusted_urls_fail_closed(self) -> None:
        invalid_urls = [
            None,
            123,
            "",
            " " + TRUSTED,
            TRUSTED + " ",
            "http://tracker.example/private-records/123",
            "https://user:pass@tracker.example/private-records/123",
            "https:///private-records/123",
            "https://tracker.example/private records/123",
            "https://tracker.example\\@attacker.example/record",
            "/private-records/123",
        ]
        for invalid in invalid_urls:
            with self.subTest(url=invalid):
                data = self.valid_config()
                data["records"]["nuget-tool"] = invalid
                with tempfile.TemporaryDirectory() as temp:
                    path = self.write_config(Path(temp), data)
                    trusted, diagnostics = rehearsal.load_approval_record_config(path)
                self.assertEqual(trusted, {})
                self.assertTrue(rehearsal.has_diagnostic(diagnostics, "invalid-approval-record-config"))

    def test_candidate_cannot_supply_its_own_trusted_records(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            candidate = Path(temp).resolve() / "candidate"
            candidate.mkdir()
            path = self.write_config(candidate, self.valid_config())
            alias = candidate.parent / "alias.json"
            alias.symlink_to(path)
            for source in (path, alias):
                trusted, errors = rehearsal.load_approval_record_config(source, excluded_roots=(candidate,))
                self.assertEqual(trusted, {})
                self.assertTrue(rehearsal.has_diagnostic(errors, "invalid-approval-record-config"))

    def test_duplicate_fields_and_invalid_encoding_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "records.json"
            valid = json.dumps(self.valid_config())
            duplicate = valid.replace('"records": {', '"records": {"oci-image":"https://example.invalid",')
            for raw in (duplicate.encode(), b"\xff"):
                path.write_bytes(raw)
                trusted, errors = rehearsal.load_approval_record_config(path)
                self.assertEqual(trusted, {})
                self.assertTrue(rehearsal.has_diagnostic(errors, "invalid-approval-record-config"))

    @mock.patch.dict(os.environ, {rehearsal.APPROVAL_RECORD_CONFIG_ENV: ""})
    def test_environment_path_resolution(self) -> None:
        self.assertIsNone(rehearsal.resolve_approval_record_config_path(None))
        self.assertEqual(
            rehearsal.resolve_approval_record_config_path("explicit.json"),
            Path("explicit.json"),
        )
        with mock.patch.dict(os.environ, {rehearsal.APPROVAL_RECORD_CONFIG_ENV: "/private/records.json"}):
            self.assertEqual(
                rehearsal.resolve_approval_record_config_path(None),
                Path("/private/records.json"),
            )
            self.assertEqual(
                rehearsal.resolve_approval_record_config_path("explicit.json"),
                Path("explicit.json"),
            )


class ApprovalRecordUrlTests(unittest.TestCase):
    def test_exact_trusted_url_is_accepted(self) -> None:
        self.assertTrue(rehearsal.validate_approval_record_url(TRUSTED))
        self.assertIsNone(rehearsal.approval_record_url_problem(TRUSTED, TRUSTED))

    def test_substring_and_wrapped_urls_are_rejected(self) -> None:
        candidates = [
            f"https://attacker.example/?next={TRUSTED}",
            f"{TRUSTED}?redirect=https://example.org",
            f"{TRUSTED}#fragment",
            f"{TRUSTED}/",
            f"{TRUSTED}/extra",
            f"{TRUSTED}0",
            TRUSTED.upper(),
        ]
        for candidate in candidates:
            with self.subTest(url=candidate):
                problem = rehearsal.approval_record_url_problem(candidate, TRUSTED)
                self.assertEqual(problem, "record_url must exactly match the configured trusted approval record URL")
        for candidate in (f" {TRUSTED}", f"{TRUSTED} "):
            with self.subTest(url=candidate):
                problem = rehearsal.approval_record_url_problem(candidate, TRUSTED)
                self.assertEqual(problem, "record_url must be an exact HTTPS URL")

    def test_old_tracker_url_is_rejected_after_migration(self) -> None:
        old_url = "https://github.com/old-owner/old-repository/issues/999"
        problem = rehearsal.approval_record_url_problem(old_url, TRUSTED)
        self.assertEqual(problem, "record_url must exactly match the configured trusted approval record URL")

    def test_untrusted_or_missing_expected_url_fails_closed(self) -> None:
        self.assertEqual(
            rehearsal.approval_record_url_problem(TRUSTED, None),
            "record_url cannot be validated without trusted approval record configuration",
        )
        self.assertEqual(
            rehearsal.approval_record_url_problem(None, TRUSTED),
            "record_url must be an exact HTTPS URL",
        )
        self.assertEqual(
            rehearsal.approval_record_url_problem("http://tracker.example/records/123", TRUSTED),
            "record_url must be an exact HTTPS URL",
        )


if __name__ == "__main__":
    unittest.main()
