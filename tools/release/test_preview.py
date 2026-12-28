import contextlib
import io
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).parent))
import preview


class PreviewTests(unittest.TestCase):
    def setUp(self):
        self.history = ""
        self.tags = ""
        self.prs = []
        self.versions = set()
        self.partial = False
        self.sha = "a" * 40

    def run_git(self, *args, **kwargs):
        if args[1:3] == ("rev-parse", "HEAD"):
            return self.sha
        if "--is-shallow-repository" in args:
            return "false"
        if "--tags" in args:
            return self.tags
        if "log" in args:
            self.assertIn("--diff-merges=first-parent", args)
            return self.history
        raise AssertionError(args)

    def gh(self, endpoint):
        if "/pulls/42/files?" in endpoint:
            return [{"filename": "Directory.Build.props", "patch": "+    <Version>0.2.0-preview.1</Version>"}]
        if "/pulls?" in endpoint:
            return self.prs
        if "/releases?" in endpoint:
            return [{"tag_name": v} for v in self.versions]
        if "/container/" in endpoint:
            return [{"metadata": {"container": {"tags": list(self.versions)}}}]
        return [{"name": v} for v in (set() if self.partial else self.versions)]

    def http(self, url):
        if "nuget.org" in url:
            return {"versions": list(self.versions)}
        return {"results": [{"name": v} for v in self.versions], "next": None}

    def discover(self, base="0.2.0"):
        with patch.object(preview, "remote_sha", return_value=self.sha), patch.object(preview, "run", side_effect=self.run_git), patch.object(preview, "gh_pages", side_effect=self.gh), patch.object(preview, "http_json", side_effect=self.http):
            return preview.discover(Path("."), base)

    def test_no_previews_and_unrelated_base(self):
        self.history = "+## [0.3.0-preview.99]\n+Example: 0.2.0-preview.5\n"
        self.assertEqual(self.discover()[1], "0.2.0-preview.1")

    def test_merged_gaps_and_numeric_order(self):
        self.history = "+## [0.2.0-preview.1]\n+    <Version>0.2.0-preview.9</Version>\n+## [0.2.0-preview.3]\n"
        self.assertEqual(self.discover()[1], "0.2.0-preview.10")

    def test_complete_release(self):
        self.versions = {"0.2.0-preview.2"}
        self.tags = "sha\trefs/tags/v0.2.0-preview.2"
        self.assertEqual(self.discover()[1], "0.2.0-preview.3")

    def test_initial_mcp_publication_and_missing_mirror(self):
        self.versions = {"0.2.0-preview.1"}
        self.tags = "sha\trefs/tags/v0.2.0-preview.1"
        original_http, original_gh = self.http, self.gh

        def first_package(url):
            if "/servicebuslite.mcp/" in url.lower():
                raise preview.NotFound("HTTP 404")
            return original_http(url)

        def first_mirror(endpoint):
            if "/ServiceBusLite.Mcp/" in endpoint:
                raise preview.NotFound("HTTP 404")
            return original_gh(endpoint)

        self.http, self.gh = first_package, first_mirror
        self.assertEqual(self.discover()[1], "0.2.0-preview.2")
        self.versions.add("0.2.0-preview.2")
        self.tags += "\nsha\trefs/tags/v0.2.0-preview.2"
        with self.assertRaisesRegex(preview.DiscoveryError, "Partial release 0.2.0-preview.2"):
            self.discover()
        self.http = original_http
        with self.assertRaisesRegex(preview.DiscoveryError, "github:ServiceBusLite.Mcp"):
            self.discover()

    def test_unpublished_testcontainers_allows_404_on_both_registries(self):
        self.versions = {"0.2.0"}
        original_http, original_gh = self.http, self.gh
        def http(url):
            if "/servicebuslite.testcontainers/" in url.lower():
                raise preview.NotFound("HTTP 404")
            return original_http(url)
        def gh(endpoint):
            if "/servicebuslite.testcontainers/" in endpoint.lower():
                raise preview.NotFound("HTTP 404")
            return original_gh(endpoint)
        self.http, self.gh = http, gh
        self.assertEqual(self.discover("0.3.0")[1], "0.3.0-preview.1")
        self.versions.add("0.3.0-preview.1")
        self.tags = "sha\trefs/tags/v0.3.0-preview.1"
        with self.assertRaisesRegex(preview.DiscoveryError, "Partial release.*ServiceBusLite.Testcontainers"):
            self.discover("0.3.0")
        self.http = original_http
        with self.assertRaisesRegex(preview.DiscoveryError, "github:ServiceBusLite.Testcontainers"):
            self.discover("0.3.0")

    def test_github_package_403_is_not_a_new_package(self):
        for status, missing in ((403, False), (404, True)):
            failure = preview.subprocess.CalledProcessError(1, "gh", stderr=f"gh: Error (HTTP {status})")
            with patch.object(preview.subprocess, "check_output", side_effect=failure):
                with self.assertRaises(preview.DiscoveryError) as raised:
                    preview.gh_pages("users/test/packages/nuget/ServiceBusLite.Mcp/versions")
                self.assertEqual(isinstance(raised.exception, preview.NotFound), missing)

    def test_invalid(self):
        for value in ("v0.2.0", "0.02.0", "1.0.0", "0.2.0-preview.1", "0.2.0+build"):
            with self.subTest(value=value), self.assertRaises(preview.DiscoveryError):
                self.discover(value)

    def test_stable_and_partial_and_duplicate(self):
        self.versions = {"0.2.0"}
        with self.assertRaisesRegex(preview.DiscoveryError, "Stable"):
            self.discover()
        self.versions = {"0.2.0-preview.1"}
        self.partial = True
        with self.assertRaisesRegex(preview.DiscoveryError, "Partial"):
            self.discover()
        self.partial = False
        self.tags = "sha\trefs/tags/v0.2.0-preview.1\nsha\trefs/tags/0.2.0-preview.1"
        with self.assertRaisesRegex(preview.DiscoveryError, "Duplicate"):
            self.discover()

    def test_open_pr_and_unavailable_registry(self):
        self.prs = [{"number": 42, "state": "open", "title": "Update defaults"}]
        with self.assertRaisesRegex(preview.DiscoveryError, "open PR"):
            self.discover()
        self.prs = [{"number": 42, "state": "open", "title": "Release 0.2.0-preview.1"}]
        with self.assertRaisesRegex(preview.DiscoveryError, "open PR"):
            self.discover()
        self.prs = []
        with patch.object(preview, "remote_sha", return_value=self.sha), patch.object(preview, "run", side_effect=self.run_git), patch.object(preview, "gh_pages", side_effect=self.gh), patch.object(preview, "http_json", side_effect=preview.DiscoveryError("unavailable")):
            with self.assertRaisesRegex(preview.DiscoveryError, "unavailable"):
                preview.discover(Path("."), "0.2.0")

    def test_apply_stale_refused_and_dry_run_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "file").write_text("old\n")
            edits = {"file": b"new\n"}
            with patch.object(preview, "ROOT", root), patch.object(preview, "run", side_effect=lambda *a, **k: "feature" if "--show-current" in a else ""), patch.object(preview, "discover", return_value=(self.sha, "0.2.0-preview.1", [])), patch.object(preview, "prepare_edits", return_value=(edits, {"file": b"old\n"})), contextlib.redirect_stdout(io.StringIO()) as out, contextlib.redirect_stderr(io.StringIO()):
                output = root / "output"
                self.assertEqual(preview.main(["--target-version", "0.2.0", "--github-output", str(output)]), 0)
                self.assertIn("+new", out.getvalue())
                self.assertIn("version=0.2.0-preview.1", output.read_text())
                self.assertEqual(preview.main(["--target-version", "0.2.0", "--apply", "--expected-version", "0.2.0-preview.2", "--expected-sha", self.sha]), 1)
                self.assertEqual((root / "file").read_text(), "old\n")
                self.assertEqual(preview.main(["--target-version", "0.2.0", "--apply", "--expected-version", "0.2.0-preview.1", "--expected-sha", self.sha]), 0)
                self.assertEqual((root / "file").read_text(), "new\n")


if __name__ == "__main__":
    unittest.main()
