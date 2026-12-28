import shutil
import tempfile
import unittest
from pathlib import Path

import preview_edits
import promotion
import private_rehearsal as release


ROOT = Path(__file__).resolve().parents[2]


class CandidateEditsTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.repo = Path(self.tmp.name)
        paths = set(preview_edits._FILES) | set(release.RELEASE_PROJECTS) | {"CHANGELOG.md"}
        for path in paths:
            source = ROOT / path
            target = self.repo / path
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, target)
        current = release.read_versions(ROOT)[0]
        for path in preview_edits._FILES:
            target = self.repo / path
            target.write_text(target.read_text().replace(current, "0.1.1"))
        (self.repo / "CHANGELOG.md").write_text(
            "# Changelog\n\n## [Unreleased]\n\n### Added\n\n- Work.\n\n"
            "## [0.1.1]\n\nPrevious release.\n"
        )
        (self.repo / "docs/release-notes").mkdir(parents=True)

    def apply(self, edits):
        for path, contents in edits.items():
            target = self.repo / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(contents)

    def test_preview_sequence_and_stable(self):
        for version in ("0.2.0-preview.1", "0.2.0-preview.2", "0.2.0"):
            before = {p: (self.repo / p).read_bytes() for p in preview_edits._FILES}
            edits = preview_edits.candidate_edits(self.repo, version)
            self.assertEqual(edits, preview_edits.candidate_edits(self.repo, version))
            self.assertEqual(set(edits), set(before) | {
                "CHANGELOG.md", f"docs/release-notes/{version}.md",
                f"docs/release-notes/{version}.github.md",
            })
            self.assertEqual(before, {p: (self.repo / p).read_bytes() for p in before})
            self.assertIn(f'DefaultImageTag = "{version}"', edits["src/ServiceBusLite.Testcontainers/ServiceBusLiteBuilder.cs"].decode())
            self.assertIn(f"dotnet add package ServiceBusLite.Testcontainers --version {version}", edits[f"docs/release-notes/{version}.md"].decode())
            readme = edits["src/ServiceBusLite.Testcontainers/README.md"].decode()
            self.assertEqual(readme.count(f"servicebus-lite:{version}"), 3)
            self.assertIn(f"ServiceBusLite.Testcontainers --version {version}", readme)
            self.assertIn("Azure.Messaging.ServiceBus --version 7.21.0", readme)
            self.apply(edits)
            self.assertTrue(all(v == version for v in release.read_versions(self.repo)))
            self.assertEqual((self.repo / "CHANGELOG.md").read_text().count("## [Unreleased]"), 1)
            self.assertIn("human review", edits[f"docs/release-notes/{version}.md"].decode().lower())
            for required in ("Upgrade", "Known compatibility differences", "Rollback", release.ROADMAP_LINK):
                self.assertIn(required, edits[f"docs/release-notes/{version}.md"].decode())

    def test_invalid_versions(self):
        for version in ("v0.2.0", "0.2.0-preview.0", "0.02.0", "1.0.0", "0.1.1", "../x"):
            with self.subTest(version=version), self.assertRaises(ValueError):
                preview_edits.candidate_edits(self.repo, version)

    def test_public_preparation_requires_completed_notes_and_changelog(self):
        version = "0.2.0-preview.1"
        self.apply(preview_edits.candidate_edits(self.repo, version))
        for suffix in (".md", ".github.md"):
            with self.assertRaisesRegex(release.CheckError, "draft release notes"):
                promotion.check_preview_notes(self.repo, version)
            (self.repo / f"docs/release-notes/{version}{suffix}").write_text("Reviewed changes.")
        with self.assertRaisesRegex(release.CheckError, "changelog"):
            promotion.check_preview_notes(self.repo, version)
        path = self.repo / "CHANGELOG.md"
        path.write_text(f"# Changelog\n\n## [{version}](url) - 2026-12-26\n\n## [Older]\n\nEarlier.\n")
        with self.assertRaisesRegex(release.CheckError, "changelog"):
            promotion.check_preview_notes(self.repo, version)
        path.write_text(f"# Changelog\n\n## [Unreleased]\n\n## [{version}]\n\nReviewed changes.\n")
        promotion.check_preview_notes(self.repo, version)

    def test_stale_and_duplicate_pins(self):
        path = self.repo / "tests/ServiceBusLite.Aspire.Hosting.Tests/ServiceBusLiteResourceTests.cs"
        original = path.read_text()
        for text in (original.replace("0.1.1", "0.1.0"), original + '\n"ghcr.io/tombiddulph/servicebus-lite:0.1.1"\n'):
            path.write_text(text)
            with self.assertRaises(ValueError):
                preview_edits.candidate_edits(self.repo, "0.2.0-preview.1")

    def test_duplicate_notes_and_changelog(self):
        notes = self.repo / "docs/release-notes/0.2.0-preview.1.github.md"
        notes.write_text("existing")
        with self.assertRaises(ValueError):
            preview_edits.candidate_edits(self.repo, "0.2.0-preview.1")
        notes.unlink()
        changelog = self.repo / "CHANGELOG.md"
        changelog.write_text(changelog.read_text() + "\n## [0.2.0-preview.1]\n")
        with self.assertRaises(ValueError):
            preview_edits.candidate_edits(self.repo, "0.2.0-preview.1")

    def test_docker_and_constant_drift(self):
        for path in ("Dockerfile", "src/ServiceBusLite.Aspire.Hosting/ServiceBusLiteToolResourceBuilderExtensions.cs", "src/ServiceBusLite.Testcontainers/ServiceBusLiteBuilder.cs", "src/ServiceBusLite.Testcontainers/README.md"):
            target = self.repo / path
            original = target.read_text()
            target.write_text(original.replace("0.1.1", "0.1.0"))
            with self.subTest(path=path), self.assertRaises(ValueError):
                preview_edits.candidate_edits(self.repo, "0.2.0-preview.1")
            target.write_text(original)


if __name__ == "__main__":
    unittest.main()
