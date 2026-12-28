#!/usr/bin/env python3
"""Tests for tools/release/managed.py."""

from __future__ import annotations

import os
from pathlib import Path
import tempfile
import unittest
import zipfile
from unittest import mock

import managed
import private_rehearsal as rehearsal


VERSION = "0.1.1"


def make_managed_tree(root: Path, version: str = VERSION) -> Path:
    managed_dir = root / "managed"
    feed = managed_dir / "feed"
    explorer = managed_dir / "explorer"
    (explorer / "wwwroot" / "_framework").mkdir(parents=True)
    feed.mkdir(parents=True)
    for filename in managed.package_filenames(version).values():
        (feed / filename).write_bytes(f"nupkg:{filename}".encode("utf-8"))
    (explorer / "ServiceBusLite.Explorer.Host.dll").write_bytes(b"host")
    (explorer / "wwwroot" / "_framework" / "blazor.web.js").write_bytes(b"blazor")
    return managed_dir


class ManagedConstantsTests(unittest.TestCase):
    def test_constants_match_private_rehearsal(self) -> None:
        self.assertEqual(managed.PACKAGE_KEYS, rehearsal.PACKAGE_KEYS)
        self.assertEqual(managed.PROJECTS, rehearsal.PROJECTS)
        self.assertEqual(managed.NATIVE_PROJECT, rehearsal.NATIVE_PROJECT)
        self.assertEqual(managed.EXPLORER_HOST_PROJECT, rehearsal.EXPLORER_HOST_PROJECT)
        self.assertEqual(
            managed.package_filenames(VERSION),
            {key: rehearsal.format_version(key, VERSION) for key in rehearsal.PACKAGE_KEYS},
        )
        self.assertEqual(managed.read_managed_version(rehearsal.ROOT), rehearsal.read_versions(rehearsal.ROOT)[0])


RELEASE_PROJECTS = (
    managed.PROJECTS["tool"],
    managed.PROJECTS["aspire"],
    managed.PROJECTS["testing"],
    managed.PROJECTS["mcp"],
    managed.PROJECTS["testcontainers"],
    managed.EXPLORER_HOST_PROJECT,
    managed.NATIVE_PROJECT,
)


class TestcontainersPayloadTests(unittest.TestCase):
    def test_requires_both_assemblies_and_xml_docs(self):
        with tempfile.TemporaryDirectory() as tmp:
            package = Path(tmp) / "package.nupkg"
            required = rehearsal.TESTCONTAINERS_REQUIRED_FILES
            for omitted in (None, *required):
                with zipfile.ZipFile(package, "w") as archive:
                    for name in required:
                        if name != omitted:
                            archive.writestr(name, b"fixture")
                if omitted is None:
                    managed.verify_testcontainers_payload(package)
                else:
                    with self.assertRaisesRegex(managed.ManagedError, "missing payload"):
                        managed.verify_testcontainers_payload(package)


class ManagedVersionTests(unittest.TestCase):
    def setUp(self) -> None:
        self._temp = tempfile.TemporaryDirectory()
        self.root = Path(self._temp.name)

    def tearDown(self) -> None:
        self._temp.cleanup()

    def make_repo(self, version: str = VERSION) -> Path:
        (self.root / "Directory.Build.props").write_text(
            "<Project><PropertyGroup>"
            f"<Version>{version}</Version>"
            "<PackageVersion>$(Version)</PackageVersion>"
            "</PropertyGroup></Project>",
            encoding="utf-8",
        )
        for rel in RELEASE_PROJECTS:
            path = self.root / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("<Project><PropertyGroup></PropertyGroup></Project>", encoding="utf-8")
        return self.root

    def test_reads_central_version_and_validates_expected_version(self) -> None:
        repo = self.make_repo()
        self.assertEqual(managed.read_managed_version(repo), VERSION)
        self.assertEqual(managed.read_managed_version(repo, VERSION), VERSION)
        with self.assertRaisesRegex(managed.ManagedError, "does not match"):
            managed.read_managed_version(repo, "9.9.9")

    def test_missing_or_invalid_central_version_fails(self) -> None:
        repo = self.make_repo()
        props = repo / "Directory.Build.props"
        props.unlink()
        with self.assertRaisesRegex(managed.ManagedError, "could not be read"):
            managed.read_managed_version(repo)

        for content in (
            "<Project><PropertyGroup></PropertyGroup></Project>",
            "<Project><PropertyGroup><Version>0.1.1</Version><Version>0.1.1</Version></PropertyGroup></Project>",
            "<Project><PropertyGroup><Version>0.1.1</Version><Version>0.1.2</Version></PropertyGroup></Project>",
            "<Project><PropertyGroup>",
        ):
            with self.subTest(content=content):
                props.write_text(content, encoding="utf-8")
                with self.assertRaises(managed.ManagedError):
                    managed.read_managed_version(repo)

        props.write_text(
            "<Project><PropertyGroup><Version>not-a-version</Version></PropertyGroup></Project>",
            encoding="utf-8",
        )
        with self.assertRaisesRegex(managed.ManagedError, "Invalid managed version"):
            managed.read_managed_version(repo)

    def test_rejects_version_or_package_version_overrides_in_release_projects(self) -> None:
        for rel in RELEASE_PROJECTS:
            for tag in ("Version", "PackageVersion"):
                with self.subTest(project=rel, tag=tag):
                    repo = self.make_repo()
                    (repo / rel).write_text(
                        f"<Project><PropertyGroup><{tag}>0.1.1</{tag}></PropertyGroup></Project>",
                        encoding="utf-8",
                    )
                    with self.assertRaisesRegex(
                        managed.ManagedError, f"must not declare {tag}"
                    ):
                        managed.read_managed_version(repo)
                    (repo / rel).write_text(
                        "<Project><PropertyGroup></PropertyGroup></Project>",
                        encoding="utf-8",
                    )


class ManagedValidationTests(unittest.TestCase):
    def setUp(self) -> None:
        self._temp = tempfile.TemporaryDirectory()
        self.root = Path(self._temp.name)

    def tearDown(self) -> None:
        self._temp.cleanup()

    def test_valid_managed_tree_accepted_and_copied(self) -> None:
        src = make_managed_tree(self.root)
        packages, explorer = managed.validate_managed_dir(src, VERSION)
        self.assertEqual(set(packages), set(managed.PACKAGE_KEYS))
        self.assertEqual(explorer, src / "explorer")

        staging = self.root / "staging"
        (staging / "artifacts").mkdir(parents=True)
        staged_packages, staged_explorer = managed.copy_managed_into_staging(src, staging, VERSION)
        for key, filename in managed.package_filenames(VERSION).items():
            dst = staging / "artifacts" / filename
            self.assertEqual(staged_packages[key], dst)
            self.assertEqual(dst.read_bytes(), (src / "feed" / filename).read_bytes())
        self.assertEqual(staged_explorer, staging / "publish-explorer-host")
        self.assertEqual(
            (staged_explorer / "ServiceBusLite.Explorer.Host.dll").read_bytes(),
            b"host",
        )
        self.assertEqual(
            (staged_explorer / "wwwroot" / "_framework" / "blazor.web.js").read_bytes(),
            b"blazor",
        )
        # Copies must be independent files (not hardlinks or symlinks).
        src_stat = os.lstat(src / "feed" / managed.package_filenames(VERSION)["tool"])
        dst_stat = os.lstat(staged_packages["tool"])
        self.assertNotEqual((src_stat.st_dev, src_stat.st_ino), (dst_stat.st_dev, dst_stat.st_ino))

    def test_rejects_missing_or_symlink_managed_root(self) -> None:
        with self.assertRaisesRegex(managed.ManagedError, "missing"):
            managed.validate_managed_dir(self.root / "absent", VERSION)

        real = make_managed_tree(self.root)
        link = self.root / "managed-link"
        link.symlink_to(real, target_is_directory=True)
        with self.assertRaisesRegex(managed.ManagedError, "symlink"):
            managed.validate_managed_dir(link, VERSION)

    def test_rejects_extra_top_level_entry(self) -> None:
        src = make_managed_tree(self.root)
        (src / "extra.txt").write_bytes(b"unexpected")
        with self.assertRaisesRegex(managed.ManagedError, "exactly"):
            managed.validate_managed_dir(src, VERSION)

    def test_rejects_wrong_extra_missing_or_empty_nupkg(self) -> None:
        tool_name = managed.package_filenames(VERSION)["tool"]

        src = make_managed_tree(self.root / "missing")
        (src / "feed" / tool_name).unlink()
        with self.assertRaisesRegex(managed.ManagedError, "exactly"):
            managed.validate_managed_dir(src, VERSION)

        src = make_managed_tree(self.root / "missing-mcp")
        (src / "feed" / managed.package_filenames(VERSION)["mcp"]).unlink()
        with self.assertRaisesRegex(managed.ManagedError, "exactly"):
            managed.validate_managed_dir(src, VERSION)

        src = make_managed_tree(self.root / "missing-testcontainers")
        (src / "feed" / managed.package_filenames(VERSION)["testcontainers"]).unlink()
        with self.assertRaisesRegex(managed.ManagedError, "exactly"):
            managed.validate_managed_dir(src, VERSION)

        src = make_managed_tree(self.root / "extra")
        (src / "feed" / "Extra.0.1.1.nupkg").write_bytes(b"extra")
        with self.assertRaisesRegex(managed.ManagedError, "exactly"):
            managed.validate_managed_dir(src, VERSION)

        src = make_managed_tree(self.root / "empty")
        (src / "feed" / tool_name).write_bytes(b"")
        with self.assertRaisesRegex(managed.ManagedError, "empty"):
            managed.validate_managed_dir(src, VERSION)

        src = make_managed_tree(self.root / "wrong-version")
        with self.assertRaisesRegex(managed.ManagedError, "exactly"):
            managed.validate_managed_dir(src, "0.9.9")

    def test_rejects_symlinks_and_empty_files_in_feed_or_explorer(self) -> None:
        src = make_managed_tree(self.root / "feed-symlink")
        tool_name = managed.package_filenames(VERSION)["tool"]
        outside = self.root / "outside.nupkg"
        outside.write_bytes(b"outside")
        (src / "feed" / tool_name).unlink()
        (src / "feed" / tool_name).symlink_to(outside)
        with self.assertRaisesRegex(managed.ManagedError, "symlink"):
            managed.validate_managed_dir(src, VERSION)

        src = make_managed_tree(self.root / "explorer-file-symlink")
        outside_file = self.root / "outside.dll"
        outside_file.write_bytes(b"outside")
        (src / "explorer" / "link.dll").symlink_to(outside_file)
        with self.assertRaisesRegex(managed.ManagedError, "symlink"):
            managed.validate_managed_dir(src, VERSION)

        src = make_managed_tree(self.root / "explorer-dir-symlink")
        outside_dir = self.root / "outside-dir"
        outside_dir.mkdir()
        (outside_dir / "a.txt").write_bytes(b"x")
        (src / "explorer" / "linked-dir").symlink_to(outside_dir, target_is_directory=True)
        with self.assertRaisesRegex(managed.ManagedError, "symlink"):
            managed.validate_managed_dir(src, VERSION)

        src = make_managed_tree(self.root / "explorer-empty-file")
        (src / "explorer" / "empty.txt").write_bytes(b"")
        with self.assertRaisesRegex(managed.ManagedError, "empty"):
            managed.validate_managed_dir(src, VERSION)

        src = make_managed_tree(self.root / "explorer-no-files")
        for path in list((src / "explorer").rglob("*")):
            if path.is_file():
                path.unlink()
        with self.assertRaisesRegex(managed.ManagedError, "no files"):
            managed.validate_managed_dir(src, VERSION)

    def test_copy_rejects_managed_inside_staging_or_existing_explorer_dst(self) -> None:
        staging = self.root / "staging"
        (staging / "artifacts").mkdir(parents=True)
        inside = make_managed_tree(staging)
        with self.assertRaisesRegex(managed.ManagedError, "inside the staging"):
            managed.copy_managed_into_staging(inside, staging, VERSION)

        src = make_managed_tree(self.root / "valid")
        (staging / "publish-explorer-host").mkdir()
        with self.assertRaisesRegex(managed.ManagedError, "already exists"):
            managed.copy_managed_into_staging(src, staging, VERSION)


class ManagedBuildCommandTests(unittest.TestCase):
    def test_build_managed_uses_release_flags_and_validates_output(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            output = root / "managed"
            work = root / "work"
            version = managed.read_managed_version(rehearsal.ROOT)
            commands: list[list[str]] = []

            def fake_run(cmd: list[str], cwd: Path, env: dict[str, str] | None) -> str:
                commands.append(cmd)
                self.assertEqual(cwd, rehearsal.ROOT.resolve())
                if cmd[1] == "pack":
                    feed = Path(cmd[cmd.index("-o") + 1])
                    project = cmd[2]
                    key = next(k for k, v in managed.PROJECTS.items() if v == project)
                    (feed / managed.package_filenames(version)[key]).write_bytes(b"nupkg")
                elif cmd[1] == "publish":
                    explorer = Path(cmd[cmd.index("-o") + 1])
                    (explorer / "ServiceBusLite.Explorer.Host.dll").write_bytes(b"host")
                return ""

            with mock.patch.object(managed, "verify_testcontainers_payload") as verify_testcontainers, \
                 mock.patch.object(managed.mcp_tool, "verify_mcp_package") as verify_mcp, \
                 mock.patch.object(managed.mcp_tool, "verify_broker_package_independent") as verify_broker:
                packages, _ = managed.build_managed(
                    rehearsal.ROOT,
                    output,
                    work,
                    version=version,
                    dotnet="/fake/dotnet",
                    run_fn=fake_run,
                )
            verify_testcontainers.assert_called_once_with(packages["testcontainers"])
            verify_mcp.assert_called_once_with(packages["mcp"], rehearsal.ROOT.resolve(), version)
            verify_broker.assert_called_once_with(packages["tool"], rehearsal.ROOT.resolve(), version)

            self.assertEqual(len(commands), 12)
            packs = [c for c in commands if c[1] == "pack"]
            publishes = [c for c in commands if c[1] == "publish"]
            self.assertEqual(len(packs), 5)
            self.assertEqual(len(publishes), 1)
            for pack_cmd in packs:
                self.assertIn("--no-restore", pack_cmd)
                self.assertIn("Release", pack_cmd)
                self.assertIn("-warnaserror", pack_cmd)
                self.assertIn("--disable-build-servers", pack_cmd)
                self.assertIn("-p:DebugType=None", pack_cmd)
                self.assertIn("-p:ContinuousIntegrationBuild=true", pack_cmd)
                if pack_cmd[2] in (managed.PROJECTS["aspire"], managed.PROJECTS["testing"]):
                    self.assertIn("-p:IncludeContentInPack=true", pack_cmd)
                else:
                    self.assertNotIn("-p:IncludeContentInPack=true", pack_cmd)
            publish_cmd = publishes[0]
            self.assertIn("--no-restore", publish_cmd)
            self.assertIn("Release", publish_cmd)
            self.assertIn("-warnaserror", publish_cmd)
            self.assertIn("--disable-build-servers", publish_cmd)
            self.assertIn("-p:UseAppHost=false", publish_cmd)
            self.assertIn("-p:IsTransformWebConfigDisabled=true", publish_cmd)
            self.assertIn("-p:DebugType=None", publish_cmd)
            self.assertIn("-p:ContinuousIntegrationBuild=true", publish_cmd)
            self.assertEqual(sorted(p.name for p in output.iterdir()), ["explorer", "feed"])

    def test_build_managed_rejects_existing_output_or_mismatched_version(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            output = root / "managed"
            output.mkdir()
            with self.assertRaisesRegex(managed.ManagedError, "already exists"):
                managed.build_managed(rehearsal.ROOT, output, root / "work", dotnet="/fake/dotnet")
            with self.assertRaisesRegex(managed.ManagedError, "does not match"):
                managed.build_managed(
                    rehearsal.ROOT,
                    root / "new-output",
                    root / "work",
                    version="9.9.9",
                    dotnet="/fake/dotnet",
                )

    def test_cli_validate_command(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            src = make_managed_tree(Path(tmp))
            with mock.patch("builtins.print"):
                self.assertEqual(managed.main(["validate", "--managed", str(src), "--version", VERSION]), 0)
            with mock.patch("sys.stderr"):
                self.assertEqual(managed.main(["validate", "--managed", str(src), "--version", "9.9.9"]), 1)


if __name__ == "__main__":
    unittest.main()
