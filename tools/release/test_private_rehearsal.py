#!/usr/bin/env python3
"""Targeted tests for the private release rehearsal approval-record checks."""

from __future__ import annotations

import importlib.util
import io
import json
import os
import shutil
import tarfile
import zipfile
from pathlib import Path
import tempfile
import unittest
from unittest import mock

MODULE_PATH = Path(__file__).with_name("private_rehearsal.py")
SPEC = importlib.util.spec_from_file_location("private_rehearsal", MODULE_PATH)
assert SPEC and SPEC.loader
rehearsal = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(rehearsal)


VERSION_SOURCE_CONSTANTS = (
    ("ServiceBusLite.Aspire.Hosting/ServiceBusLiteResourceBuilderExtensions.cs", "DefaultImageTag"),
    ("ServiceBusLite.Aspire.Hosting/ServiceBusLiteToolResourceBuilderExtensions.cs", "Version"),
    ("ServiceBusLite.Aspire.Hosting.Azure/AzureServiceBusLiteExtensions.cs", "DefaultTag"),
    ("ServiceBusLite.Testcontainers/ServiceBusLiteBuilder.cs", "DefaultImageTag"),
)
RELEASE_PROJECTS = (
    rehearsal.PROJECTS["tool"],
    rehearsal.PROJECTS["aspire"],
    rehearsal.PROJECTS["testing"],
    rehearsal.PROJECTS["mcp"],
    rehearsal.PROJECTS["testcontainers"],
    rehearsal.NATIVE_PROJECT,
    rehearsal.EXPLORER_HOST_PROJECT,
    "src/ServiceBusLite.Aspire.Hosting.Azure/ServiceBusLite.Aspire.Hosting.Azure.csproj",
    "src/ServiceBusLite.Aspire.Hosting.InProcess/ServiceBusLite.Aspire.Hosting.InProcess.csproj",
)


def make_version_repo(root: Path, version: str = "0.1.1", dockerfile_version: str | None = None) -> Path:
    (root / "Directory.Build.props").write_text(
        "<Project><PropertyGroup>"
        f"<Version>{version}</Version>"
        "<PackageVersion>$(Version)</PackageVersion>"
        "</PropertyGroup></Project>",
        encoding="utf-8",
    )
    for rel in RELEASE_PROJECTS:
        path = root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("<Project><PropertyGroup></PropertyGroup></Project>", encoding="utf-8")
    for source, constant in VERSION_SOURCE_CONSTANTS:
        path = root / "src" / source
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f'{"public" if source.startswith("ServiceBusLite.Testcontainers/") else "private"} const string {constant} = "{version}";\n', encoding="utf-8")
    image_version = dockerfile_version if dockerfile_version is not None else version
    (root / "Dockerfile").write_text(
        f'LABEL org.opencontainers.image.version="{image_version}"\n'
        f'LABEL org.opencontainers.image.source="{rehearsal.REPO_URL}"\n',
        encoding="utf-8",
    )
    return root


class DirectoryBuildVersionTests(unittest.TestCase):
    def test_reads_central_version_and_dockerfile_version(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = make_version_repo(Path(tmp), "0.1.1")
            self.assertEqual(
                rehearsal.read_versions(repo),
                ("0.1.1", "0.1.1", "0.1.1", "0.1.1", "0.1.1", "0.1.1"),
            )

        with tempfile.TemporaryDirectory() as tmp:
            repo = make_version_repo(Path(tmp), "0.1.1", dockerfile_version="0.1.0")
            self.assertEqual(
                rehearsal.read_versions(repo),
                ("0.1.1", "0.1.1", "0.1.1", "0.1.1", "0.1.1", "0.1.0"),
            )

    def test_missing_invalid_or_ambiguous_central_version_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = make_version_repo(Path(tmp))
            (repo / "Directory.Build.props").unlink()
            with self.assertRaisesRegex(rehearsal.CheckError, "could not be read"):
                rehearsal.read_versions(repo)

        for content, message in (
            ("<Project><PropertyGroup></PropertyGroup></Project>", "exactly one Version"),
            (
                "<Project><PropertyGroup><Version>0.1.1</Version><Version>0.1.1</Version></PropertyGroup></Project>",
                "exactly one Version",
            ),
            (
                "<Project><PropertyGroup><Version>0.1.1</Version><Version>0.1.2</Version></PropertyGroup></Project>",
                "exactly one Version",
            ),
            ("<Project><PropertyGroup>", "could not be read"),
            (
                "<Project><PropertyGroup><Version>not-a-version</Version></PropertyGroup></Project>",
                "Invalid version",
            ),
        ):
            with self.subTest(content=content), tempfile.TemporaryDirectory() as tmp:
                repo = make_version_repo(Path(tmp))
                (repo / "Directory.Build.props").write_text(content, encoding="utf-8")
                with self.assertRaisesRegex(rehearsal.CheckError, message):
                    rehearsal.read_versions(repo)

    def test_rejects_version_or_package_version_overrides_in_release_projects(self) -> None:
        for project in RELEASE_PROJECTS:
            for tag in ("Version", "PackageVersion"):
                with self.subTest(project=project, tag=tag), tempfile.TemporaryDirectory() as tmp:
                    repo = make_version_repo(Path(tmp))
                    (repo / project).write_text(
                        f"<Project><PropertyGroup><{tag}>0.1.1</{tag}></PropertyGroup></Project>",
                        encoding="utf-8",
                    )
                    with self.assertRaisesRegex(rehearsal.CheckError, f"must not declare {tag}"):
                        rehearsal.read_versions(repo)


class AspireVersionTests(unittest.TestCase):
    def test_defaults_must_follow_package_version(self):
        repo = rehearsal.ROOT
        version = rehearsal.read_versions(repo)[0]
        read = Path.read_text
        for name in ("ServiceBusLiteResourceBuilderExtensions.cs", "ServiceBusLiteToolResourceBuilderExtensions.cs",
                     "AzureServiceBusLiteExtensions.cs", "ServiceBusLiteBuilder.cs"):
            def changed(path, *args, **kwargs):
                text = read(path, *args, **kwargs)
                return text.replace(f'"{version}"', '"9.9.9"') if path.name == name else text
            with self.subTest(name=name), mock.patch.object(Path, "read_text", changed):
                with self.assertRaisesRegex(rehearsal.CheckError, "must match the tool version"):
                    rehearsal.read_versions(repo)


class LoginWorkflowTests(unittest.TestCase):
    def test_new_privileged_workflow_changes_require_review(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            workflows = repo / ".github/workflows"
            workflows.mkdir(parents=True)
            for name in ("artifact-retention.yml", "native-aot.yml", "integration.yml"):
                with self.subTest(name=name):
                    path = workflows / name
                    source = (rehearsal.ROOT / ".github/workflows" / name).read_text()
                    path.write_text(source)
                    self.assertEqual([], rehearsal.check_workflows(repo))
                    path.write_text(source + "\n# changed\n")
                    self.assertTrue(rehearsal.has_diagnostic(rehearsal.check_workflows(repo), "workflow-unreviewed"))
                    path.unlink()

    def test_actions_read_is_scoped_to_native_metrics(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            path = repo / ".github/workflows/native-aot.yml"
            path.parent.mkdir(parents=True)
            raw = (rehearsal.ROOT / ".github/workflows/native-aot.yml").read_text()
            path.write_text(raw)
            self.assertEqual([], rehearsal.check_workflows(repo))
            for changed in (raw.replace("actions: read", "actions: write"),
                            raw.replace("statuses: read", "statuses: write"),
                            raw.replace("  macos-route:", "  other:"),
                            raw.replace("  native-aot:", "  other:"),
                            raw.replace("permissions:\n  contents: read", "permissions: read-all")):
                path.write_text(changed)
                self.assertTrue(rehearsal.has_diagnostic(rehearsal.check_workflows(repo), "workflow-permission"))

    def test_only_reviewed_pages_workflow_can_deploy(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            path = repo / ".github/workflows/docs.yml"
            path.parent.mkdir(parents=True)
            raw = (rehearsal.ROOT / ".github/workflows/docs.yml").read_text()
            path.write_text(raw)
            self.assertEqual([], rehearsal.check_workflows(repo))
            path.write_text(raw.replace("pages: write", "packages: write"))
            self.assertTrue(rehearsal.has_diagnostic(rehearsal.check_workflows(repo), "workflow-unreviewed"))

    def test_registry_workflow_cannot_silently_gain_write_access(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            path = repo / ".github/workflows/registries.yml"
            path.parent.mkdir(parents=True)
            raw = (rehearsal.ROOT / ".github/workflows/registries.yml").read_text(encoding="utf-8")
            path.write_text(raw, encoding="utf-8")
            self.assertEqual([], rehearsal.check_workflows(repo))
            path.write_text(raw.replace("packages: read", "packages: write"), encoding="utf-8")
            self.assertTrue(rehearsal.has_diagnostic(rehearsal.check_workflows(repo), "workflow-unreviewed"))

    def test_only_reviewed_login_workflow_may_request_oidc(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            path = repo / ".github/workflows/nuget.yml"
            path.parent.mkdir(parents=True)
            raw = (rehearsal.ROOT / ".github/workflows/nuget.yml").read_text(encoding="utf-8")
            path.write_text(raw, encoding="utf-8")
            self.assertEqual([], rehearsal.check_workflows(repo))
            for changed in (raw.replace("workflow_dispatch:", "push:"),
                            raw.replace("environment: nuget", "environment: other"),
                            raw + "      - run: dotnet nuget push fake.nupkg\n"):
                path.write_text(changed, encoding="utf-8")
                self.assertTrue(rehearsal.has_diagnostic(rehearsal.check_workflows(repo), "workflow-unreviewed"))
            path.write_text(raw, encoding="utf-8")
            path.rename(path.with_name("other.yml"))
            self.assertTrue(rehearsal.has_diagnostic(rehearsal.check_workflows(repo), "workflow-permission"))

TRUSTED = "https://tracker.example/private-records/123"
TRUSTED_URLS = {
    "nuget-tool": TRUSTED,
    "nuget-aspire": f"{TRUSTED}/aspire",
    "nuget-testing": f"{TRUSTED}/testing",
    "nuget-mcp": f"{TRUSTED}/mcp",
    "nuget-testcontainers": f"{TRUSTED}/testcontainers",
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


VERSION = "0.1.0-preview.1"
COMMIT = "a" * 40
DEFAULT_REPOSITORY = object()


class PackageVerificationTests(unittest.TestCase):
    def setUp(self) -> None:
        self._temp = tempfile.TemporaryDirectory()
        self.root = Path(self._temp.name)
        self.repo = self.root / "repo"
        self.repo.mkdir()
        self.license_bytes = b"Apache License\nVersion 2.0\nfixture\n"
        self.notices_bytes = b"# Third-party notices\nfixture notices\n"
        (self.repo / "LICENSE").write_bytes(self.license_bytes)
        (self.repo / "THIRD-PARTY-NOTICES.md").write_bytes(self.notices_bytes)
        make_version_repo(self.repo, VERSION)
        readme = self.repo / rehearsal.mcp_tool.MCP_README
        readme.parent.mkdir(parents=True, exist_ok=True)
        readme.write_text("# Service Bus Lite\nPopulated package readme.\n")
        tc_readme = self.repo / "src/ServiceBusLite.Testcontainers/README.md"
        tc_readme.parent.mkdir(parents=True, exist_ok=True)
        tc_readme.write_text("# Service Bus Lite\nPopulated package readme.\n")
        self.assets = self.root / "project.assets.json"
        self.assets.write_text(
            json.dumps(
                {
                    "project": {"restore": {"packagesPath": str(self.root / "packages")}},
                    "libraries": {},
                }
            ),
            encoding="utf-8",
        )

    def tearDown(self) -> None:
        self._temp.cleanup()

    def base_files(self, artifact: str) -> dict[str, bytes | str]:
        files: dict[str, bytes | str] = {
            "README.md": "# Service Bus Lite\nPopulated package readme.\n",
            "LICENSE": self.license_bytes,
            "THIRD-PARTY-NOTICES.md": self.notices_bytes,
        }
        if artifact == "tool":
            files.update(
                {
                    "tools/net11.0/any/ServiceBusLite.Tool.dll": b"tool",
                    "tools/net11.0/any/ServiceBusLite.Tool.runtimeconfig.json": b"{}",
                    "tools/net11.0/any/ServiceBusLite.Native.dll": b"native",
                    "tools/net11.0/any/ServiceBusLite.Broker.dll": b"broker",
                    "tools/net11.0/any/ServiceBusLite.Management.dll": b"management",
                    "tools/net11.0/any/DotnetToolSettings.xml": b'<tool Name="servicebus-lite" />',
                }
            )
        elif artifact == "mcp":
            for name in rehearsal.mcp_tool.REQUIRED_MCP_FILES:
                files[name] = b"fixture"
            files["tools/net11.0/any/DotnetToolSettings.xml"] = (
                '<DotNetCliTool><Commands><Command Name="servicebus-lite-mcp" '
                'EntryPoint="ServiceBusLite.Mcp.dll" Runner="dotnet" /></Commands></DotNetCliTool>'
            )
        elif artifact == "testcontainers":
            for name in rehearsal.TESTCONTAINERS_REQUIRED_FILES:
                files[name] = b"fixture"
        elif artifact == "testing":
            for name in ("ServiceBusLite.Testing", "ServiceBusLite.Native",
                         "ServiceBusLite.Broker", "ServiceBusLite.Management"):
                files[f"lib/net11.0/{name}.dll"] = b"net11"
        else:
            files.update(
                {
                    f"lib/net10.0/{rehearsal.ASPIRE_ID}.dll": b"net10",
                    f"lib/net11.0/{rehearsal.ASPIRE_ID}.dll": b"net11",
                }
            )
        return files

    def write_package(
        self,
        *,
        artifact: str = "tool",
        files: dict[str, bytes | str] | None = None,
        license_xml: str | None = '<license type="expression">Apache-2.0</license>',
        repository_xml: object = DEFAULT_REPOSITORY,
        extra_metadata: str = "",
        duplicate: tuple[str, bytes | str] | None = None,
        filename: str | None = None,
    ) -> Path:
        package_id = rehearsal.ARTIFACTS[artifact]["id"]
        if repository_xml is DEFAULT_REPOSITORY:
            repository_xml = (
                f'<repository type="git" url="{rehearsal.REPO_URL}" commit="{COMMIT}" />'
            )
        package_types = (
            "<packageTypes><packageType name=\"DotnetTool\" /></packageTypes>"
            if artifact in ("tool", "mcp")
            else ""
        )
        metadata = [
            f"<id>{package_id}</id>",
            f"<version>{VERSION}</version>",
            "<authors>fixture</authors>",
            "<readme>README.md</readme>",
            "<description>fixture</description>",
        ]
        if license_xml is not None:
            metadata.append(license_xml)
        if repository_xml is not None:
            metadata.append(repository_xml)
        metadata.append(package_types)
        if artifact == "testcontainers" and not extra_metadata:
            extra_metadata = ('<dependencies>' + ''.join(
                f'<group targetFramework="{framework}"><dependency id="Testcontainers" version="4.17.0" /></group>'
                for framework in ("net10.0", "net11.0")) + '</dependencies>')
        metadata.append(extra_metadata)
        nuspec = (
            '<?xml version="1.0" encoding="utf-8"?>'
            '<package xmlns="http://schemas.microsoft.com/packaging/2013/05/nuspec.xsd">'
            "<metadata>"
            + "".join(metadata)
            + "</metadata></package>"
        )
        package_path = self.root / (
            filename or f"{package_id}.{VERSION}.nupkg"
        )
        with zipfile.ZipFile(package_path, "w", zipfile.ZIP_DEFLATED) as archive:
            archive.writestr(f"{package_id}.nuspec", nuspec)
            for name, content in (files if files is not None else self.base_files(artifact)).items():
                archive.writestr(name, content)
            if duplicate is not None:
                archive.writestr(duplicate[0], duplicate[1])
        return package_path

    def inspect(self, package: Path, artifact: str = "tool") -> list[str]:
        _inventory, diagnostics = rehearsal.inspect_package(
            package, artifact, VERSION, self.assets, COMMIT, self.repo
        )
        return diagnostics

    def test_testcontainers_requires_payload_dependencies_and_matching_readme(self):
        artifact = "testcontainers"
        self.assertEqual([], self.inspect(self.write_package(artifact=artifact), artifact))
        for missing in rehearsal.TESTCONTAINERS_REQUIRED_FILES:
            files = self.base_files(artifact)
            del files[missing]
            with self.subTest(missing=missing):
                self.assertTrue(rehearsal.has_diagnostic(self.inspect(self.write_package(artifact=artifact, files=files), artifact), "package-incomplete"))
        for dependencies in (
            '<dependencies><group targetFramework="net10.0"><dependency id="xunit" /></group><group targetFramework="net11.0"><dependency id="Testcontainers" /></group></dependencies>',
            '<dependencies><group targetFramework="net10.0" /><group targetFramework="net11.0"><dependency id="Testcontainers" /></group></dependencies>',
            '<dependencies><group targetFramework="net10.0"><dependency id="Testcontainers" /></group></dependencies>',
        ):
            with self.subTest(dependencies=dependencies):
                self.assertTrue(rehearsal.has_diagnostic(self.inspect(self.write_package(artifact=artifact, extra_metadata=dependencies), artifact), "package-invalid"))
        files = self.base_files(artifact)
        files["README.md"] = "different"
        self.assertTrue(rehearsal.has_diagnostic(self.inspect(self.write_package(artifact=artifact, files=files), artifact), "package-invalid"))

    def test_testing_package_needs_embedded_native_host(self):
        files = self.base_files("testing")
        del files["lib/net11.0/ServiceBusLite.Native.dll"]
        package = self.write_package(artifact="testing", files=files)
        self.assertTrue(rehearsal.has_diagnostic(self.inspect(package, "testing"), "package-incomplete"))

    def test_mcp_verifier_rejects_invalid_settings_and_broker_payload(self):
        for name, content in (
            ("tools/net11.0/any/DotnetToolSettings.xml", "<Commands />"),
            ("tools/net11.0/any/ServiceBusLite.Broker.dll", b"broker"),
            ("README.md", b"not the source readme"),
        ):
            with self.subTest(name=name):
                files = self.base_files("mcp")
                files[name] = content
                diagnostics = self.inspect(self.write_package(artifact="mcp", files=files), "mcp")
                self.assertTrue(rehearsal.has_diagnostic(diagnostics, "package-invalid"), diagnostics)

    def test_tool_package_needs_native_broker_assemblies(self):
        for missing in (
            "tools/net11.0/any/ServiceBusLite.Tool.dll",
            "tools/net11.0/any/ServiceBusLite.Native.dll",
            "tools/net11.0/any/ServiceBusLite.Broker.dll",
            "tools/net11.0/any/ServiceBusLite.Management.dll",
            "tools/net11.0/any/DotnetToolSettings.xml",
        ):
            with self.subTest(missing=missing):
                files = self.base_files("tool")
                del files[missing]
                package = self.write_package(files=files)
                self.assertTrue(
                    rehearsal.has_diagnostic(self.inspect(package, "tool"), "package-incomplete"),
                    self.inspect(package, "tool"),
                )

    def test_packages_reject_legacy_broker_and_explorer_payloads(self):
        for artifact in ("tool", "testing"):
            for name, content in (
                ("lib/net11.0/ServiceBusLite.dll", b"legacy"),
                ("tools/net11.0/any/Amqp.Net.dll", b"legacy"),
                ("lib/net11.0/ServiceBusLite.Explorer.dll", b"explorer"),
                ("tools/net11.0/any/wwwroot/_content/ServiceBusLite.Explorer/json-editor.js", b"{}"),
            ):
                with self.subTest(artifact=artifact, name=name):
                    files = self.base_files(artifact)
                    files[name] = content
                    diagnostics = self.inspect(self.write_package(artifact=artifact, files=files), artifact)
                    self.assertTrue(
                        rehearsal.has_diagnostic(diagnostics, "legacy-package-payload")
                        or rehearsal.has_diagnostic(diagnostics, "unexpected-package-payload"),
                        diagnostics,
                    )

    def test_legacy_license_url_does_not_authorise_different_text(self):
        name = "System.Security.Cryptography.ProtectedData/4.5.0"
        folder = self.root / "packages" / name.lower()
        folder.mkdir(parents=True)
        (folder / "system.security.cryptography.protecteddata.nuspec").write_text(
            "<package><metadata><licenseUrl>https://github.com/dotnet/corefx/blob/master/LICENSE.TXT"
            "</licenseUrl></metadata></package>")
        (folder / "LICENSE.TXT").write_text("unreviewed licence")
        data = json.loads(self.assets.read_text())
        data["libraries"][name] = {"type": "package", "path": name.lower()}
        self.assets.write_text(json.dumps(data))
        self.assertFalse(rehearsal.dependency_inventory(self.assets)[0]["resolved"])

    def test_valid_package_accepted_for_each_artifact(self) -> None:
        for artifact in rehearsal.PACKAGE_KEYS:
            with self.subTest(artifact=artifact):
                package = self.write_package(artifact=artifact)
                inventory, diagnostics = rehearsal.inspect_package(
                    package, artifact, VERSION, self.assets, COMMIT, self.repo
                )
                self.assertEqual(diagnostics, [])
                self.assertEqual(
                    inventory["package"]["metadata"]["license"],
                    {"type": "expression", "value": "Apache-2.0"},
                )
                self.assertEqual(
                    inventory["package"]["metadata"]["repository"],
                    {
                        "type": "git",
                        "url": rehearsal.REPO_URL,
                        "commit": COMMIT,
                    },
                )

    def test_package_license_must_be_exact_apache_spdx_expression(self) -> None:
        cases = {
            "missing": None,
            "url-only": None,
            "file": '<license type="file">LICENSE</license>',
            "wrong": '<license type="expression">MIT</license>',
            "compound": '<license type="expression">Apache-2.0 OR MIT</license>',
            "with-exception": '<license type="expression">Apache-2.0 WITH LLVM-exception</license>',
            "lowercase": '<license type="expression">apache-2.0</license>',
        }
        for name, license_xml in cases.items():
            with self.subTest(case=name):
                extra = (
                    "<licenseUrl>https://www.apache.org/licenses/LICENSE-2.0</licenseUrl>"
                    if name == "url-only"
                    else ""
                )
                package = self.write_package(license_xml=license_xml, extra_metadata=extra)
                diagnostics = self.inspect(package)
                self.assertTrue(rehearsal.has_diagnostic(diagnostics, "license-mismatch"), diagnostics)

    def test_package_requires_root_readme_license_and_notices(self) -> None:
        for required in rehearsal.PACKAGE_REQUIRED_ROOT_FILES:
            with self.subTest(missing=required):
                files = self.base_files("tool")
                del files[required]
                files[f"nested/{required}"] = b"nested copy is not at root\n"
                diagnostics = self.inspect(self.write_package(files=files))
                self.assertTrue(rehearsal.has_diagnostic(diagnostics, "package-incomplete"), diagnostics)

    def test_package_readme_must_be_populated_utf8(self) -> None:
        for name, content in {
            "empty": b"",
            "whitespace": b" \n\t\r\n",
            "invalid-utf8": b"\xff\xfe",
        }.items():
            with self.subTest(case=name):
                files = self.base_files("tool")
                files["README.md"] = content
                diagnostics = self.inspect(self.write_package(files=files))
                self.assertTrue(rehearsal.has_diagnostic(diagnostics, "package-incomplete"), diagnostics)

    def test_package_license_and_notices_content_must_match_repository(self) -> None:
        for name in rehearsal.NOTICE_CONTENT_FILES:
            with self.subTest(changed=name):
                files = self.base_files("tool")
                files[name] = b"changed content\n"
                diagnostics = self.inspect(self.write_package(files=files))
                self.assertTrue(rehearsal.has_diagnostic(diagnostics, "notice-mismatch"), diagnostics)

    def test_package_missing_repository_notice_source_fails_closed(self) -> None:
        (self.repo / "LICENSE").unlink()
        diagnostics = self.inspect(self.write_package())
        self.assertTrue(rehearsal.has_diagnostic(diagnostics, "notice-mismatch"), diagnostics)

    def test_package_duplicate_root_file_fails_closed(self) -> None:
        package = self.write_package(duplicate=("LICENSE", self.license_bytes))
        diagnostics = self.inspect(package)
        self.assertTrue(rehearsal.has_diagnostic(diagnostics, "package-invalid"), diagnostics)

    def test_package_repository_metadata_must_be_exact(self) -> None:
        cases = {
            "missing": None,
            "wrong-type": f'<repository type="svn" url="{rehearsal.REPO_URL}" commit="{COMMIT}" />',
            "wrong-url": f'<repository type="git" url="https://example.invalid/repo" commit="{COMMIT}" />',
            "trailing-slash": f'<repository type="git" url="{rehearsal.REPO_URL}/" commit="{COMMIT}" />',
            "dot-git": f'<repository type="git" url="{rehearsal.REPO_URL}.git" commit="{COMMIT}" />',
            "missing-type": f'<repository url="{rehearsal.REPO_URL}" commit="{COMMIT}" />',
            "missing-url": f'<repository type="git" commit="{COMMIT}" />',
        }
        for name, repository_xml in cases.items():
            with self.subTest(case=name):
                package = self.write_package(repository_xml=repository_xml)
                diagnostics = self.inspect(package)
                self.assertTrue(
                    rehearsal.has_diagnostic(diagnostics, "provenance-mismatch"),
                    diagnostics,
                )
                if name == "missing":
                    self.assertTrue(rehearsal.has_diagnostic(diagnostics, "commit-mismatch"), diagnostics)

    def test_package_repository_commit_must_match_candidate(self) -> None:
        other = "b" * 40
        package = self.write_package(
            repository_xml=f'<repository type="git" url="{rehearsal.REPO_URL}" commit="{other}" />'
        )
        diagnostics = self.inspect(package)
        self.assertTrue(rehearsal.has_diagnostic(diagnostics, "commit-mismatch"), diagnostics)


class ImageVerificationTests(unittest.TestCase):
    def setUp(self) -> None:
        self._temp = tempfile.TemporaryDirectory()
        self.root = Path(self._temp.name)
        self.repo = self.root / "repo"
        self.repo.mkdir()
        self.license_bytes = b"Apache License\nVersion 2.0\nfixture\n"
        self.notices_bytes = b"# Third-party notices\nfixture notices\n"
        (self.repo / "LICENSE").write_bytes(self.license_bytes)
        (self.repo / "THIRD-PARTY-NOTICES.md").write_bytes(self.notices_bytes)

    def tearDown(self) -> None:
        self._temp.cleanup()

    def make_layer(self, entries: list[tuple]) -> bytes:
        buffer = io.BytesIO()
        with tarfile.open(fileobj=buffer, mode="w") as layer:
            for entry in entries:
                name, content = entry[0], entry[1]
                info = tarfile.TarInfo(name)
                if name.rstrip("/") == "data":
                    info.mode = 0o755
                    info.uid = 1654
                    info.gid = 1654
                elif name.endswith("ServiceBusLite.Native") or name.endswith("libe_sqlite3.so"):
                    info.mode = 0o755
                else:
                    info.mode = 0o644
                if len(entry) == 2:
                    data = content.encode("utf-8") if isinstance(content, str) else content
                    info.size = len(data)
                    layer.addfile(info, io.BytesIO(data))
                    continue
                kind = entry[1]
                target = entry[2]
                if kind == "symlink":
                    info.type = tarfile.SYMTYPE
                    info.linkname = target
                elif kind == "dir":
                    info.type = tarfile.DIRTYPE
                elif kind == "file":
                    data = content.encode("utf-8") if isinstance(content, str) else content
                    info.size = len(data)
                    layer.addfile(info, io.BytesIO(data))
                    continue
                else:
                    raise AssertionError(f"unknown kind {kind}")
                layer.addfile(info)
        return buffer.getvalue()

    def write_image(
        self,
        layers: list[bytes],
        *,
        labels: dict[str, str] | None = None,
        entrypoint: list[str] | None = None,
        user: str = "1654",
        working_dir: str = "/app",
        exposed_ports: dict[str, object] | None = None,
        filename: str = "servicebus-lite-0.1.0-preview.1.oci.tar",
    ) -> Path:
        if labels is None:
            labels = {
                "org.opencontainers.image.version": VERSION,
                "org.opencontainers.image.source": rehearsal.REPO_URL,
                rehearsal.OCI_LICENSE_LABEL: "Apache-2.0",
            }
        if entrypoint is None:
            entrypoint = ["/app/ServiceBusLite.Native"]
        if exposed_ports is None:
            exposed_ports = {"5672/tcp": {}, "5300/tcp": {}}
        layer_names = [f"layer-{index}.tar" for index in range(len(layers))]
        config = {
            "architecture": "amd64",
            "os": "linux",
            "config": {
                "Labels": labels,
                "User": user,
                "WorkingDir": working_dir,
                "Entrypoint": entrypoint,
                "ExposedPorts": exposed_ports,
            },
            "rootfs": {"type": "layers", "diff_ids": [f"sha256:{'0' * 64}" for _ in layers]},
        }
        manifest = [{"Config": "config.json", "RepoTags": ["fixture:local"], "Layers": layer_names}]
        path = self.root / filename
        with tarfile.open(path, "w") as outer:
            for name, data in [
                ("manifest.json", json.dumps(manifest).encode("utf-8")),
                ("config.json", json.dumps(config).encode("utf-8")),
                *[(layer_name, raw) for layer_name, raw in zip(layer_names, layers)],
            ]:
                info = tarfile.TarInfo(name)
                info.size = len(data)
                outer.addfile(info, io.BytesIO(data))
        return path

    def app_layer(self, **overrides: bytes | str | None) -> bytes:
        files: dict[str, bytes | str | None] = {
            "app/LICENSE": self.license_bytes,
            "app/THIRD-PARTY-NOTICES.md": self.notices_bytes,
            "app/ServiceBusLite.Native": b"native",
            "app/libe_sqlite3.so": b"sqlite",
        }
        files.update(overrides)
        entries = []
        for name, content in files.items():
            if content is None:
                continue
            entries.append((name, content))
        entries.append(("data", "dir", ""))
        return self.make_layer(entries)

    def base_layer(self) -> bytes:
        return self.make_layer(
            [
                ("usr/share/doc/dotnet/LICENSE", self.license_bytes),
                ("LICENSE", self.license_bytes),
                ("usr/share/doc/dotnet/NOTICE", self.notices_bytes),
            ]
        )

    def inspect(self, path: Path) -> tuple[dict, list[str]]:
        return rehearsal.inspect_image(path, VERSION, self.repo)

    def test_valid_image_accepted_and_base_license_not_used_as_app_notice(self) -> None:
        path = self.write_image([self.base_layer(), self.app_layer()])
        inventory, diagnostics = self.inspect(path)
        self.assertEqual(diagnostics, [])
        self.assertEqual(
            inventory["image"]["appNoticePaths"],
            ["app/LICENSE", "app/THIRD-PARTY-NOTICES.md"],
        )
        self.assertEqual(
            set(inventory["image"]["appNoticeFiles"]),
            {"app/LICENSE", "app/THIRD-PARTY-NOTICES.md"},
        )

    def test_base_layers_alone_do_not_satisfy_app_license_notices(self) -> None:
        base = self.make_layer(
            [
                ("LICENSE", self.license_bytes),
                ("usr/share/doc/dotnet/LICENSE", self.license_bytes),
                ("usr/share/doc/dotnet/THIRD-PARTY-NOTICES.md", self.notices_bytes),
            ]
        )
        path = self.write_image([base, self.make_layer([("app/ServiceBusLite.dll", b"app")])])
        _inventory, diagnostics = self.inspect(path)
        self.assertEqual(
            sum(1 for line in diagnostics if line.startswith("[missing-notice]")),
            2,
            diagnostics,
        )

    def test_image_requires_both_root_app_notice_files(self) -> None:
        for name in ("app/LICENSE", "app/THIRD-PARTY-NOTICES.md"):
            with self.subTest(missing=name):
                path = self.write_image([self.base_layer(), self.app_layer(**{name: None})])
                _inventory, diagnostics = self.inspect(path)
                self.assertTrue(rehearsal.has_diagnostic(diagnostics, "missing-notice"), diagnostics)

    def test_image_notice_content_must_match_repository(self) -> None:
        for name in ("app/LICENSE", "app/THIRD-PARTY-NOTICES.md"):
            with self.subTest(changed=name):
                path = self.write_image(
                    [self.base_layer(), self.app_layer(**{name: b"changed\n"})]
                )
                _inventory, diagnostics = self.inspect(path)
                self.assertTrue(rehearsal.has_diagnostic(diagnostics, "notice-mismatch"), diagnostics)

    def test_image_requires_exact_licenses_label(self) -> None:
        labels = {
            "org.opencontainers.image.version": VERSION,
            "org.opencontainers.image.source": rehearsal.REPO_URL,
        }
        cases = {
            "missing": {},
            "wrong": {rehearsal.OCI_LICENSE_LABEL: "MIT"},
            "compound": {rehearsal.OCI_LICENSE_LABEL: "Apache-2.0 OR MIT"},
            "lowercase": {rehearsal.OCI_LICENSE_LABEL: "apache-2.0"},
        }
        for name, extra in cases.items():
            with self.subTest(case=name):
                path = self.write_image(
                    [self.base_layer(), self.app_layer()],
                    labels={**labels, **extra},
                )
                _inventory, diagnostics = self.inspect(path)
                self.assertTrue(
                    rehearsal.has_diagnostic(diagnostics, "license-mismatch"), diagnostics
                )

    def test_upper_layer_shadows_base_app_license(self) -> None:
        base = self.make_layer(
            [
                ("app/LICENSE", b"base wrong license\n"),
                ("app/THIRD-PARTY-NOTICES.md", b"base wrong notices\n"),
            ]
        )
        path = self.write_image([base, self.app_layer()])
        _inventory, diagnostics = self.inspect(path)
        self.assertEqual(diagnostics, [])

    def test_whiteout_removes_lower_app_license(self) -> None:
        base = self.app_layer()
        top = self.make_layer([("app/.wh.LICENSE", b"")])
        path = self.write_image([base, top])
        inventory, diagnostics = self.inspect(path)
        self.assertEqual(inventory["image"]["appNoticePaths"], ["app/THIRD-PARTY-NOTICES.md"])
        self.assertTrue(rehearsal.has_diagnostic(diagnostics, "missing-notice"), diagnostics)
        self.assertFalse(rehearsal.has_diagnostic(diagnostics, "notice-mismatch"), diagnostics)

    def test_opaque_whiteout_applies_to_lower_layers_not_same_layer_entries(self) -> None:
        base = self.app_layer()
        # The whiteout marker appears after replacement entries in the same layer;
        # it must only remove lower-layer entries.
        top = self.make_layer(
            [
                ("app/LICENSE", self.license_bytes),
                ("app/THIRD-PARTY-NOTICES.md", self.notices_bytes),
                ("app/ServiceBusLite.Native", b"native"),
                ("app/libe_sqlite3.so", b"sqlite"),
                ("app/.wh..wh..opq", b""),
            ]
        )
        path = self.write_image([base, top])
        _inventory, diagnostics = self.inspect(path)
        self.assertEqual(diagnostics, [])

        hidden_top = self.make_layer([("app/.wh..wh..opq", b""), ("app/ServiceBusLite.dll", b"new")])
        path = self.write_image([base, hidden_top], filename="hidden.oci.tar")
        inventory, diagnostics = self.inspect(path)
        self.assertEqual(inventory["image"]["appNoticePaths"], [])
        self.assertEqual(
            sum(1 for line in diagnostics if line.startswith("[missing-notice]")),
            2,
            diagnostics,
        )

    def test_symlink_at_required_app_notice_path_fails_closed(self) -> None:
        top = self.make_layer(
            [
                ("app/LICENSE", "symlink", "/usr/share/doc/dotnet/LICENSE"),
                ("app/THIRD-PARTY-NOTICES.md", self.notices_bytes),
            ]
        )
        path = self.write_image([self.base_layer(), top])
        inventory, diagnostics = self.inspect(path)
        self.assertEqual(inventory["image"]["appNoticePaths"], ["app/THIRD-PARTY-NOTICES.md"])
        self.assertTrue(rehearsal.has_diagnostic(diagnostics, "missing-notice"), diagnostics)

    def test_base_license_cannot_mask_missing_app_notice_after_whiteout(self) -> None:
        base = self.make_layer(
            [
                ("app/LICENSE", self.license_bytes),
                ("app/THIRD-PARTY-NOTICES.md", self.notices_bytes),
                ("usr/share/doc/dotnet/LICENSE", self.license_bytes),
            ]
        )
        top = self.make_layer([("app/.wh.THIRD-PARTY-NOTICES.md", b"")])
        path = self.write_image([base, top])
        inventory, diagnostics = self.inspect(path)
        self.assertEqual(inventory["image"]["appNoticePaths"], ["app/LICENSE"])
        self.assertTrue(rehearsal.has_diagnostic(diagnostics, "missing-notice"), diagnostics)

    def test_managed_or_legacy_image_layout_is_rejected(self) -> None:
        for name, path in {
            "dotnet entrypoint": self.write_image(
                [self.base_layer(), self.app_layer()],
                entrypoint=["dotnet", "ServiceBusLite.dll"],
                filename="managed.oci.tar",
            ),
            "managed entrypoint with nested path": self.write_image(
                [self.base_layer(), self.app_layer()],
                entrypoint=["/app/ServiceBusLite.Native", "extra"],
                filename="nested-entrypoint.oci.tar",
            ),
            "managed app payload": self.write_image(
                [self.base_layer(), self.app_layer(**{"app/ServiceBusLite.dll": b"legacy"})],
                filename="managed-app.oci.tar",
            ),
        }.items():
            with self.subTest(case=name):
                _inventory, diagnostics = self.inspect(path)
                self.assertTrue(
                    rehearsal.has_diagnostic(diagnostics, "image-layout")
                    or rehearsal.has_diagnostic(diagnostics, "forbidden-image-payload"),
                    diagnostics,
                )

    def test_native_image_rejects_extra_or_missing_app_and_data_entries(self) -> None:
        for name, path in {
            "extra app file": self.write_image(
                [self.base_layer(), self.app_layer(**{"app/extra.json": b"{}"})],
                filename="extra-app.oci.tar",
            ),
            "missing native executable": self.write_image(
                [self.base_layer(), self.app_layer(**{"app/ServiceBusLite.Native": None})],
                filename="missing-native.oci.tar",
            ),
            "missing sqlite": self.write_image(
                [self.base_layer(), self.app_layer(**{"app/libe_sqlite3.so": None})],
                filename="missing-sqlite.oci.tar",
            ),
        }.items():
            with self.subTest(case=name):
                _inventory, diagnostics = self.inspect(path)
                self.assertTrue(rehearsal.has_diagnostic(diagnostics, "image-layout"), diagnostics)

    def test_native_image_rejects_shell_dotnet_and_managed_runtime_payloads(self) -> None:
        for name, entry in {
            "sh": ("bin/sh", b"#!/bin/sh\n"),
            "dotnet binary": ("usr/bin/dotnet", b"binary"),
            "dotnet shared runtime": ("usr/share/dotnet/shared/Microsoft.NETCore.App/11.0.1/System.Runtime.dll", b"dll"),
            "managed assembly": ("usr/lib/app/ServiceBusLite.Native.dll", b"dll"),
            "runtime config": ("usr/lib/app/ServiceBusLite.runtimeconfig.json", b"{}"),
            "debug symbols": ("app/ServiceBusLite.Native.dbg", b"dbg"),
        }.items():
            with self.subTest(case=name):
                path = self.write_image([self.base_layer(), self.app_layer(), self.make_layer([entry])])
                _inventory, diagnostics = self.inspect(path)
                self.assertTrue(rehearsal.has_diagnostic(diagnostics, "forbidden-image-payload"), diagnostics)

    def test_native_image_requires_uid_ports_workdir_and_data_directory(self) -> None:
        cases = {
            "root user": self.write_image(
                [self.base_layer(), self.app_layer()], user="0", filename="root.oci.tar"),
            "wrong working directory": self.write_image(
                [self.base_layer(), self.app_layer()], working_dir="/", filename="workdir.oci.tar"),
            "missing port": self.write_image(
                [self.base_layer(), self.app_layer()], exposed_ports={"5672/tcp": {}}, filename="port.oci.tar"),
            "data is not a directory": self.write_image(
                [self.base_layer(), self.make_layer([
                    ("app/LICENSE", self.license_bytes),
                    ("app/THIRD-PARTY-NOTICES.md", self.notices_bytes),
                    ("app/ServiceBusLite.Native", b"native"),
                    ("app/libe_sqlite3.so", b"sqlite"),
                    ("data", b"not a directory"),
                ])], filename="baddata.oci.tar"),
        }
        for name, path in cases.items():
            with self.subTest(case=name):
                _inventory, diagnostics = self.inspect(path)
                self.assertTrue(rehearsal.has_diagnostic(diagnostics, "image-layout"), diagnostics)


class ExplorerHostPublishTests(unittest.TestCase):
    def setUp(self) -> None:
        self._temp = tempfile.TemporaryDirectory()
        self.root = Path(self._temp.name)
        self.repo = self.root / "repo"
        self.bundle = self.repo / "src" / "ServiceBusLite.Explorer" / "wwwroot" / "json-editor.js"
        self.bundle.parent.mkdir(parents=True)
        self.bundle.write_bytes(b"/* offline editor bundle */\n")

    def tearDown(self) -> None:
        self._temp.cleanup()

    def write_publish(self, extra: dict[str, bytes] | None = None, remove: str | None = None) -> Path:
        publish = self.root / "publish"
        if publish.exists():
            shutil.rmtree(publish)
        files = {
            "ServiceBusLite.Explorer.Host.dll": b"host",
            "ServiceBusLite.Explorer.Host.runtimeconfig.json": b"{}",
            "ServiceBusLite.Explorer.Host.deps.json": b"{}",
            "ServiceBusLite.Explorer.dll": b"explorer",
            "ServiceBusLite.Management.dll": b"management",
            "wwwroot/_framework/blazor.web.js": b"blazor-web",
            "wwwroot/_framework/blazor.server.js": b"blazor-server",
            "wwwroot/_content/ServiceBusLite.Explorer/json-editor.js": self.bundle.read_bytes(),
        }
        files.update(extra or {})
        if remove is not None:
            del files[remove]
        for name, content in files.items():
            path = publish / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content)
        return publish

    def inspect(self, publish: Path) -> tuple[dict, list[str]]:
        return rehearsal.inspect_explorer_host_publish(publish, self.repo)

    def test_valid_explorer_host_publish_is_accepted(self) -> None:
        inventory, diagnostics = self.inspect(self.write_publish())
        self.assertEqual(diagnostics, [])
        self.assertTrue(inventory["entries"])

    def test_explorer_host_requires_offline_assets_and_rejects_broker_payload(self) -> None:
        for missing in (
            "wwwroot/_framework/blazor.web.js",
            "wwwroot/_content/ServiceBusLite.Explorer/json-editor.js",
            "ServiceBusLite.Explorer.Host.dll",
        ):
            with self.subTest(missing=missing):
                _inv, diagnostics = self.inspect(self.write_publish(remove=missing))
                self.assertTrue(
                    rehearsal.has_diagnostic(diagnostics, "explorer-host-incomplete"), diagnostics
                )
        for name, content in (
            ("ServiceBusLite.Native.dll", b"native"),
            ("ServiceBusLite.Broker.dll", b"broker"),
            ("Microsoft.Azure.Amqp.dll", b"amqp"),
            ("Amqp.Net.dll", b"legacy"),
            ("ServiceBusLite.Explorer.Host.pdb", b"pdb"),
            ("secrets.json", b"{}"),
        ):
            with self.subTest(name=name):
                _inv, diagnostics = self.inspect(self.write_publish(extra={name: content}))
                self.assertTrue(
                    rehearsal.has_diagnostic(diagnostics, "explorer-host-boundary")
                    or rehearsal.has_diagnostic(diagnostics, "explorer-host-invalid"),
                    diagnostics,
                )

    def test_explorer_host_bundle_must_match_source(self) -> None:
        publish = self.write_publish()
        published = publish / "wwwroot/_content/ServiceBusLite.Explorer/json-editor.js"
        published.write_bytes(b"changed")
        _inv, diagnostics = self.inspect(publish)
        self.assertTrue(rehearsal.has_diagnostic(diagnostics, "explorer-host-invalid"), diagnostics)


class ManagedReusePrepareTests(unittest.TestCase):
    def setUp(self) -> None:
        self._temp = tempfile.TemporaryDirectory()
        self.root = Path(self._temp.name)
        self.repo = rehearsal.ROOT
        self.version = rehearsal.read_versions(self.repo)[0]
        self.commit = "c" * 40
        self.tree = "d" * 40
        self.nuget_source = self.root / "nuget-source"
        self.nuget_source.mkdir()

    def tearDown(self) -> None:
        self._temp.cleanup()

    def make_managed_dir(self) -> Path:
        managed_dir = self.root / "managed"
        feed = managed_dir / "feed"
        explorer = managed_dir / "explorer"
        feed.mkdir(parents=True)
        explorer.mkdir(parents=True)
        for key in rehearsal.PACKAGE_KEYS:
            (feed / rehearsal.format_version(key, self.version)).write_bytes(f"pkg-{key}".encode("utf-8"))
        (explorer / "ServiceBusLite.Explorer.Host.dll").write_bytes(b"host")
        return managed_dir

    def _run_prepare(self, staging: Path, managed_dir: Path | None) -> list[list[str]]:
        commands: list[list[str]] = []

        def fake_run(cmd: list[str], cwd: Path, env: dict[str, str] | None = None) -> str:
            commands.append(cmd)
            if cmd[1:2] == ["--version"]:
                return "11.0.101"
            if cmd[1:2] == ["restore"]:
                artifacts = Path(cmd[cmd.index("--artifacts-path") + 1])
                project = Path(cmd[2]).stem
                assets_path = artifacts / "obj" / project / "project.assets.json"
                assets_path.parent.mkdir(parents=True, exist_ok=True)
                assets_path.write_text(
                    json.dumps(
                        {
                            "project": {"restore": {"packagesPath": str(staging / "packages")}},
                            "libraries": {},
                        }
                    ),
                    encoding="utf-8",
                )
            elif cmd[1:2] == ["pack"]:
                feed = Path(cmd[cmd.index("-o") + 1])
                project = cmd[2]
                key = next(k for k, v in rehearsal.PROJECTS.items() if v == project)
                (feed / rehearsal.format_version(key, self.version)).write_bytes(f"rebuilt-{key}".encode("utf-8"))
            elif cmd[1:2] == ["publish"]:
                explorer = Path(cmd[cmd.index("-o") + 1])
                explorer.mkdir(parents=True, exist_ok=True)
                (explorer / "ServiceBusLite.Explorer.Host.dll").write_bytes(b"rebuilt-host")
            elif cmd[1:2] == ["save"]:
                oci_tar = Path(cmd[cmd.index("--output") + 1])
                oci_tar.write_bytes(b"oci-tar")
            return ""

        def fake_inspect_package(path: Path, key: str, version: str, assets: Path, commit: str, repo: Path):
            return (
                {
                    "format": "servicebus-lite-artifact-inventory/v1",
                    "artifact": {
                        "id": rehearsal.ARTIFACTS[key]["id"],
                        "kind": rehearsal.ARTIFACTS[key]["kind"],
                        "destination": rehearsal.ARTIFACTS[key]["destination"],
                        "version": version,
                        "filename": path.name,
                        "size": path.stat().st_size,
                        "sha256": rehearsal.sha256_file(path),
                    },
                    "package": {
                        "metadata": {
                            "id": rehearsal.ARTIFACTS[key]["id"],
                            "version": version,
                            "license": {"type": "expression", "value": "Apache-2.0"},
                        },
                        "entries": [{"path": name} for name in rehearsal.PACKAGE_REQUIRED_ROOT_FILES],
                        "noticePaths": list(rehearsal.NOTICE_CONTENT_FILES),
                    },
                    "dependencies": [],
                },
                [],
            )

        def fake_inspect_image(path: Path, version: str, repo: Path):
            return (
                {
                    "format": "servicebus-lite-artifact-inventory/v1",
                    "artifact": {
                        "id": rehearsal.ARTIFACTS["oci"]["id"],
                        "kind": rehearsal.ARTIFACTS["oci"]["kind"],
                        "destination": rehearsal.ARTIFACTS["oci"]["destination"],
                        "version": version,
                        "filename": path.name,
                        "size": path.stat().st_size,
                        "sha256": rehearsal.sha256_file(path),
                    },
                    "image": {
                        "format": "docker-save",
                        "os": "linux",
                        "architecture": "amd64",
                        "labels": {
                            rehearsal.OCI_LICENSE_LABEL: "Apache-2.0",
                            rehearsal.OCI_REVISION_LABEL: self.commit,
                        },
                        "appNoticePaths": ["app/LICENSE", "app/THIRD-PARTY-NOTICES.md"],
                        "appNoticeFiles": {
                            "app/LICENSE": {},
                            "app/THIRD-PARTY-NOTICES.md": {},
                        },
                    },
                },
                [],
            )

        env = {"SBL_OFFLINE_NUGET_SOURCE": str(self.nuget_source)}
        with (
            mock.patch.dict(os.environ, env, clear=False),
            mock.patch.object(rehearsal, "configure_network_isolation"),
            mock.patch.object(rehearsal, "repo_state", return_value=(self.commit, self.tree, True)),
            mock.patch.object(rehearsal, "run", side_effect=fake_run),
            mock.patch.object(rehearsal.shutil, "which", side_effect=lambda name: f"/fake/{name}"),
            mock.patch.object(rehearsal, "inspect_explorer_host_publish", return_value=({"entries": [{"path": "ServiceBusLite.Explorer.Host.dll"}]}, [])),
            mock.patch.object(rehearsal, "inspect_package", side_effect=fake_inspect_package),
            mock.patch.object(rehearsal, "inspect_image", side_effect=fake_inspect_image),
        ):
            rehearsal.prepare(staging, self.repo, expected_commit=self.commit, managed=managed_dir)
        return commands

    def test_prepare_with_managed_skips_pack_and_publish_and_keeps_checks(self) -> None:
        managed_dir = self.make_managed_dir()
        staging = self.root / "staging-managed"
        commands = self._run_prepare(staging, managed_dir)

        verbs = [cmd[1] for cmd in commands if cmd[0] == "/fake/dotnet"]
        self.assertEqual(verbs.count("restore"), 7)
        self.assertEqual(verbs.count("pack"), 0)
        self.assertEqual(verbs.count("publish"), 0)
        self.assertTrue(any(cmd[0] == "/fake/docker" and cmd[1] == "build" and "--pull=false" in cmd for cmd in commands))
        notice_cmds = [cmd for cmd in commands if len(cmd) > 1 and cmd[1].endswith("generate_notices.py")]
        self.assertEqual(len(notice_cmds), 1)
        self.assertIn("--check", notice_cmds[0])
        self.assertIn("--explorer-publish", notice_cmds[0])
        self.assertIn(str(staging / "publish-explorer-host"), notice_cmds[0])
        self.assertIn("--explorer-assets", notice_cmds[0])
        self.assertIn("--tool-assets", notice_cmds[0])
        self.assertIn(str(staging / "build-tool" / "obj" / "ServiceBusLite.Tool" / "project.assets.json"), notice_cmds[0])
        self.assertIn("--mcp-assets", notice_cmds[0])
        self.assertIn(str(staging / "build-mcp" / "obj" / "ServiceBusLite.Mcp" / "project.assets.json"), notice_cmds[0])
        self.assertEqual(
            (staging / "artifacts" / rehearsal.format_version("tool", self.version)).read_bytes(),
            b"pkg-tool",
        )
        self.assertEqual(
            (staging / "publish-explorer-host" / "ServiceBusLite.Explorer.Host.dll").read_bytes(),
            b"host",
        )
        provenance = json.loads((staging / "provenance.json").read_text(encoding="utf-8"))
        self.assertEqual(provenance["build"]["managedArtifacts"], "prebuilt")
        self.assertEqual(set(provenance["artifacts"]), set(rehearsal.ARTIFACTS))
        self.assertTrue((staging / "notices" / f"{rehearsal.MCP_ID}.NOTICE.txt").is_file())
        self.assertNotIn(str(managed_dir), json.dumps(provenance))

    def test_prepare_without_managed_keeps_local_build_default(self) -> None:
        staging = self.root / "staging-local"
        commands = self._run_prepare(staging, None)

        verbs = [cmd[1] for cmd in commands if cmd[0] == "/fake/dotnet"]
        self.assertEqual(verbs.count("restore"), 7)
        self.assertEqual(verbs.count("pack"), 5)
        self.assertEqual(verbs.count("publish"), 1)
        self.assertEqual(
            (staging / "artifacts" / rehearsal.format_version("tool", self.version)).read_bytes(),
            b"rebuilt-tool",
        )
        self.assertEqual(
            (staging / "publish-explorer-host" / "ServiceBusLite.Explorer.Host.dll").read_bytes(),
            b"rebuilt-host",
        )
        provenance = json.loads((staging / "provenance.json").read_text(encoding="utf-8"))
        self.assertNotIn("managedArtifacts", provenance["build"])

    def test_prepare_with_invalid_managed_fails_before_creating_staging(self) -> None:
        staging = self.root / "staging-bad"
        with (
            mock.patch.object(rehearsal, "configure_network_isolation"),
            mock.patch.object(rehearsal, "repo_state", return_value=(self.commit, self.tree, True)),
        ):
            with self.assertRaisesRegex(rehearsal.CheckError, "invalid-managed"):
                rehearsal.prepare(staging, self.repo, expected_commit=self.commit, managed=self.root / "missing")
        self.assertFalse(staging.exists())

    def test_prepare_rejects_managed_feed_missing_testcontainers(self):
        managed_dir = self.make_managed_dir()
        (managed_dir / "feed" / rehearsal.format_version("testcontainers", self.version)).unlink()
        staging = self.root / "staging-missing-testcontainers"
        with (mock.patch.object(rehearsal, "configure_network_isolation"),
              mock.patch.object(rehearsal, "repo_state", return_value=(self.commit, self.tree, True))):
            with self.assertRaisesRegex(rehearsal.CheckError, "invalid-managed"):
                rehearsal.prepare(staging, self.repo, expected_commit=self.commit, managed=managed_dir)
        self.assertFalse(staging.exists())

    def test_prepare_rejects_managed_feed_missing_mcp(self) -> None:
        managed = self.make_managed_dir()
        (managed / "feed" / rehearsal.format_version("mcp", self.version)).unlink()
        staging = self.root / "staging-missing-mcp"
        with (
            mock.patch.object(rehearsal, "configure_network_isolation"),
            mock.patch.object(rehearsal, "repo_state", return_value=(self.commit, self.tree, True)),
        ):
            with self.assertRaisesRegex(rehearsal.CheckError, "invalid-managed"):
                rehearsal.prepare(staging, self.repo, expected_commit=self.commit, managed=managed)
        self.assertFalse(staging.exists())

    def test_cli_prepare_passes_managed_flag(self) -> None:
        with mock.patch.object(rehearsal, "prepare") as mocked:
            code = rehearsal.main(
                ["--repo", str(self.repo), "prepare", "--staging", "/tmp/x", "--managed", "/tmp/m", "--multi", "/tmp/i"]
            )
        self.assertEqual(code, 0)
        mocked.assert_called_once_with(Path("/tmp/x"), self.repo, None, Path("/tmp/m"), Path("/tmp/i"))


if __name__ == "__main__":
    unittest.main()
