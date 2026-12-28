from __future__ import annotations

import io
import subprocess
import tempfile
import unittest
from unittest.mock import patch
import warnings
import zipfile
from pathlib import Path

import ci_inputs as ci
import downloads
import multiarch
import private_rehearsal as release


class GitHubCliTests(unittest.TestCase):
    def test_metadata_and_zip_use_gh_defaults(self):
        env = {"GH_TOKEN": "test-token"}
        data = b"PK\x03\x04\x00\xff\r\n"
        responses = iter([b'{"total_count": 1}', data])

        def run(args, **options):
            self.assertEqual(args[:4], ["gh", "api", "--hostname", "github.com"])
            self.assertEqual(len(args), 5)  # No custom Accept header on the redirect endpoint.
            self.assertEqual(options["env"]["GH_TOKEN"], env["GH_TOKEN"])
            self.assertTrue(options["check"])
            options["stdout"].write(next(responses))

        with tempfile.TemporaryDirectory() as tmp, patch.object(ci.subprocess, "run", side_effect=run) as cli:
            self.assertEqual(ci.api_json("actions/runs", env=env), {"total_count": 1})
            archive = Path(tmp) / "artifact.zip"
            ci.api_download("actions/artifacts/123/zip", archive, env=env)
            self.assertEqual(cli.call_args.args[0][-1], "repos/tombiddulph/servicebus-lite/actions/artifacts/123/zip")
            self.assertEqual(archive.read_bytes(), data)
            with self.assertRaises(FileExistsError):
                ci.api_download("actions/artifacts/123/zip", archive, env=env)

    def test_errors_keep_http_status_without_private_cli_output(self):
        failure = subprocess.CalledProcessError(1, ["gh"], stderr=b"private diagnostic (HTTP 415)")
        with patch.object(ci.subprocess, "run", side_effect=failure):
            with self.assertRaisesRegex(ci.CheckError, "HTTP 415") as caught:
                ci.api_json("actions/runs", env={"GH_TOKEN": "test-token"})
        self.assertNotIn("private diagnostic", str(caught.exception))


class CiInputsTests(unittest.TestCase):
    def setUp(self) -> None:
        self.work = tempfile.TemporaryDirectory()
        self.addCleanup(self.work.cleanup)
        self.temp = Path(self.work.name)
        self.output = self.temp / "output"
        self.output.mkdir()
        self.version = ci.resolve_version()
        self.commit = release.git(release.ROOT, "rev-parse", "HEAD")
        self.rids = tuple(downloads.release_rids(self.version))
        self.env = {
            "GH_TOKEN": "test-token",
            "GITHUB_SHA": self.commit,
            "GITHUB_REPOSITORY_ID": str(ci.REPO_ID),
            "GITHUB_REPOSITORY": f"{ci.OWNER}/{ci.REPO}",
            "GITHUB_REF": "refs/heads/main",
            "GITHUB_EVENT_NAME": "workflow_dispatch",
        }
        self.api: dict[str, dict] = {}
        self.download_bytes: dict[int, bytes] = {}
        self.calls: list[tuple[str, str]] = []
        self.test_run_id = 101
        self.native_run_id = 202
        self.managed_artifact_id = 1001
        self.native_artifact_ids: dict[str, int] = {}
        self.managed_zip = self.make_managed_zip()
        self.native_zips = {
            rid: self.make_native_artifact_zip(rid) for rid in self.rids
        }
        self.build_fixture()
        api_patch = patch.object(ci, "api_json", side_effect=self._api_json)
        download_patch = patch.object(ci, "api_download", side_effect=self._api_download)
        self.addCleanup(api_patch.stop)
        self.addCleanup(download_patch.stop)
        api_patch.start()
        download_patch.start()

    # ------------------------------------------------------------------ fixtures
    def _api_json(self, path: str, *, env: dict[str, str]) -> dict:
        self.calls.append(("json", path))
        if path not in self.api:
            raise AssertionError(f"Unexpected API path: {path}")
        return self.api[path]

    def _api_download(self, path: str, destination: Path, *, env: dict[str, str]) -> None:
        self.calls.append(("download", path))
        prefix = "actions/artifacts/"
        if not path.startswith(prefix) or not path.endswith("/zip"):
            raise AssertionError(f"Unexpected download path: {path}")
        artifact_id = int(path[len(prefix) : -4])
        destination.write_bytes(self.download_bytes[artifact_id])

    def zip_bytes(self, entries: list[tuple[str, bytes]] | dict[str, bytes], *, attr: int = 0o100644 << 16) -> bytes:
        buffer = io.BytesIO()
        items = entries.items() if isinstance(entries, dict) else entries
        with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
            for name, data in items:
                info = zipfile.ZipInfo(name, date_time=(2024, 1, 1, 0, 0, 0))
                info.create_system = 3
                info.external_attr = attr
                info.compress_type = zipfile.ZIP_DEFLATED
                archive.writestr(info, data)
        return buffer.getvalue()

    def nupkg_bytes(
        self,
        key: str,
        *,
        version: str | None = None,
        commit: str | None = None,
        license_xml: str = '<license type="expression">Apache-2.0</license>',
        repository_commit: str | None = None,
        root_license: bytes | None = None,
        extra: dict[str, bytes] | None = None,
    ) -> bytes:
        version = version or self.version
        commit = commit or self.commit
        repository_commit = repository_commit or commit
        package_id = release.ARTIFACTS[key]["id"]
        package_types = (
            '<packageTypes><packageType name="DotnetTool" /></packageTypes>'
            if key in ("tool", "mcp")
            else ""
        )
        nuspec = (
            '<?xml version="1.0" encoding="utf-8"?>'
            '<package xmlns="http://schemas.microsoft.com/packaging/2013/05/nuspec.xsd">'
            "<metadata>"
            f"<id>{package_id}</id>"
            f"<version>{version}</version>"
            "<authors>fixture</authors>"
            "<readme>README.md</readme>"
            "<description>fixture</description>"
            f"{license_xml}"
            f'<repository type="git" url="{release.REPO_URL}" commit="{repository_commit}" />'
            f"{package_types}"
            + (('<dependencies>' + ''.join(
                f'<group targetFramework="{framework}"><dependency id="Testcontainers" version="4.17.0" /></group>'
                for framework in ("net10.0", "net11.0")) + '</dependencies>') if key == "testcontainers" else '')
            + "</metadata></package>"
        )
        files: dict[str, bytes] = {
            "README.md": b"# Service Bus Lite\nFixture package.\n",
            "LICENSE": root_license if root_license is not None else (release.ROOT / "LICENSE").read_bytes(),
            "THIRD-PARTY-NOTICES.md": (release.ROOT / "THIRD-PARTY-NOTICES.md").read_bytes(),
        }
        if key == "tool":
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
        elif key == "mcp":
            files["tools/net11.0/any/ServiceBusLite.Mcp.dll"] = b"mcp"
        elif key == "testcontainers":
            files.update({name: b"fixture" for name in release.TESTCONTAINERS_REQUIRED_FILES})
            files["README.md"] = (release.ROOT / "src/ServiceBusLite.Testcontainers/README.md").read_bytes()
        elif key == "aspire":
            files.update(
                {
                    f"lib/net10.0/{release.ASPIRE_ID}.dll": b"net10",
                    f"lib/net11.0/{release.ASPIRE_ID}.dll": b"net11",
                }
            )
        else:
            for name in (
                "ServiceBusLite.Testing",
                "ServiceBusLite.Native",
                "ServiceBusLite.Broker",
                "ServiceBusLite.Management",
            ):
                files[f"lib/net11.0/{name}.dll"] = b"net11"
        if extra:
            files.update(extra)
        entries = {f"{package_id}.nuspec": nuspec.encode("utf-8"), **files}
        return self.zip_bytes(entries)

    def explorer_files(self) -> dict[str, bytes]:
        files: dict[str, bytes] = {}
        for name in release.EXPLORER_HOST_REQUIRED_FILES:
            if name.endswith("json-editor.js"):
                files[name] = (
                    release.ROOT / "src/ServiceBusLite.Explorer/wwwroot/json-editor.js"
                ).read_bytes()
            else:
                files[name] = f"fixture {name}\n".encode("utf-8")
        return files

    def make_managed_zip(
        self,
        *,
        missing_feed: str | None = None,
        empty_feed: str | None = None,
        extra_zip_entry: tuple[str, bytes] | None = None,
        extra_entries: dict[str, bytes] | None = None,
        explorer_overrides: dict[str, bytes] | None = None,
        include_explorer: bool = True,
        nupkg_overrides: dict[str, bytes] | None = None,
        package_kwargs: dict[str, object] | None = None,
    ) -> bytes:
        entries: dict[str, bytes] = {}
        for key in release.PACKAGE_KEYS:
            name = release.format_version(key, self.version)
            if name == missing_feed:
                continue
            if nupkg_overrides and name in nupkg_overrides:
                data = nupkg_overrides[name]
            else:
                data = self.nupkg_bytes(key, **(package_kwargs or {}))
            if name == empty_feed:
                data = b""
            entries[f"feed/{name}"] = data
        if include_explorer:
            explorer = self.explorer_files()
            if explorer_overrides:
                explorer.update(explorer_overrides)
            for name, data in explorer.items():
                entries[f"explorer/{name}"] = data
        if extra_zip_entry:
            entries[extra_zip_entry[0]] = extra_zip_entry[1]
        if extra_entries:
            entries.update(extra_entries)
        return self.zip_bytes(entries)

    def native_tar_bytes(
        self,
        rid: str,
        *,
        version: str | None = None,
        extra: tuple[str, bytes] | None = None,
        readme: bytes | None = None,
        broker: bytes = b"broker-fixture",
        sqlite: bytes = b"sqlite-fixture",
    ) -> bytes:
        version = version or self.version
        windows = rid.startswith("win-")
        broker_name = "ServiceBusLite.Native.exe" if windows else "ServiceBusLite.Native"
        sqlite_name = {
            "win": "e_sqlite3.dll",
            "linux": "libe_sqlite3.so",
            "osx": "libe_sqlite3.dylib",
        }[rid.split("-")[0]]
        files = {
            "LICENSE": (release.ROOT / "LICENSE").read_bytes(),
            "THIRD-PARTY-NOTICES.md": (release.ROOT / "THIRD-PARTY-NOTICES.md").read_bytes(),
            "README.txt": readme
            if readme is not None
            else f"Service Bus Lite {version} ({rid})\n".encode("utf-8"),
            broker_name: broker,
            sqlite_name: sqlite,
        }
        if extra:
            files[extra[0]] = extra[1]
        if windows:
            return self.zip_bytes(files)
        import tarfile

        buffer = io.BytesIO()
        with tarfile.open(fileobj=buffer, mode="w:gz") as archive:
            for name, data in files.items():
                info = tarfile.TarInfo(name)
                info.size = len(data)
                info.mode = 0o755 if name == broker_name else 0o644
                archive.addfile(info, io.BytesIO(data))
        return buffer.getvalue()

    def make_native_artifact_zip(
        self,
        rid: str,
        *,
        archive: bytes | None = None,
        include_sidecar: bool = False,
        sidecar_override: str | None = None,
        nested: bool = False,
        extra: tuple[str, bytes] | None = None,
        filename_version: str | None = None,
    ) -> bytes:
        name = downloads.native_name(filename_version or self.version, rid)
        if archive is None:
            archive = self.native_tar_bytes(rid)
        sidecar = (
            sidecar_override
            if sidecar_override is not None
            else f"{release.sha256_bytes(archive)}  {name}\n"
        )
        prefix = "sub/" if nested else ""
        entries = {prefix + name: archive}
        if include_sidecar:
            entries[prefix + name + ".sha256"] = sidecar.encode("utf-8")
        if extra:
            entries[extra[0]] = extra[1]
        return self.zip_bytes(entries)

    def artifact_metadata(
        self,
        artifact_id: int,
        name: str,
        data: bytes,
        run_id: int,
        *,
        expired: bool = False,
    ) -> dict:
        return {
            "id": artifact_id,
            "name": name,
            "size_in_bytes": len(data),
            "expired": expired,
            "digest": "sha256:" + release.sha256_bytes(data),
            "archive_download_url": f"{ci.API_ROOT}actions/artifacts/{artifact_id}/zip",
            "workflow_run": {
                "id": run_id,
                "repository_id": ci.REPO_ID,
                "head_repository_id": ci.REPO_ID,
                "head_branch": "main",
                "head_sha": self.commit,
            },
        }

    def make_run(self, run_id: int, workflow: str) -> dict:
        return {
            "id": run_id,
            "path": ci.WORKFLOW_PATHS[workflow],
            "event": "push",
            "head_branch": "main",
            "head_sha": self.commit,
            "head_repository": {"id": ci.REPO_ID},
            "repository": {"id": ci.REPO_ID},
            "run_attempt": 1,
            "status": "completed",
            "conclusion": "success",
        }

    def make_jobs(self, run_id: int, names: tuple[str, ...] | list[str]) -> list[dict]:
        return [
            {
                "id": run_id * 100 + index,
                "name": name,
                "run_id": run_id,
                "run_attempt": 1,
                "head_sha": self.commit,
                "status": "completed",
                "conclusion": "success",
            }
            for index, name in enumerate(names)
        ]

    def runs_query_path(self, workflow: str) -> str:
        return (
            f"actions/workflows/{workflow}/runs"
            f"?branch=main&head_sha={self.commit}&event=push&per_page=100"
        )

    def jobs_path(self, run_id: int) -> str:
        return f"actions/runs/{run_id}/jobs?filter=latest&per_page=100"

    def artifacts_path(self, run_id: int) -> str:
        return f"actions/runs/{run_id}/artifacts?per_page=100"

    def build_fixture(
        self,
        *,
        native_rids: tuple[str, ...] | None = None,
        managed_zip: bytes | None = None,
        native_zips: dict[str, bytes] | None = None,
        test_jobs: tuple[str, ...] | list[str] = ci.TEST_JOBS,
        native_jobs: list[str] | None = None,
    ) -> None:
        self.api.clear()
        self.download_bytes.clear()
        self.native_artifact_ids = {}
        managed_zip = self.managed_zip if managed_zip is None else managed_zip
        native_rids = self.rids if native_rids is None else native_rids
        native_zips = self.native_zips if native_zips is None else native_zips
        test_run = self.make_run(self.test_run_id, "test.yml")
        native_run = self.make_run(self.native_run_id, "native-aot.yml")
        self.api[self.runs_query_path("test.yml")] = {"workflow_runs": [test_run], "total_count": 1}
        self.api[self.runs_query_path("native-aot.yml")] = {
            "workflow_runs": [native_run],
            "total_count": 1,
        }
        self.api[self.jobs_path(self.test_run_id)] = {
            "jobs": self.make_jobs(self.test_run_id, test_jobs),
            "total_count": len(test_jobs),
        }
        if native_jobs is not None:
            native_job_names = native_jobs
        else:
            native_job_names = [f"Native AOT ({rid})" for rid in native_rids]
            if "osx-arm64" in native_rids:
                native_job_names.append(ci.HYBRID_MACOS_JOB)
        self.api[self.jobs_path(self.native_run_id)] = {
            "jobs": self.make_jobs(self.native_run_id, native_job_names),
            "total_count": len(native_job_names),
        }
        managed_artifact = self.artifact_metadata(
            self.managed_artifact_id, "managed", managed_zip, self.test_run_id
        )
        self.api[self.artifacts_path(self.test_run_id)] = {
            "artifacts": [managed_artifact],
            "total_count": 1,
        }
        self.download_bytes[self.managed_artifact_id] = managed_zip
        native_artifacts = []
        for index, rid in enumerate(native_rids):
            artifact_id = 3000 + index
            self.native_artifact_ids[rid] = artifact_id
            data = native_zips[rid]
            native_artifacts.append(
                self.artifact_metadata(
                    artifact_id, f"native-{rid}", data, self.native_run_id
                )
            )
            self.download_bytes[artifact_id] = data
        self.api[self.artifacts_path(self.native_run_id)] = {
            "artifacts": native_artifacts,
            "total_count": len(native_artifacts),
        }

    def set_managed_zip(self, data: bytes) -> None:
        self.managed_zip = data
        artifact = self.api[self.artifacts_path(self.test_run_id)]["artifacts"][0]
        artifact["digest"] = "sha256:" + release.sha256_bytes(data)
        artifact["size_in_bytes"] = len(data)
        self.download_bytes[self.managed_artifact_id] = data

    def set_native_zip(self, rid: str, data: bytes) -> None:
        self.native_zips[rid] = data
        artifact_id = self.native_artifact_ids[rid]
        artifact = next(
            item
            for item in self.api[self.artifacts_path(self.native_run_id)]["artifacts"]
            if item["name"] == f"native-{rid}"
        )
        artifact["digest"] = "sha256:" + release.sha256_bytes(data)
        artifact["size_in_bytes"] = len(data)
        self.download_bytes[artifact_id] = data

    def run_prepare(self, output: Path | None = None, **kwargs):
        return ci.prepare_inputs(output or self.output, env=self.env, **kwargs)

    # ------------------------------------------------------------------ positives
    def test_all_inputs_are_staged_for_existing_release_helpers(self):
        prepared = self.run_prepare()
        self.assertEqual(set(prepared), {"managed", "native"})
        managed = self.output / "managed"
        self.assertEqual(
            {p.name for p in (managed / "feed").iterdir()},
            {release.format_version(key, self.version) for key in release.PACKAGE_KEYS},
        )
        self.assertEqual(
            {p.relative_to(managed / "explorer").as_posix()
             for p in (managed / "explorer").rglob("*") if p.is_file()},
            set(release.EXPLORER_HOST_REQUIRED_FILES),
        )
        native = self.output / "native"
        self.assertEqual(
            {p.name for p in native.iterdir()},
            {f"candidate-{rid}" for rid in self.rids},
        )
        self.assertEqual(len(self.rids), 5)
        assets = self.temp / "assets"
        assets.mkdir()
        for rid in self.rids:
            candidate = native / f"candidate-{rid}"
            expected_name = downloads.native_name(self.version, rid)
            self.assertEqual(
                {p.name for p in candidate.iterdir()},
                {expected_name, expected_name + ".sha256"},
            )
            downloads.collect_native(candidate, assets, self.version, rid)
            self.assertTrue((assets / expected_name).is_file())
            self.assertEqual(
                (candidate / (expected_name + ".sha256")).read_text(),
                f"{release.sha256_file(candidate / expected_name)}  {expected_name}\n",
            )
        linux = multiarch.resolve_candidate_tarballs(native, self.version)
        self.assertEqual(set(linux), {"amd64", "arm64"})
        self.assertEqual(
            linux["amd64"].name, downloads.native_name(self.version, "linux-x64")
        )
        self.assertEqual(
            linux["arm64"].name, downloads.native_name(self.version, "linux-arm64")
        )
        self.assertEqual(
            [p.name for p in self.output.iterdir() if p.name.startswith(".")], []
        )

    def test_main_cli_accepts_existing_output_directory(self):
        self.assertEqual(
            ci.main(["--output", str(self.output)], env=self.env),
            0,
        )
        self.assertTrue((self.output / "managed/feed").is_dir())
        self.assertTrue((self.output / "native").is_dir())

    def test_managed_only_does_not_require_native_workflow(self):
        self.build_fixture(native_rids=(), native_zips={}, native_jobs=[])
        self.api.pop(self.runs_query_path("native-aot.yml"))
        prepared = self.run_prepare(managed_only=True)
        self.assertEqual(set(prepared), {"managed"})
        self.assertTrue((self.output / "managed/feed").is_dir())
        self.assertFalse((self.output / "native").exists())
        self.assertFalse(
            any(path.startswith("actions/workflows/native-aot.yml")
                or "/runs/202/" in path for _, path in self.calls)
        )

    def test_linux_only_stages_only_linux_candidates(self):
        linux_rids = tuple(rid for rid in self.rids if rid.startswith("linux-"))
        self.build_fixture(native_rids=linux_rids)
        prepared = self.run_prepare(linux_only=True)
        self.assertEqual(set(prepared), {"managed", "native"})
        self.assertEqual(
            {p.name for p in (self.output / "native").iterdir()},
            {f"candidate-{rid}" for rid in linux_rids},
        )
        self.assertEqual(
            multiarch.resolve_candidate_tarballs(self.output / "native", self.version).keys(),
            {"amd64", "arm64"},
        )

    # ------------------------------------------------------------------ context/version
    def test_context_guards_reject_pull_request_and_untrusted_environment(self):
        for event in ("pull_request", "pull_request_target", "issues", ""):
            with self.subTest(event=event), self.assertRaises(ci.CheckError):
                ci.check_context({**self.env, "GITHUB_EVENT_NAME": event})
        for change in (
            {"GITHUB_REF": "refs/pull/12/merge"},
            {"GITHUB_REF": "refs/heads/feature"},
            {"GITHUB_HEAD_REF": "feature"},
            {"GITHUB_BASE_REF": "main"},
            {"GITHUB_REPOSITORY_ID": "1"},
            {"GITHUB_REPOSITORY": "fork/servicebus-lite"},
            {"GITHUB_SHA": "a" * 39},
            {"GITHUB_SHA": "A" * 40},
            {"GH_TOKEN": ""},
            {"GH_TOKEN": " token"},
        ):
            with self.subTest(change=change), self.assertRaises(ci.CheckError):
                ci.check_context({**self.env, **change})
        self.assertEqual(ci.check_context(self.env), self.commit)
        self.assertEqual(
            ci.check_context({**self.env, "GITHUB_EVENT_NAME": "push"}), self.commit
        )
        with patch.object(ci, "api_json", side_effect=AssertionError("must not call API")):
            with self.assertRaises(ci.CheckError):
                ci.prepare_inputs(
                    self.output, env={**self.env, "GITHUB_EVENT_NAME": "pull_request"}
                )

    def test_version_resolution_rejects_mismatches_and_non_public_versions(self):
        with patch.object(release, "read_versions", return_value=("0.1.1",) * 5 + ("0.1.0",)):
            self.assertRaises(ci.CheckError, ci.resolve_version)
        with patch.object(release, "read_versions", return_value=("1.0.0",) * 6):
            self.assertRaises(ci.CheckError, ci.resolve_version)
        with patch.object(release, "read_versions", return_value=("0.2.0-preview.1",) * 6):
            self.assertEqual(ci.resolve_version(), "0.2.0-preview.1")

    def test_existing_output_subdirectories_are_rejected_before_api_calls(self):
        for target in ("managed", "native"):
            for managed_only in (False, True):
                with self.subTest(target=target, managed_only=managed_only):
                    output = self.temp / f"blocked-{target}-{managed_only}"
                    output.mkdir()
                    (output / target).mkdir()
                    self.calls.clear()
                    with self.assertRaises(ci.CheckError):
                        self.run_prepare(output, managed_only=managed_only)
                    self.assertEqual(self.calls, [])

    # ------------------------------------------------------------------ run/jobs provenance
    def test_managed_retry_is_bound_to_the_successful_pack_job(self):
        run = self.api[self.runs_query_path("test.yml")]["workflow_runs"][0]
        run.update(run_attempt=2, triggering_actor={"id": 16706554})
        for job in self.api[self.jobs_path(self.test_run_id)]["jobs"]:
            job.update(run_attempt=2, started_at="2026-12-24T16:45:27Z", completed_at="2026-12-24T16:46:15Z")
        artifact = self.api[self.artifacts_path(self.test_run_id)]["artifacts"][0]
        artifact["created_at"] = "2026-12-24T16:43:00Z"
        with self.assertRaisesRegex(ci.CheckError, "successful pack job"):
            self.run_prepare(managed_only=True)
        artifact["created_at"] = "2026-12-24T16:46:12Z"
        self.run_prepare(managed_only=True)

    def test_native_retry_binds_mac_to_the_actual_hybrid_upload(self):
        run = self.api[self.runs_query_path("native-aot.yml")]["workflow_runs"][0]
        run.update(run_attempt=2, triggering_actor={"id": 16706554})
        listing = self.api[self.jobs_path(self.native_run_id)]
        for job in listing["jobs"]:
            job.update(run_attempt=2, started_at="2026-12-24T16:45:27Z", completed_at="2026-12-24T16:46:15Z")
        hybrid = next(job for job in listing["jobs"] if job["name"] == ci.HYBRID_MACOS_JOB)
        hybrid.update(started_at="2026-12-24T16:44:00Z", completed_at="2026-12-24T16:44:59Z")
        artifacts = self.api[self.artifacts_path(self.native_run_id)]["artifacts"]
        for artifact in artifacts:
            artifact["created_at"] = ("2026-12-24T16:44:12Z" if artifact["name"] == "native-osx-arm64"
                                      else "2026-12-24T16:46:12Z")
        osx = next(artifact for artifact in artifacts if artifact["name"] == "native-osx-arm64")
        osx["created_at"] = "2026-12-24T16:43:59Z"
        with self.assertRaisesRegex(ci.CheckError, "native-osx-arm64"):
            self.run_prepare()
        osx["created_at"] = "2026-12-24T16:44:12Z"
        self.run_prepare()

    def test_native_macos_requires_verified_hybrid_job_and_artifact(self):
        jobs_path = self.jobs_path(self.native_run_id)
        artifacts_path = self.artifacts_path(self.native_run_id)

        for mutation in ("missing", "skipped", "failed"):
            with self.subTest(mutation=mutation):
                self.build_fixture()
                jobs = self.api[jobs_path]["jobs"]
                if mutation == "missing":
                    jobs = [job for job in jobs if job["name"] != ci.HYBRID_MACOS_JOB]
                else:
                    next(job for job in jobs if job["name"] == ci.HYBRID_MACOS_JOB)["conclusion"] = mutation
                self.api[jobs_path] = {"jobs": jobs, "total_count": len(jobs)}
                with self.assertRaisesRegex(ci.CheckError, ci.HYBRID_MACOS_JOB):
                    self.run_prepare()

        self.build_fixture()
        self.api[artifacts_path]["artifacts"] = [
            artifact for artifact in self.api[artifacts_path]["artifacts"]
            if artifact["name"] != "native-osx-arm64"
        ]
        self.api[artifacts_path]["total_count"] = len(self.api[artifacts_path]["artifacts"])
        with self.assertRaisesRegex(ci.CheckError, "native-osx-arm64"):
            self.run_prepare()

        self.build_fixture()
        next(job for job in self.api[jobs_path]["jobs"]
             if job["name"] == "Native AOT (osx-arm64)")["conclusion"] = "skipped"
        with self.assertRaisesRegex(ci.CheckError, "Native AOT \\(osx-arm64\\)"):
            self.run_prepare()

    def test_run_selection_requires_exact_trusted_successful_push(self):
        path = self.runs_query_path("test.yml")
        original = self.api[path]["workflow_runs"][0]
        mutations = {
            "path": ".github/workflows/other.yml",
            "event": "pull_request",
            "head_branch": "feature",
            "head_sha": "b" * 40,
            "status": "in_progress",
            "conclusion": "failure",
            "run_attempt": 2,
        }
        for key, value in mutations.items():
            with self.subTest(key=key):
                self.api[path]["workflow_runs"] = [{**original, key: value}]
                with self.assertRaises(ci.CheckError):
                    self.run_prepare()
        for change in (
            {"head_repository": {"id": 1}},
            {"repository": {"id": 1}},
            {"head_repository": None},
            {"id": True},
            {"id": 0},
        ):
            with self.subTest(change=change):
                self.api[path]["workflow_runs"] = [{**original, **change}]
                with self.assertRaises(ci.CheckError):
                    self.run_prepare()
        self.api[path]["workflow_runs"] = []
        with self.assertRaises(ci.CheckError):
            self.run_prepare()
        self.api[path]["workflow_runs"] = [original, {**original, "id": 999}]
        with self.assertRaises(ci.CheckError):
            self.run_prepare()
        self.api[path]["workflow_runs"] = [original]
        self.api[path]["total_count"] = 2
        with self.assertRaises(ci.CheckError):
            self.run_prepare()

    def test_jobs_must_be_unique_completed_successful_and_match_attempt(self):
        path = self.jobs_path(self.test_run_id)
        original = self.api[path]["jobs"]
        for mutation in ("missing", "failure", "incomplete", "wrong_run", "wrong_attempt", "wrong_sha", "duplicate", "bad_id"):
            with self.subTest(mutation=mutation):
                jobs = [dict(job) for job in original]
                if mutation == "missing":
                    jobs = jobs[1:]
                elif mutation == "failure":
                    jobs[0]["conclusion"] = "failure"
                elif mutation == "incomplete":
                    jobs[0]["status"] = "in_progress"
                elif mutation == "wrong_run":
                    jobs[0]["run_id"] = 999
                elif mutation == "wrong_attempt":
                    jobs[0]["run_attempt"] = 2
                elif mutation == "wrong_sha":
                    jobs[0]["head_sha"] = "b" * 40
                elif mutation == "duplicate":
                    jobs.append(dict(jobs[0]))
                elif mutation == "bad_id":
                    jobs[0]["id"] = 0
                self.api[path]["jobs"] = jobs
                self.api[path]["total_count"] = len(jobs)
                with self.assertRaises(ci.CheckError):
                    self.run_prepare()
        self.api[path]["jobs"] = [*original, {
            "id": 9999,
            "name": "Unrelated advisory",
            "run_id": self.test_run_id,
            "run_attempt": 1,
            "head_sha": self.commit,
            "status": "completed",
            "conclusion": "failure",
        }]
        self.api[path]["total_count"] = len(self.api[path]["jobs"])
        self.run_prepare()

    # ------------------------------------------------------------------ artifact provenance/download
    def test_artifact_provenance_digest_expiry_url_and_ambiguity_rejected(self):
        path = self.artifacts_path(self.test_run_id)
        original = self.api[path]["artifacts"][0]
        for key, value in (
            ("expired", True),
            ("digest", None),
            ("digest", "sha256:" + "g" * 64),
            ("digest", "md5:" + "a" * 32),
            ("id", True),
            ("id", 0),
            ("size_in_bytes", 0),
            ("size_in_bytes", True),
            ("archive_download_url", "https://evil.example/zip"),
            ("workflow_run", None),
            ("workflow_run", {**original["workflow_run"], "id": 999}),
            ("workflow_run", {**original["workflow_run"], "repository_id": 1}),
            ("workflow_run", {**original["workflow_run"], "head_repository_id": 1}),
            ("workflow_run", {**original["workflow_run"], "head_branch": "feature"}),
            ("workflow_run", {**original["workflow_run"], "head_sha": "b" * 40}),
        ):
            with self.subTest(key=key, value=value):
                self.api[path]["artifacts"] = [{**original, key: value}]
                with self.assertRaises(ci.CheckError):
                    self.run_prepare()
        self.api[path]["artifacts"] = [original, {**original, "id": 5555}]
        with self.assertRaises(ci.CheckError):
            self.run_prepare()
        self.api[path]["artifacts"] = [{**original, "name": "other"}]
        with self.assertRaises(ci.CheckError):
            self.run_prepare()
        self.api[path]["artifacts"] = [original]
        self.api[path]["total_count"] = 2
        with self.assertRaises(ci.CheckError):
            self.run_prepare()

    def test_download_checks_api_digest_and_size(self):
        original = self.download_bytes[self.managed_artifact_id]
        self.download_bytes[self.managed_artifact_id] = b"X" * len(original)
        with self.assertRaises(ci.CheckError):
            self.run_prepare()
        self.download_bytes[self.managed_artifact_id] = original + b"extra"
        with self.assertRaises(ci.CheckError):
            self.run_prepare()
        self.assertFalse((self.output / "managed").exists())
        self.assertFalse((self.output / "native").exists())
        self.assertEqual([p for p in self.output.iterdir() if p.name.startswith(".")], [])

    # ------------------------------------------------------------------ zip safety/managed content
    def test_safe_extraction_rejects_unsafe_entries_and_size_limits(self):
        cases = [
            ({"../evil": b"x"}, "Unsafe"),
            ({"/absolute": b"x"}, "Unsafe"),
            ({"./dot": b"x"}, "Unsafe"),
            ({"a//b": b"x"}, "Unsafe"),
            ({"back\\slash": b"x"}, "Unsafe"),
            ({"../dir/": b""}, "Unsafe"),
        ]
        for index, (entries, pattern) in enumerate(cases):
            with self.subTest(entries=entries):
                archive = self.temp / f"unsafe-{index}.zip"
                if list(entries)[0].endswith("/"):
                    buffer = io.BytesIO()
                    with zipfile.ZipFile(buffer, "w") as zf:
                        zf.writestr(list(entries)[0], b"")
                    archive.write_bytes(buffer.getvalue())
                else:
                    archive.write_bytes(self.zip_bytes(entries))
                with self.assertRaisesRegex(ci.CheckError, pattern):
                    ci.extract_zip(archive, self.temp / f"out-unsafe-{index}")

        directory_zip = self.temp / "directory.zip"
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as zf:
            zf.writestr("folder/", b"")
            zf.writestr("folder/file", b"data")
        directory_zip.write_bytes(buffer.getvalue())
        extracted = self.temp / "out-directory"
        self.assertEqual(ci.extract_zip(directory_zip, extracted), ["folder/file"])
        self.assertEqual((extracted / "folder/file").read_bytes(), b"data")

        duplicate = self.temp / "duplicate.zip"
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            duplicate.write_bytes(
                self.zip_bytes([("same", b"one"), ("same", b"two")])
            )
        with self.assertRaises(ci.CheckError):
            ci.extract_zip(duplicate, self.temp / "out-duplicate")

        symlink = self.temp / "symlink.zip"
        symlink.write_bytes(
            self.zip_bytes({"link": b"../target"}, attr=0o120777 << 16)
        )
        with self.assertRaises(ci.CheckError):
            ci.extract_zip(symlink, self.temp / "out-symlink")

        valid = self.temp / "valid.zip"
        valid.write_bytes(self.zip_bytes({"ok": b"data"}))
        with patch.object(ci, "MAX_EXTRACTED_BYTES", 3):
            with self.assertRaises(ci.CheckError):
                ci.extract_zip(valid, self.temp / "out-too-large")
        with patch.object(ci, "MAX_EXTRACTED_ENTRIES", 0):
            with self.assertRaises(ci.CheckError):
                ci.extract_zip(valid, self.temp / "out-too-many")
        with self.assertRaises(ci.CheckError):
            ci.extract_zip(
                valid,
                self.temp / "out-prefix",
                allowed_prefixes=("feed", "explorer"),
            )
        with self.assertRaises(ci.CheckError):
            ci.extract_zip(
                valid,
                self.temp / "out-expected",
                expected_names={"other"},
            )

    def test_managed_layout_validation_rejects_missing_extra_or_empty_content(self):
        tool_name = release.format_version("tool", self.version)
        cases = [
            ("missing package", {"missing_feed": tool_name}),
            ("empty package", {"empty_feed": tool_name}),
            ("extra top", {"extra_zip_entry": ("extra/file", b"x")}),
            ("extra feed", {"extra_entries": {"feed/extra.nupkg": b"x"}}),
            ("wrong version filename", {
                "missing_feed": tool_name,
                "extra_entries": {f"feed/ServiceBusLite.9.9.9.nupkg": b"x"},
            }),
            ("missing explorer directory", {"include_explorer": False}),
            ("empty explorer file", {"explorer_overrides": {"extra.txt": b""}}),
        ]
        for index, (label, kwargs) in enumerate(cases):
            with self.subTest(label=label):
                data = self.make_managed_zip(**kwargs)
                self.build_fixture(managed_zip=data)
                with self.assertRaises(ci.CheckError):
                    self.run_prepare()
                self.assertFalse((self.output / "managed").exists())
                self.assertFalse((self.output / "native").exists())
                self.assertEqual(
                    [p for p in self.output.iterdir() if p.name.startswith(".")], []
                )

    def test_managed_accepts_minimal_published_file_tree(self):
        data = self.zip_bytes(
            {
                f"feed/{release.format_version(key, self.version)}": f"package:{key}".encode()
                for key in release.PACKAGE_KEYS
            }
            | {
                "explorer/ServiceBusLite.Explorer.Host.dll": b"host",
                "explorer/wwwroot/_framework/blazor.web.js": b"blazor",
            }
        )
        self.build_fixture(managed_zip=data)
        self.run_prepare(managed_only=True)
        self.assertEqual(
            sorted(
                p.relative_to(self.output / "managed/explorer").as_posix()
                for p in (self.output / "managed/explorer").rglob("*")
                if p.is_file()
            ),
            ["ServiceBusLite.Explorer.Host.dll", "wwwroot/_framework/blazor.web.js"],
        )

    def test_native_artifact_layout_and_checksum_validation(self):
        rid = self.rids[0]
        archive = self.native_tar_bytes(rid)
        bad_cases = [
            "bad sidecar",
            "nested",
            "extra entry",
            "wrong filename",
            "empty archive",
        ]
        for case in bad_cases:
            with self.subTest(case=case):
                self.build_fixture()
                if case == "bad sidecar":
                    data = self.make_native_artifact_zip(
                        rid,
                        archive=archive,
                        include_sidecar=True,
                        sidecar_override="0" * 64 + "  name\n",
                    )
                elif case == "nested":
                    data = self.make_native_artifact_zip(rid, archive=archive, nested=True)
                elif case == "extra entry":
                    data = self.make_native_artifact_zip(
                        rid,
                        archive=archive,
                        extra=("unexpected.txt", b"x"),
                    )
                elif case == "wrong filename":
                    data = self.make_native_artifact_zip(
                        rid, archive=archive, filename_version="9.9.9"
                    )
                elif case == "empty archive":
                    data = self.make_native_artifact_zip(rid, archive=b"")
                self.set_native_zip(rid, data)
                with self.assertRaises(ci.CheckError):
                    self.run_prepare()
                self.assertFalse((self.output / "managed").exists())
                self.assertFalse((self.output / "native").exists())
                self.assertEqual(
                    [p for p in self.output.iterdir() if p.name.startswith(".")], []
                )

    def test_native_flat_archive_only_gets_matching_sidecar(self):
        rid = self.rids[0]
        dummy = b"trusted flat native archive bytes"
        self.set_native_zip(rid, self.make_native_artifact_zip(rid, archive=dummy))
        self.run_prepare()
        candidate = self.output / f"native/candidate-{rid}"
        name = downloads.native_name(self.version, rid)
        self.assertEqual((candidate / name).read_bytes(), dummy)
        self.assertEqual(
            (candidate / (name + ".sha256")).read_bytes(),
            f"{release.sha256_bytes(dummy)}  {name}\n".encode("utf-8"),
        )

    def test_native_requires_all_expected_artifacts_and_provenance(self):
        for rid in self.rids:
            with self.subTest(missing=rid):
                self.build_fixture()
                artifacts = self.api[self.artifacts_path(self.native_run_id)]["artifacts"]
                artifacts[:] = [a for a in artifacts if a["name"] != f"native-{rid}"]
                self.api[self.artifacts_path(self.native_run_id)]["total_count"] = len(artifacts)
                with self.assertRaises(ci.CheckError):
                    self.run_prepare()
        self.build_fixture()
        artifacts = self.api[self.artifacts_path(self.native_run_id)]["artifacts"]
        artifacts[0]["expired"] = True
        with self.assertRaises(ci.CheckError):
            self.run_prepare()
        self.build_fixture()
        artifacts = self.api[self.artifacts_path(self.native_run_id)]["artifacts"]
        artifacts.append({**artifacts[0], "id": 7777})
        self.api[self.artifacts_path(self.native_run_id)]["total_count"] = len(artifacts)
        with self.assertRaises(ci.CheckError):
            self.run_prepare()


if __name__ == "__main__":
    unittest.main()
