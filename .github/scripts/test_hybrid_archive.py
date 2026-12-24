import hashlib
import io
import json
import os
import runpy
import subprocess
import sys
import tarfile
import tempfile
import unittest
import warnings
import zipfile
from pathlib import Path
from unittest.mock import MagicMock, patch

SCRIPT = Path(__file__).with_name("hybrid-archive.py")
with patch.dict(os.environ, HYBRID_REPOSITORY="tombiddulph/test-builder"):
    MOD = runpy.run_path(str(SCRIPT))
REPO_ROOT = SCRIPT.resolve().parents[2]

HybridError = MOD["HybridError"]
retrieve_and_verify = MOD["retrieve_and_verify"]
validate_env = MOD["validate_env"]
read_version = MOD["read_version"]
find_approved_run = MOD["find_approved_run"]
find_hybrid_artifact = MOD["find_hybrid_artifact"]
download_artifact = MOD["download_artifact"]
extract_single_file = MOD["extract_single_file"]
list_paginated = MOD["list_paginated"]
main = MOD["main"]

PUBLIC_SHA = "a" * 40
HYBRID_REV = "b" * 40
PUSH_ID = "123456789"
RUN_ID = 987654
ARTIFACT_ID = 555666
SECRET = "test-only-placeholder"
VERSION = read_version()
ARCHIVE_NAME = f"servicebus-lite-{VERSION}-osx-arm64.tar.gz"
ARTIFACT_NAME = f"hybrid-{PUBLIC_SHA}-{PUSH_ID}"


def make_env(runner_temp: Path, **overrides: str) -> dict[str, str]:
    env = {
        "GITHUB_REPOSITORY_ID": "1507281708",
        "GITHUB_ACTOR_ID": "16706554",
        "GITHUB_EVENT_NAME": "push",
        "GITHUB_REF": "refs/heads/main",
        "GITHUB_RUN_ATTEMPT": "1",
        "GITHUB_SHA": PUBLIC_SHA,
        "GITHUB_RUN_ID": PUSH_ID,
        "HYBRID_REVISION": HYBRID_REV,
        "GH_TOKEN": SECRET,
        "RUNNER_TEMP": str(runner_temp),
        "PATH": "/usr/bin:/bin",
        "HOME": "/home/runner",
    }
    env.update(overrides)
    return env


def make_run(**overrides) -> dict:
    repo = {"full_name": "tombiddulph/test-builder", "owner": {"id": 16706554}}
    run = {
        "id": RUN_ID,
        "event": "workflow_dispatch",
        "path": ".github/workflows/approve-macos.yml",
        "head_branch": "main",
        "head_sha": HYBRID_REV,
        "status": "completed",
        "conclusion": "success",
        "run_attempt": 1,
        "display_title": f"Approved macOS {PUBLIC_SHA}",
        "actor": {"id": 16706554, "login": "private-actor"},
        "triggering_actor": {"id": 16706554, "login": "private-actor"},
        "repository": dict(repo),
        "head_repository": dict(repo),
    }
    run.update(overrides)
    return run


def make_artifact(size: int = 100, sha256: str = "c" * 64, **overrides) -> dict:
    artifact = {
        "id": ARTIFACT_ID,
        "name": ARTIFACT_NAME,
        "expired": False,
        "size_in_bytes": size,
        "digest": f"sha256:{sha256}",
        "workflow_run": {
            "id": RUN_ID,
            "head_sha": HYBRID_REV,
            "head_branch": "main",
        },
    }
    artifact.update(overrides)
    return artifact


def make_native_tar(
    version: str = VERSION,
    rid: str = "osx-arm64",
    *,
    extra: str | None = None,
    mode: int = 0o755,
    readme_override: bytes | None = None,
    notice_override: dict[str, bytes] | None = None,
) -> bytes:
    buf = io.BytesIO()
    files = {
        "LICENSE": (REPO_ROOT / "LICENSE").read_bytes(),
        "THIRD-PARTY-NOTICES.md": (REPO_ROOT / "THIRD-PARTY-NOTICES.md").read_bytes(),
        "README.txt": readme_override
        if readme_override is not None
        else f"Service Bus Lite {version} ({rid})\n".encode("utf-8"),
        "ServiceBusLite.Native": b"macho-binary",
        "libe_sqlite3.dylib": b"sqlite-dylib",
    }
    if notice_override:
        files.update(notice_override)
    if extra:
        files[extra] = b"extra"
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        for name, data in files.items():
            info = tarfile.TarInfo(name)
            info.size = len(data)
            info.mode = mode
            tar.addfile(info, io.BytesIO(data))
    return buf.getvalue()


def make_zip(entries: list[tuple[str, bytes, int, int]]) -> bytes:
    """entries: list of (filename, data, external_attr, flag_bits)."""
    buf = io.BytesIO()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", UserWarning)
        with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            for filename, data, external_attr, flag_bits in entries:
                info = zipfile.ZipInfo(filename)
                info.create_system = 3
                info.external_attr = external_attr
                zf.writestr(info, data)
                if flag_bits:
                    zf.filelist[-1].flag_bits |= flag_bits
    raw = bytearray(buf.getvalue())
    for _, _, _, flag_bits in entries:
        if flag_bits:
            # Set the general-purpose bit flag in the local and central directory headers.
            lfh = raw.find(b"PK\x03\x04")
            cdh = raw.find(b"PK\x01\x02")
            raw[lfh + 6] |= flag_bits & 0xFF
            raw[cdh + 8] |= flag_bits & 0xFF
    return bytes(raw)


def mock_json_run(payload: object, returncode: int = 0, stderr: bytes = b"") -> subprocess.CompletedProcess:
    return subprocess.CompletedProcess(
        args=["gh"],
        returncode=returncode,
        stdout=json.dumps(payload).encode("utf-8") if not isinstance(payload, bytes) else payload,
        stderr=stderr,
    )


def mock_download_popen(data: bytes, returncode: int = 0) -> MagicMock:
    proc = MagicMock()
    proc.stdout = io.BytesIO(data)
    proc.wait.return_value = returncode
    proc.kill.return_value = None
    return proc


class HybridArchiveTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.temp = Path(tmp.name)

    def _assert_no_leaks(self, message: str):
        self.assertNotIn(SECRET, message)
        self.assertNotIn("test-builder", message)
        self.assertNotIn(str(RUN_ID), message)
        self.assertNotIn(str(ARTIFACT_ID), message)
        self.assertNotIn("private-actor", message)

    def test_end_to_end_success_and_isolated_env(self):
        tar_bytes = make_native_tar()
        zip_bytes = make_zip([(ARCHIVE_NAME, tar_bytes, 0o100644 << 16, 0)])
        zip_sha = hashlib.sha256(zip_bytes).hexdigest()

        run_page1 = {
            "total_count": 101,
            "workflow_runs": [make_run(id=i, display_title=f"Approved macOS {'d' * 40}") for i in range(1, 101)],
        }
        run_page2 = {
            "total_count": 101,
            "workflow_runs": [make_run()],
        }
        artifact_page = {
            "total_count": 2,
            "artifacts": [
                make_artifact(id=111, name="other-artifact", size_in_bytes=10, sha256="e" * 64),
                make_artifact(size=len(zip_bytes), sha256=zip_sha),
            ],
        }

        calls = []

        def fake_run(cmd, **kwargs):
            calls.append((cmd, kwargs))
            endpoint = cmd[-1]
            if "workflows/approve-macos.yml/runs" in endpoint and endpoint.endswith("&page=1"):
                return mock_json_run(run_page1)
            if "workflows/approve-macos.yml/runs" in endpoint and endpoint.endswith("&page=2"):
                return mock_json_run(run_page2)
            if f"runs/{RUN_ID}/artifacts" in endpoint:
                return mock_json_run(artifact_page)
            raise AssertionError(f"Unexpected endpoint: {endpoint}")

        popen_calls = []

        def fake_popen(cmd, **kwargs):
            popen_calls.append((cmd, kwargs))
            return mock_download_popen(zip_bytes)

        env = make_env(self.temp, UNRELATED_SECRET="must-not-pass")
        with patch("subprocess.run", side_effect=fake_run), patch("subprocess.Popen", side_effect=fake_popen):
            target, name, size = retrieve_and_verify(env)

        self.assertEqual(name, ARCHIVE_NAME)
        self.assertEqual(size, len(tar_bytes))
        self.assertEqual(target, self.temp / "hybrid-native" / ARCHIVE_NAME)
        self.assertEqual(target.read_bytes(), tar_bytes)
        self.assertEqual([p.name for p in (self.temp / "hybrid-native").iterdir()], [ARCHIVE_NAME])

        self.assertEqual(len(calls), 3)
        self.assertEqual(len(popen_calls), 1)
        self.assertEqual(
            popen_calls[0][0][-1],
            f"repos/tombiddulph/test-builder/actions/artifacts/{ARTIFACT_ID}/zip",
        )
        for _, kwargs in (*calls, *popen_calls):
            self.assertEqual(kwargs["stderr"], subprocess.DEVNULL)
            self.assertEqual(kwargs["stdin"], subprocess.DEVNULL)
            self.assertEqual(kwargs["env"]["GH_TOKEN"], SECRET)
            self.assertEqual(kwargs["env"]["GH_HOST"], "github.com")
            self.assertNotIn("UNRELATED_SECRET", kwargs["env"])
            self.assertNotIn("GITHUB_SHA", kwargs["env"])

    def test_validate_env_rejects_untrusted_or_invalid_inputs(self):
        bad_cases = [
            {"GITHUB_REPOSITORY_ID": "999"},
            {"GITHUB_ACTOR_ID": "2"},
            {"GITHUB_EVENT_NAME": "workflow_dispatch"},
            {"GITHUB_EVENT_NAME": "pull_request"},
            {"GITHUB_REF": "refs/heads/other"},
            {"GITHUB_RUN_ATTEMPT": "2"},
            {"GITHUB_RUN_ATTEMPT": "2", "GITHUB_TRIGGERING_ACTOR": "other"},
            {"GITHUB_RUN_ATTEMPT": "02", "GITHUB_TRIGGERING_ACTOR": "tombiddulph"},
            {"GITHUB_SHA": "A" * 40},
            {"GITHUB_SHA": "a" * 39},
            {"GITHUB_RUN_ID": "0"},
            {"GITHUB_RUN_ID": "012"},
            {"GITHUB_RUN_ID": "abc"},
            {"HYBRID_REVISION": ""},
            {"HYBRID_REVISION": "short"},
            {"HYBRID_REVISION": "B" * 40},
            {"GH_TOKEN": ""},
            {"GH_TOKEN": "   "},
            {"GH_TOKEN": "abc\ndef"},
            {"RUNNER_TEMP": ""},
            {"RUNNER_TEMP": str(self.temp / "missing")},
        ]
        for overrides in bad_cases:
            with self.subTest(overrides=overrides):
                with self.assertRaises(HybridError) as ctx:
                    validate_env(make_env(self.temp, **overrides))
                self._assert_no_leaks(str(ctx.exception))

        symlink_temp = self.temp / "link"
        symlink_temp.symlink_to(self.temp)
        with self.assertRaises(HybridError):
            validate_env(make_env(symlink_temp))

    def test_owner_retry_requires_fresh_approval_and_artifact(self):
        env = make_env(self.temp, GITHUB_RUN_ATTEMPT="2", GITHUB_TRIGGERING_ACTOR="tombiddulph")
        validate_env(env)
        runs = {"total_count": 1, "workflow_runs": [make_run(id=81)]}
        artifacts = {"total_count": 1, "artifacts": [make_artifact()]}
        with patch("subprocess.run", return_value=mock_json_run(runs)):
            with self.assertRaises(HybridError):
                retrieve_and_verify(env)
        runs["total_count"] = 2
        runs["workflow_runs"].append(make_run(display_title=f"Approved macOS {PUBLIC_SHA} attempt 2"))
        with patch("subprocess.run", side_effect=[mock_json_run(runs), mock_json_run(artifacts)]):
            with self.assertRaises(HybridError):
                retrieve_and_verify(env)
        payload = make_native_tar()
        zipped = make_zip([(ARCHIVE_NAME, payload, 0o100644 << 16, 0)])
        artifacts["artifacts"] = [make_artifact(name=ARTIFACT_NAME + "-2", size=len(zipped),
                                                sha256=hashlib.sha256(zipped).hexdigest())]
        with patch("subprocess.run", side_effect=[mock_json_run(runs), mock_json_run(artifacts)]), \
                patch("subprocess.Popen", return_value=mock_download_popen(zipped)):
            target, _, _ = retrieve_and_verify(env)
        self.assertEqual(target.read_bytes(), payload)

    def test_preexisting_output_dir_fails_closed(self):
        out = self.temp / "hybrid-native"
        out.mkdir()
        with patch("subprocess.run") as run_mock:
            with self.assertRaises(HybridError):
                retrieve_and_verify(make_env(self.temp))
            run_mock.assert_not_called()

    def test_read_version_validation(self):
        bad_xmls = [
            "<Project></Project>",
            "<Project><PropertyGroup><Version>0.1.1</Version><Version>0.1.2</Version></PropertyGroup></Project>",
            "<Project><PropertyGroup><Version>0.1.1+meta</Version></PropertyGroup></Project>",
            "<Project><PropertyGroup><Version>../bad</Version></PropertyGroup></Project>",
            "not xml",
        ]
        for i, body in enumerate(bad_xmls):
            csproj = self.temp / f"bad-{i}.csproj"
            csproj.write_text(body, encoding="utf-8")
            with self.assertRaises(HybridError):
                read_version(csproj)

        good = self.temp / "good.csproj"
        good.write_text("<Project><PropertyGroup><Version>0.2.0-preview.1</Version></PropertyGroup></Project>", encoding="utf-8")
        self.assertEqual(read_version(good), "0.2.0-preview.1")

    def test_find_approved_run_rejects_mismatches_and_ambiguity(self):
        gh_env = {"GH_TOKEN": SECRET}
        bad_lists = [
            [],
            [make_run(id=1), make_run(id=2)],
            [make_run(event="push")],
            [make_run(path=".github/workflows/other.yml")],
            [make_run(head_branch="feature")],
            [make_run(head_sha="c" * 40)],
            [make_run(status="in_progress")],
            [make_run(conclusion="failure")],
            [make_run(run_attempt=2)],
            [make_run(run_attempt=True)],
            [make_run(id=True)],
            [make_run(display_title=f"Approved macOS {'c' * 40}")],
            [make_run(actor={"id": 42})],
            [make_run(actor={"id": True})],
            [make_run(triggering_actor={"id": 42})],
            [make_run(repository={"full_name": "other/repo", "owner": {"id": 16706554}})],
            [make_run(repository={"full_name": "tombiddulph/test-builder", "owner": {"id": 42}})],
            [make_run(head_repository={"full_name": "other/repo", "owner": {"id": 16706554}})],
            [make_run(head_repository={"full_name": "tombiddulph/test-builder", "owner": {"id": 42}})],
        ]
        for runs in bad_lists:
            with self.subTest(runs=len(runs)):
                payload = {"total_count": len(runs), "workflow_runs": runs}
                with patch("subprocess.run", return_value=mock_json_run(payload)):
                    with self.assertRaises(HybridError) as ctx:
                        find_approved_run(PUBLIC_SHA, HYBRID_REV, gh_env)
                    self._assert_no_leaks(str(ctx.exception))

    def test_pagination_errors_fail_closed(self):
        gh_env = {"GH_TOKEN": SECRET}
        with patch("subprocess.run", return_value=mock_json_run({"total_count": 2, "workflow_runs": []})):
            with self.assertRaises(HybridError):
                list_paginated("repos/x/y", "workflow_runs", gh_env)

        pages = [
            mock_json_run({"total_count": 101, "workflow_runs": [make_run(id=i) for i in range(100)]}),
            mock_json_run({"total_count": 102, "workflow_runs": [make_run(id=100)]}),
        ]
        with patch("subprocess.run", side_effect=pages):
            with self.assertRaises(HybridError):
                list_paginated("repos/x/y", "workflow_runs", gh_env)

        too_many = mock_json_run({"total_count": 1100, "workflow_runs": [make_run(id=1)]})
        with patch("subprocess.run", return_value=too_many):
            with self.assertRaises(HybridError):
                list_paginated("repos/x/y", "workflow_runs", gh_env)

        with patch("subprocess.run", return_value=mock_json_run(b"{}", returncode=1, stderr=SECRET.encode())):
            with self.assertRaises(HybridError) as ctx:
                list_paginated("repos/x/y", "workflow_runs", gh_env)
            self._assert_no_leaks(str(ctx.exception))

        with patch("subprocess.run", return_value=mock_json_run(b"not-json")):
            with self.assertRaises(HybridError):
                list_paginated("repos/x/y", "workflow_runs", gh_env)

        with patch("subprocess.run", return_value=mock_json_run({"total_count": True, "workflow_runs": []})):
            with self.assertRaises(HybridError):
                list_paginated("repos/x/y", "workflow_runs", gh_env)

    def test_find_hybrid_artifact_rejects_invalid_metadata(self):
        gh_env = {"GH_TOKEN": SECRET}
        bad_lists = [
            [],
            [make_artifact(id=1), make_artifact(id=2)],
            [make_artifact(id=1, expired=True), make_artifact(id=2, expired=False)],
            [make_artifact(name=f"hybrid-{'c' * 40}-{PUSH_ID}")],
            [make_artifact(name=f"hybrid-{PUBLIC_SHA}-999")],
            [make_artifact(expired=True)],
            [make_artifact(expired=0)],
            [make_artifact(id=True)],
            [make_artifact(workflow_run=None)],
            [make_artifact(workflow_run={"id": RUN_ID + 1, "head_sha": HYBRID_REV, "head_branch": "main"})],
            [make_artifact(workflow_run={"id": RUN_ID, "head_sha": "c" * 40, "head_branch": "main"})],
            [make_artifact(workflow_run={"id": RUN_ID, "head_sha": HYBRID_REV, "head_branch": "other"})],
            [make_artifact(digest=None)],
            [make_artifact(digest="md5:" + "c" * 32)],
            [make_artifact(digest="sha256:" + "C" * 64)],
            [make_artifact(digest="sha256:short")],
            [make_artifact(size_in_bytes=0)],
            [make_artifact(size_in_bytes=True)],
            [make_artifact(size_in_bytes=MOD["MAX_ZIP_BYTES"] + 1)],
        ]
        for artifacts in bad_lists:
            with self.subTest(count=len(artifacts)):
                payload = {"total_count": len(artifacts), "artifacts": artifacts}
                with patch("subprocess.run", return_value=mock_json_run(payload)):
                    with self.assertRaises(HybridError) as ctx:
                        find_hybrid_artifact(RUN_ID, PUBLIC_SHA, PUSH_ID, HYBRID_REV, gh_env)
                    self._assert_no_leaks(str(ctx.exception))

    def test_download_artifact_verifies_size_and_digest(self):
        payload = b"hello-zip"
        digest = hashlib.sha256(payload).hexdigest()
        gh_env = {"GH_TOKEN": SECRET}

        dest_ok = self.temp / "ok.zip"
        with patch("subprocess.Popen", return_value=mock_download_popen(payload)):
            download_artifact(ARTIFACT_ID, dest_ok, len(payload), digest, gh_env)
        self.assertEqual(dest_ok.read_bytes(), payload)

        with patch("subprocess.Popen", return_value=mock_download_popen(payload, returncode=1)):
            with self.assertRaises(HybridError):
                download_artifact(ARTIFACT_ID, self.temp / "rc.zip", len(payload), digest, gh_env)

        with patch("subprocess.Popen", return_value=mock_download_popen(payload[:-1])):
            with self.assertRaises(HybridError):
                download_artifact(ARTIFACT_ID, self.temp / "short.zip", len(payload), digest, gh_env)

        oversized_proc = mock_download_popen(payload + b"extra")
        with patch("subprocess.Popen", return_value=oversized_proc):
            with self.assertRaises(HybridError):
                download_artifact(ARTIFACT_ID, self.temp / "long.zip", len(payload), digest, gh_env)
        oversized_proc.kill.assert_called_once()

        with patch("subprocess.Popen", return_value=mock_download_popen(payload)):
            with self.assertRaises(HybridError):
                download_artifact(ARTIFACT_ID, self.temp / "badhash.zip", len(payload), "0" * 64, gh_env)

        with patch("subprocess.Popen", side_effect=OSError(SECRET)):
            with self.assertRaises(HybridError) as ctx:
                download_artifact(ARTIFACT_ID, self.temp / "oserr.zip", len(payload), digest, gh_env)
            self._assert_no_leaks(str(ctx.exception))

    def test_extract_single_file_rejects_unsafe_or_wrong_zips(self):
        bad_zips = {
            "empty": make_zip([]),
            "extra": make_zip([
                (ARCHIVE_NAME, b"data", 0o100644 << 16, 0),
                (ARCHIVE_NAME + ".sha256", b"hash", 0o100644 << 16, 0),
            ]),
            "duplicate": make_zip([
                (ARCHIVE_NAME, b"data", 0o100644 << 16, 0),
                (ARCHIVE_NAME, b"data", 0o100644 << 16, 0),
            ]),
            "wrong-name": make_zip([("servicebus-lite-0.0.1-osx-arm64.tar.gz", b"data", 0o100644 << 16, 0)]),
            "subdir": make_zip([(f"sub/{ARCHIVE_NAME}", b"data", 0o100644 << 16, 0)]),
            "traversal": make_zip([(f"../{ARCHIVE_NAME}", b"data", 0o100644 << 16, 0)]),
            "symlink": make_zip([(ARCHIVE_NAME, b"target", 0o120777 << 16, 0)]),
            "win-dir": make_zip([(ARCHIVE_NAME, b"data", 0x10, 0)]),
            "win-reparse": make_zip([(ARCHIVE_NAME, b"data", 0x400, 0)]),
            "encrypted": make_zip([(ARCHIVE_NAME, b"data", 0o100644 << 16, 0x1)]),
            "zero-byte": make_zip([(ARCHIVE_NAME, b"", 0o100644 << 16, 0)]),
            "corrupt": b"not-a-zip",
        }
        for label, raw in bad_zips.items():
            with self.subTest(label=label):
                zip_path = self.temp / f"{label}.zip"
                zip_path.write_bytes(raw)
                with self.assertRaises(HybridError):
                    extract_single_file(zip_path, ARCHIVE_NAME, self.temp / f"{label}.out")
                self.assertFalse((self.temp / f"{label}.out").exists())

    def test_check_native_failures_leave_no_output(self):
        bad_tars = [
            make_native_tar(readme_override=b"Service Bus Lite 0.0.0 (osx-arm64)\n"),
            make_native_tar(extra="unexpected.txt"),
            make_native_tar(mode=0o644),
            make_native_tar(notice_override={"LICENSE": b"tampered"}),
            b"not-a-tar-gz",
        ]
        for idx, tar_bytes in enumerate(bad_tars):
            with self.subTest(idx=idx):
                run_temp = self.temp / f"case-{idx}"
                run_temp.mkdir()
                zip_bytes = make_zip([(ARCHIVE_NAME, tar_bytes, 0o100644 << 16, 0)])
                zip_sha = hashlib.sha256(zip_bytes).hexdigest()

                def fake_run(cmd, **kwargs):
                    endpoint = cmd[-1]
                    if "workflows/approve-macos.yml/runs" in endpoint:
                        return mock_json_run({"total_count": 1, "workflow_runs": [make_run()]})
                    return mock_json_run(
                        {"total_count": 1, "artifacts": [make_artifact(size=len(zip_bytes), sha256=zip_sha)]}
                    )

                with patch("subprocess.run", side_effect=fake_run), patch(
                    "subprocess.Popen", return_value=mock_download_popen(zip_bytes)
                ):
                    with self.assertRaises(HybridError) as ctx:
                        retrieve_and_verify(make_env(run_temp))
                    self._assert_no_leaks(str(ctx.exception))
                self.assertFalse((run_temp / "hybrid-native").exists())

    def test_main_prints_sanitized_error_on_failure(self):
        stderr = io.StringIO()
        stdout = io.StringIO()
        with patch.dict(os.environ, make_env(self.temp, GITHUB_ACTOR_ID="999"), clear=True), patch(
            "sys.stderr", stderr
        ), patch("sys.stdout", stdout):
            code = main()
        self.assertEqual(code, 1)
        self.assertEqual(stdout.getvalue(), "")
        self.assertIn("Hybrid archive verification failed", stderr.getvalue())
        self._assert_no_leaks(stderr.getvalue())


if __name__ == "__main__":
    unittest.main()
