import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import zipfile

import github_release
import promotion as p


COMMIT = "1" * 40
VERSION = "0.1.0"
CHECKSUM = "b" * 64
ENV = dict(GITHUB_REPOSITORY_ID="1507281708", GITHUB_ACTOR_ID="16706554",
           GITHUB_EVENT_NAME="workflow_dispatch", GITHUB_RUN_ATTEMPT="1",
           GITHUB_REF="refs/heads/main", GITHUB_SHA=COMMIT)
PREPARE = dict(mode="prepare", confirmed="true", version=VERSION)
PUBLISH = dict(mode="publish", confirmed="true", version=VERSION,
               original_run="100", checksum=CHECKSUM)


def source_zip(data=None, name="release-source.json", extra=None):
    if data is None:
        data = {"prepare_run": "100", "artifact": "42", "checksum": CHECKSUM}
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as archive:
        payload = data if isinstance(data, (bytes, str)) else json.dumps(data)
        archive.writestr(name, payload)
        if extra is not None:
            archive.writestr(extra, "x")
    return buf.getvalue()


def make_run(title, conclusion, **overrides):
    run = dict(head_sha=COMMIT, head_branch="main", run_attempt=1, actor={"id": 16706554},
               head_repository={"id": 1507281708}, event="workflow_dispatch",
               path=".github/workflows/nuget.yml", display_title=title,
               status="completed", conclusion=conclusion)
    run.update(overrides)
    return run


def make_jobs(names):
    return [dict(name=n, conclusion="success") for n in names]


TEST_JOBS = ["dotnet", "MCP tool package (ubuntu-24.04)", "MCP tool package (windows-2025)",
             "Java SDK live suite", "Python SDK smoke", "JavaScript SDK smoke", "Go SDK smoke", "Rust SDK smoke"]


class PromotionTests(unittest.TestCase):
    def test_recovery_requires_explicit_approved_inputs_and_never_rebuilds(self):
        inputs = dict(PUBLISH, mode="recover", original_run="123")
        for op in ("preflight", "verify"):
            p.check_dispatch(ENV, inputs, VERSION, COMMIT, op)
        for change in ({"original_run": ""}, {"original_run": "../1"}, {"checksum": "b"*63},
                       {"confirmed": "false"}, {"version": "0.1.1"}):
            with self.subTest(change=change), self.assertRaises(p.release.CheckError):
                p.check_dispatch(ENV, {**inputs, **change}, VERSION, COMMIT, "verify")
        for op in ("bundle", "recheck"):
            with self.assertRaises(p.release.CheckError):
                p.check_dispatch(ENV, inputs, VERSION, COMMIT, op)
        with self.assertRaises(p.release.CheckError):
            p.check_dispatch({**ENV, "GITHUB_RUN_ATTEMPT": "2"}, inputs, VERSION, COMMIT, "verify")

    def test_publish_requires_prepare_run_and_never_rebuilds(self):
        for op in ("preflight", "verify"):
            p.check_dispatch(ENV, PUBLISH, VERSION, COMMIT, op)
        for op in ("bundle", "recheck"):
            with self.assertRaises(p.release.CheckError):
                p.check_dispatch(ENV, PUBLISH, VERSION, COMMIT, op)
        for change in ({"original_run": ""}, {"original_run": "../1"}, {"checksum": ""},
                       {"checksum": "b" * 63}, {"confirmed": "false"}, {"version": "0.1.1"}):
            with self.subTest(change=change), self.assertRaises(p.release.CheckError):
                p.check_dispatch(ENV, {**PUBLISH, **change}, VERSION, COMMIT, "preflight")

    def test_prepare_requires_confirmation_and_exact_version_and_cannot_verify(self):
        for op in ("preflight", "bundle", "recheck"):
            p.check_dispatch(ENV, PREPARE, VERSION, COMMIT, op)
        with self.assertRaises(p.release.CheckError):
            p.check_dispatch(ENV, PREPARE, VERSION, COMMIT, "verify")
        for change in ({"confirmed": "false"}, {"version": ""}, {"version": "0.1.1"},
                       {"original_run": "100"}, {"checksum": CHECKSUM}):
            with self.subTest(change=change), self.assertRaises(p.release.CheckError):
                p.check_dispatch(ENV, {**PREPARE, **change}, VERSION, COMMIT, "preflight")

    def test_prepare_artifact_only_accepts_successful_complete_prepare_run(self):
        run = make_run(f"prepare / {VERSION}", "success")
        jobs = make_jobs(p.PREPARE_REQUIRED_JOBS)
        artifact = dict(name=f"release-{COMMIT}", id=42, expired=False)

        def check(source=run, approved=jobs, artifacts=(artifact,)):
            responses = {
                "actions/runs/100": source,
                "actions/runs/100/jobs?per_page=100": {"jobs": approved},
                "actions/runs/100/artifacts?per_page=100": {"artifacts": artifacts},
            }
            with patch.object(p, "api", side_effect=responses.__getitem__):
                return p.prepare_artifact("100", VERSION, COMMIT)

        self.assertEqual("42", check())
        for key in run:
            with self.subTest(key=key), self.assertRaises(p.release.CheckError):
                check({**run, key: {"id": 0} if key in ("actor", "head_repository") else "wrong"})
        for bad_conclusion in ("failure", "cancelled", "timed_out", None):
            with self.subTest(conclusion=bad_conclusion), self.assertRaises(p.release.CheckError):
                check({**run, "conclusion": bad_conclusion})
        for idx in range(len(jobs)):
            missing = jobs[:idx] + jobs[idx + 1:]
            with self.subTest(missing=jobs[idx]["name"]), self.assertRaises(p.release.CheckError):
                check(approved=missing)
        for change in (dict(artifacts=[]), dict(artifacts=[artifact] * 2),
                       dict(artifacts=[dict(artifact, expired=True)]),
                       dict(artifacts=[dict(artifact, id="42")])):
            with self.assertRaises(p.release.CheckError):
                check(**change)

    def test_recovery_only_accepts_unique_live_artifact_of_failed_same_sha_publish(self):
        run = make_run(f"publish / {VERSION}", "failure")
        jobs = make_jobs(p.PUBLISH_REQUIRED_JOBS)
        artifact = dict(name=f"release-{COMMIT}", id=42, expired=False)
        def check(source=run, approved=jobs, artifacts=(artifact,)):
            responses = {"actions/runs/123": source, "actions/runs/123/jobs?per_page=100": {"jobs": approved},
                         "actions/runs/123/artifacts?per_page=100": {"artifacts": artifacts}}
            with patch.object(p, "api", side_effect=responses.__getitem__):
                return p.recovery_artifact("123", VERSION, COMMIT)
        self.assertEqual(("42", "123"), check())
        for key in run:
            with self.subTest(key=key), self.assertRaises(p.release.CheckError):
                check({**run, key: {"id": 0} if key in ("actor", "head_repository") else "wrong"})
        for change in (dict(approved=jobs[1:]), dict(artifacts=[]), dict(artifacts=[artifact]*2),
                       dict(artifacts=[dict(artifact, expired=True)])):
            with self.assertRaises(p.release.CheckError):
                check(**change)

    def test_recovery_follows_verified_prepare_source_record(self):
        pub_run = make_run(f"publish / {VERSION}", "failure")
        pub_jobs = make_jobs(p.PUBLISH_REQUIRED_JOBS)
        prep_run = make_run(f"prepare / {VERSION}", "success")
        prep_jobs = make_jobs(p.PREPARE_REQUIRED_JOBS)
        source_artifact = dict(name=f"release-source-{COMMIT}", id=99, expired=False, size_in_bytes=120)
        prep_artifact = dict(name=f"release-{COMMIT}", id=42, expired=False)

        def check(*, pub_artifacts=(source_artifact,), raw_zip=None,
                  prep_source=prep_run, prep_job_list=prep_jobs,
                  prep_artifacts=(prep_artifact,), checksum=CHECKSUM):
            if raw_zip is None:
                raw_zip = source_zip()
            responses = {
                "actions/runs/200": pub_run,
                "actions/runs/200/jobs?per_page=100": {"jobs": pub_jobs},
                "actions/runs/200/artifacts?per_page=100": {"artifacts": pub_artifacts},
                "actions/runs/100": prep_source,
                "actions/runs/100/jobs?per_page=100": {"jobs": prep_job_list},
                "actions/runs/100/artifacts?per_page=100": {"artifacts": prep_artifacts},
            }
            with patch.object(p, "api", side_effect=responses.__getitem__), \
                 patch.object(p, "api_bytes", return_value=raw_zip):
                return p.recovery_artifact("200", VERSION, COMMIT, checksum)

        self.assertEqual(("42", "100"), check())
        # Ambiguous when both legacy release and release-source exist
        with self.assertRaises(p.release.CheckError):
            check(pub_artifacts=(prep_artifact, source_artifact))
        # Checksum mismatch or omitted
        with self.assertRaises(p.release.CheckError):
            check(checksum="c" * 64)
        with self.assertRaises(p.release.CheckError):
            check(checksum=None)
        # Tampered prepare run or artifact ID
        with self.assertRaises(p.release.CheckError):
            check(prep_source={**prep_run, "conclusion": "failure"})
        with self.assertRaises(p.release.CheckError):
            check(prep_job_list=prep_jobs[:-1])
        with self.assertRaises(p.release.CheckError):
            check(prep_artifacts=(dict(prep_artifact, id=43),))
        with self.assertRaises(p.release.CheckError):
            check(prep_artifacts=(dict(prep_artifact, expired=True),))
        # Malformed source zip records
        for bad_zip in (
            b"not-a-zip",
            source_zip(name="other.json"),
            source_zip(extra="extra.txt"),
            source_zip(data="not-json"),
            source_zip(data={"prepare_run": "100", "artifact": "42"}),
            source_zip(data={"prepare_run": "100", "artifact": "42", "checksum": "bad"}),
            source_zip(data={"prepare_run": "../100", "artifact": "42", "checksum": CHECKSUM}),
            source_zip(data={"prepare_run": "100", "artifact": 42, "checksum": CHECKSUM}),
        ):
            with self.subTest(bad_zip=bad_zip[:30]), self.assertRaises(p.release.CheckError):
                check(raw_zip=bad_zip)
        with self.assertRaises(p.release.CheckError):
            check(pub_artifacts=(dict(source_artifact, size_in_bytes=5000),))

    def test_only_fresh_owner_dispatch_on_main(self):
        p.check_dispatch(ENV, PUBLISH, VERSION, COMMIT, "verify")
        for key in ENV:
            with self.subTest(key=key), self.assertRaises(p.release.CheckError):
                p.check_dispatch({**ENV, key: "wrong"}, PUBLISH, VERSION, COMMIT, "verify")

    def test_rehearsal_cannot_promote(self):
        p.check_dispatch(ENV, {"mode": "rehearse"}, VERSION, COMMIT, "preflight")
        p.check_dispatch(ENV, {"mode": "rehearse"}, VERSION, COMMIT, "bundle")
        for op in ("recheck", "verify"):
            with self.assertRaises(p.release.CheckError):
                p.check_dispatch(ENV, {"mode": "rehearse"}, VERSION, COMMIT, op)
        with self.assertRaises(p.release.CheckError):
            p.check_dispatch(ENV, {"mode": "rehearse", "original_run": "100"}, VERSION, COMMIT, "preflight")
        for change in ({"mode": "rehearse"}, {"mode": "login"}, {"confirmed": "false"},
                       {"version": ""}, {"version": "1.0.0"}):
            with self.assertRaises(p.release.CheckError):
                p.check_dispatch(ENV, {**PUBLISH, **change}, VERSION, COMMIT, "verify")

    def test_only_supported_public_versions(self):
        for version in ("0.1.0", "0.2.0-preview.1"):
            p.check_dispatch(ENV, {**PUBLISH, "version": version}, version, COMMIT, "verify")
        for version in ("1.0.0", "0.01.0", "0.1.0-rc.1", "0.1.0-preview.0", "0.1.0+build"):
            with self.subTest(version=version), self.assertRaises(p.release.CheckError):
                p.check_dispatch(ENV, {**PUBLISH, "version": version}, version, COMMIT, "verify")

    def test_release_and_build_agree_on_assets_and_tampering_is_detected(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in p.filenames(VERSION):
                (root / name).write_text("fixture")
            sums = root / "SHA256SUMS"
            sums.write_text(p.checksums(root, VERSION))
            digest = p.release.sha256_file(sums)
            assets, _ = github_release.inspect_directory(root, VERSION)
            self.assertEqual(len(assets), 16)
            self.assertNotIn(f"servicebus-lite-{VERSION}-osx-arm64.tar.gz", assets)
            self.assertIn(f"servicebus-lite-{VERSION}-explorer.zip", assets)
            self.assertIn(f"servicebus-lite-{VERSION}-win-arm64.zip", assets)
            self.assertIn(f"ServiceBusLite.Testing.{VERSION}.nupkg", assets)
            self.assertIn(f"ServiceBusLite.Mcp.{VERSION}.nupkg", assets)
            self.assertIn(f"ServiceBusLite.Testcontainers.{VERSION}.nupkg", assets)
            (root / "extra").touch()
            with self.assertRaisesRegex(p.release.CheckError, "Unexpected"):
                p.verify(root, VERSION, COMMIT, digest)
            (root / "extra").unlink()
            (root / "LICENSE").write_text("changed")
            with self.assertRaisesRegex(p.release.CheckError, "checksums"):
                p.verify(root, VERSION, COMMIT, digest)
            sums.write_text(p.checksums(root, VERSION))
            with self.assertRaisesRegex(p.release.CheckError, "checksums"):
                p.verify(root, VERSION, COMMIT, digest)

    def test_only_first_stable_release_defers_macos(self):
        for version in ("0.1.0", "0.1.0-preview.2", "0.1.1", "0.2.0-preview.1"):
            with self.subTest(version=version):
                rids = {"linux-x64", "linux-arm64", "win-x64", "win-arm64"}
                if version != "0.1.0":
                    rids.add("osx-arm64")
                self.assertCountEqual(p.downloads.release_rids(version), rids)
                self.assertEqual(len(p.filenames(version)), len(rids) + 11)
                self.assertEqual(f"servicebus-lite-{version}-osx-arm64.tar.gz" in p.filenames(version),
                                 "osx-arm64" in rids)

    def test_ci_requires_every_lane_on_current_commit(self):
        jobs = {
            1: TEST_JOBS.copy(),
            2: [f"{job} integration (x64)" for job in ["oci", "browser", "aspire", "testcontainers", "masstransit"]],
            3: [f"{job} integration (arm64)" for job in ["oci", "browser", "aspire", "testcontainers", "conformance"]],
            4: [f"Native AOT ({rid})" for rid in ("linux-x64", "linux-arm64", "osx-arm64", "win-x64", "win-arm64")]
               + [p.HYBRID_MACOS_JOB],
        }

        conclusions = {}

        def api(path):
            if path.endswith("commits/main"):
                return {"sha": COMMIT}
            if "workflows/" in path:
                if "native-aot.yml" in path:
                    self.assertIn(f"branch=main&head_sha={COMMIT}&event=push", path)
                    ids = [4, 5]
                else:
                    ids = [1] if "test.yml" in path else [2, 3]
                return {"workflow_runs": [
                    {"id": i, "head_repository": {"id": 1507281708}, "head_sha": COMMIT,
                     "conclusion": conclusions.get(i, "success")}
                    for i in ids]}
            return {"jobs": [{"name": j, "conclusion": conclusions.get(j, "success")}
                             for j in jobs[int(path.split("/")[-2])]]}

        with patch.object(p, "api", side_effect=api):
            p.check_ci(COMMIT, VERSION)
            mac = p.NATIVE_MACOS_JOB
            hybrid = p.HYBRID_MACOS_JOB
            for status in (None, "failure", "cancelled"):
                conclusions[4] = conclusions[mac] = conclusions[hybrid] = status
                p.check_ci(COMMIT, VERSION)
                with self.assertRaisesRegex(p.release.CheckError, "native-aot"):
                    p.check_ci(COMMIT, "0.1.1")
                for name in set(jobs[4]) - {mac, hybrid}:
                    conclusions[name] = status
                    with self.assertRaisesRegex(p.release.CheckError, "native-aot"):
                        p.check_ci(COMMIT, VERSION)
                    del conclusions[name]
            conclusions.clear()
            # A missing platform or verified hybrid job cannot be supplied by
            # a different push run.
            jobs[5] = jobs[4].copy()
            for name in jobs[5]:
                jobs[4].remove(name)
                with self.subTest(name=name), self.assertRaisesRegex(p.release.CheckError, "native-aot"):
                    p.check_ci(COMMIT, "0.1.1" if name in (mac, hybrid) else VERSION)
                jobs[4].append(name)
            for job in TEST_JOBS:
                jobs[1].remove(job)
                with self.subTest(missing=job), self.assertRaises(p.release.CheckError):
                    p.check_ci(COMMIT, VERSION)
                jobs[1].append(job)
            jobs[3].pop()
            with self.assertRaises(p.release.CheckError):
                p.check_ci(COMMIT, VERSION)
            with self.assertRaises(p.release.CheckError):
                p.check_ci("a" * 40, VERSION)

    def test_check_ci_can_defer_integration_only_when_requested(self):
        jobs = {
            1: TEST_JOBS.copy(),
            4: [f"Native AOT ({rid})" for rid in ("linux-x64", "linux-arm64", "osx-arm64", "win-x64", "win-arm64")]
               + [p.HYBRID_MACOS_JOB],
        }
        seen = []

        def api(path):
            seen.append(path)
            if path.endswith("commits/main"):
                return {"sha": COMMIT}
            if "workflows/" in path:
                ids = [1] if "test.yml" in path else [4]
                return {"workflow_runs": [
                    {"id": i, "head_repository": {"id": 1507281708}, "head_sha": COMMIT, "conclusion": "success"}
                    for i in ids]}
            return {"jobs": [{"name": j, "conclusion": "success"} for j in jobs[int(path.split("/")[-2])]]}

        with patch.object(p, "api", side_effect=api):
            p.check_ci(COMMIT, "0.1.1", include_integration=False)
            self.assertFalse(any("integration.yml" in path for path in seen))
            with self.assertRaisesRegex(p.release.CheckError, "integration"):
                p.check_ci(COMMIT, "0.1.1")
            jobs[1].pop()
            with self.assertRaisesRegex(p.release.CheckError, "test.yml"):
                p.check_ci(COMMIT, "0.1.1", include_integration=False)

    def test_ci_requires_verified_hybrid_macos_job_for_new_versions(self):
        jobs = {
            1: TEST_JOBS.copy(),
            4: [f"Native AOT ({rid})" for rid in ("linux-x64", "linux-arm64", "osx-arm64", "win-x64", "win-arm64")]
               + [p.HYBRID_MACOS_JOB],
        }

        def check(conclusions):
            def api(path):
                if path.endswith("commits/main"):
                    return {"sha": COMMIT}
                if "workflows/" in path:
                    ids = [1] if "test.yml" in path else [4]
                    return {"workflow_runs": [
                        {"id": i, "head_repository": {"id": 1507281708}, "head_sha": COMMIT,
                         "conclusion": conclusions.get("run", "success")}
                        for i in ids]}
                run_id = int(path.split("/")[-2])
                run_jobs = [{"name": j, "conclusion": conclusions.get(j, "success")} for j in jobs[run_id]]
                return {"jobs": run_jobs}
            with patch.object(p, "api", side_effect=api):
                p.check_ci(COMMIT, "0.1.1", include_integration=False)

        check({})
        for name in (p.HYBRID_MACOS_JOB, p.NATIVE_MACOS_JOB):
            for status in ("skipped", "failure", "cancelled", None):
                with self.subTest(name=name, status=status), self.assertRaisesRegex(p.release.CheckError, "native-aot"):
                    check({name: status})
        with self.assertRaisesRegex(p.release.CheckError, "native-aot"):
            check({"run": "failure"})
        # A skipped macOS route cannot satisfy a version that requires osx-arm64.
        with self.assertRaisesRegex(p.release.CheckError, "native-aot"):
            check({p.NATIVE_MACOS_JOB: "skipped", p.HYBRID_MACOS_JOB: "skipped"})

    def test_main_wires_prepare_publish_recover_and_recheck(self):
        def run_main(operation, inputs, extra_env=None, *, prepare_id="42", recover_pair=("42", "100")):
            with tempfile.TemporaryDirectory() as tmp:
                tmp_path = Path(tmp)
                event_path = tmp_path / "event.json"
                output_path = tmp_path / "output.txt"
                event_path.write_text(json.dumps({"inputs": inputs}), encoding="utf-8")
                env = {**ENV, "GITHUB_EVENT_PATH": str(event_path),
                       "GITHUB_OUTPUT": str(output_path), "RUNNER_TEMP": tmp}
                if extra_env:
                    env.update(extra_env)
                with patch.dict(os.environ, env, clear=False), \
                     patch("sys.argv", ["promotion.py", operation]), \
                     patch.object(p.release, "repo_state", return_value=(COMMIT, "t", True)), \
                     patch.object(p.release, "read_versions", return_value=[VERSION]), \
                     patch.object(p, "check_ci") as check_ci, \
                     patch.object(p, "api", return_value=[]), \
                     patch.object(p, "prepare_artifact", return_value=prepare_id) as prep, \
                     patch.object(p, "recovery_artifact", return_value=recover_pair) as rec, \
                     patch.object(p, "verify", return_value="sha256:idx") as ver:
                    p.main()
                out = output_path.read_text(encoding="utf-8") if output_path.exists() else ""
                return out, check_ci, prep, rec, ver

        out, check_ci, prep, rec, ver = run_main("preflight", PREPARE)
        check_ci.assert_called_once_with(COMMIT, VERSION, include_integration=False)
        self.assertEqual("", out)
        prep.assert_not_called()
        rec.assert_not_called()

        out, check_ci, prep, rec, ver = run_main("recheck", PREPARE)
        check_ci.assert_called_once_with(COMMIT, VERSION, include_integration=True)
        self.assertEqual("", out)

        out, check_ci, prep, rec, ver = run_main("preflight", PUBLISH)
        check_ci.assert_called_once_with(COMMIT, VERSION, include_integration=True)
        prep.assert_called_once_with("100", VERSION, COMMIT)
        self.assertEqual("artifact=42\nartifact_run=100\n", out)

        rec_inputs = {**PUBLISH, "mode": "recover", "original_run": "200"}
        out, check_ci, prep, rec, ver = run_main("preflight", rec_inputs)
        check_ci.assert_called_once_with(COMMIT, VERSION, include_integration=True)
        rec.assert_called_once_with("200", VERSION, COMMIT, CHECKSUM)
        self.assertEqual("artifact=42\nartifact_run=100\n", out)

        verify_env = {"ORIGINAL_ARTIFACT": "42", "ORIGINAL_ARTIFACT_RUN": "100", "EXPECTED_CHECKSUM": CHECKSUM}
        out, check_ci, prep, rec, ver = run_main("verify", PUBLISH, verify_env)
        check_ci.assert_called_once_with(COMMIT, VERSION, include_integration=True)
        ver.assert_called_once()
        self.assertEqual("index=sha256:idx\n", out)

        for key in verify_env:
            with self.subTest(changed=key), self.assertRaisesRegex(p.release.CheckError, "changed"):
                run_main("verify", PUBLISH, {**verify_env, key: "wrong"})

    def test_release_workflow_preserves_gates_and_artifact_reuse(self):
        workflow = (p.release.ROOT / ".github/workflows/nuget.yml").read_text(encoding="utf-8")
        self.assertIn("name: Release\n", workflow)
        self.assertIn("options: [rehearse, prepare, login, publish, recover]", workflow)
        self.assertIn("if: inputs.mode == 'login'", workflow)
        self.assertIn('python3 tools/release/ci_inputs.py --output "$RUNNER_TEMP"', workflow)
        self.assertIn('private_rehearsal.py prepare --staging "$RUNNER_TEMP/rehearsal" --managed "$RUNNER_TEMP/managed"', workflow)
        self.assertIn('--multi "$RUNNER_TEMP/multi"', workflow)
        self.assertNotIn("docker build", workflow)
        self.assertLess(workflow.index("multiarch.py build"), workflow.index("private_rehearsal.py prepare"))
        self.assertIn('private_rehearsal.py verify --staging "$RUNNER_TEMP/rehearsal"', workflow)
        self.assertIn('private_rehearsal.py self-test --staging "$RUNNER_TEMP/rehearsal"', workflow)
        self.assertNotIn("--managed", workflow.split("private_rehearsal.py verify", 1)[1])
        self.assertIn("python3 tools/release/qualify.py", workflow)
        self.assertIn("python3 tools/release/promotion.py recheck", workflow)
        self.assertIn("run-id: ${{ needs.build.outputs.artifact_run }}", workflow)
        self.assertIn("ORIGINAL_ARTIFACT_RUN: ${{ needs.build.outputs.artifact_run }}", workflow)
        self.assertIn("name: release-source-${{ github.sha }}", workflow)
        self.assertNotIn("candidate-${{ matrix.rid }}", workflow)
        self.assertNotIn("dotnet run --file tests/native/archive.cs", workflow)
