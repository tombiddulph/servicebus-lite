from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import github_release
import promotion as p


COMMIT = "1" * 40
VERSION = "0.1.0"
ENV = dict(GITHUB_REPOSITORY_ID="1507281708", GITHUB_ACTOR_ID="16706554",
           GITHUB_EVENT_NAME="workflow_dispatch", GITHUB_RUN_ATTEMPT="1",
           GITHUB_REF="refs/heads/main", GITHUB_SHA=COMMIT)
PUBLISH = dict(mode="publish", confirmed="true", version=VERSION)


class PromotionTests(unittest.TestCase):
    def test_recovery_requires_explicit_approved_inputs_and_never_rebuilds(self):
        inputs = dict(PUBLISH, mode="recover", original_run="123", checksum="b"*64)
        for op in ("preflight", "verify"):
            p.check_dispatch(ENV, inputs, VERSION, COMMIT, op)
        for change in ({"original_run": ""}, {"original_run": "../1"}, {"checksum": "b"*63},
                       {"mode": "publish"}, {"confirmed": "false"}, {"version": "0.1.1"}):
            with self.subTest(change=change), self.assertRaises(p.release.CheckError):
                p.check_dispatch(ENV, {**inputs, **change}, VERSION, COMMIT, "verify")
        with self.assertRaises(p.release.CheckError):
            p.check_dispatch(ENV, inputs, VERSION, COMMIT, "bundle")
        with self.assertRaises(p.release.CheckError):
            p.check_dispatch({**ENV, "GITHUB_RUN_ATTEMPT": "2"}, inputs, VERSION, COMMIT, "verify")

    def test_recovery_only_accepts_unique_live_artifact_of_failed_same_sha_publish(self):
        run = dict(head_sha=COMMIT, head_branch="main", run_attempt=1, actor={"id": 16706554},
                   head_repository={"id": 1507281708}, event="workflow_dispatch",
                   path=".github/workflows/nuget.yml", display_title=f"publish / {VERSION}",
                   status="completed", conclusion="failure")
        jobs = [dict(name=n, conclusion="success") for n in
                ("preflight", "Approve public candidate and registry pipeline", "build")]
        artifact = dict(name=f"release-{COMMIT}", id=42, expired=False)
        def check(source=run, approved=jobs, artifacts=(artifact,)):
            responses = {"actions/runs/123": source, "actions/runs/123/jobs?per_page=100": {"jobs": approved},
                         "actions/runs/123/artifacts?per_page=100": {"artifacts": artifacts}}
            with patch.object(p, "api", side_effect=responses.__getitem__):
                return p.recovery_artifact("123", VERSION, COMMIT)
        self.assertEqual("42", check())
        for key in run:
            with self.subTest(key=key), self.assertRaises(p.release.CheckError):
                check({**run, key: {"id": 0} if key in ("actor", "head_repository") else "wrong"})
        for change in (dict(approved=jobs[1:]), dict(artifacts=[]), dict(artifacts=[artifact]*2),
                       dict(artifacts=[dict(artifact, expired=True)])):
            with self.assertRaises(p.release.CheckError):
                check(**change)

    def test_only_fresh_owner_dispatch_on_main(self):
        p.check_dispatch(ENV, PUBLISH, VERSION, COMMIT, "verify")
        for key in ENV:
            with self.subTest(key=key), self.assertRaises(p.release.CheckError):
                p.check_dispatch({**ENV, key: "wrong"}, PUBLISH, VERSION, COMMIT, "verify")

    def test_rehearsal_cannot_promote(self):
        p.check_dispatch(ENV, {"mode": "rehearse"}, VERSION, COMMIT, "bundle")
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
            self.assertEqual(len(assets), 14)
            self.assertNotIn(f"servicebus-lite-{VERSION}-osx-arm64.tar.gz", assets)
            self.assertIn(f"servicebus-lite-{VERSION}-explorer.zip", assets)
            self.assertIn(f"servicebus-lite-{VERSION}-win-arm64.zip", assets)
            self.assertIn(f"ServiceBusLite.Testing.{VERSION}.nupkg", assets)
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
                matrix = p.native_matrix(version)["include"]
                self.assertCountEqual([job["rid"] for job in matrix], rids)
                self.assertEqual(len(p.filenames(version)), len(rids) + 9)
                self.assertEqual(f"servicebus-lite-{version}-osx-arm64.tar.gz" in p.filenames(version),
                                 "osx-arm64" in rids)

    def test_ci_requires_every_lane_on_current_commit(self):
        jobs = {
            1: ["dotnet", "Java SDK live suite", "Python SDK smoke", "JavaScript SDK smoke", "Go SDK smoke", "Rust SDK smoke"],
            2: [f"{job} integration (x64)" for job in ["oci", "browser", "aspire", "masstransit"]],
            3: [f"{job} integration (arm64)" for job in ["oci", "browser", "aspire", "conformance"]],
            4: [f"Native AOT ({rid})" for rid in ("linux-x64", "linux-arm64", "osx-arm64", "win-x64", "win-arm64")],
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
            mac = "Native AOT (osx-arm64)"
            for status in (None, "failure", "cancelled"):
                conclusions[4] = conclusions[mac] = status
                p.check_ci(COMMIT, VERSION)
                with self.assertRaisesRegex(p.release.CheckError, "native-aot"):
                    p.check_ci(COMMIT, "0.1.1")
                for name in set(jobs[4]) - {mac}:
                    conclusions[name] = status
                    with self.assertRaisesRegex(p.release.CheckError, "native-aot"):
                        p.check_ci(COMMIT, VERSION)
                    del conclusions[name]
            conclusions.clear()
            # A missing platform cannot be supplied by a different push run.
            jobs[5] = jobs[4].copy()
            for name in jobs[5]:
                jobs[4].remove(name)
                with self.subTest(name=name), self.assertRaisesRegex(p.release.CheckError, "native-aot"):
                    p.check_ci(COMMIT, "0.1.1" if name == mac else VERSION)
                jobs[4].append(name)
            rust = jobs[1].pop()
            with self.assertRaises(p.release.CheckError):
                p.check_ci(COMMIT, VERSION)
            jobs[1].append(rust)
            jobs[3].pop()
            with self.assertRaises(p.release.CheckError):
                p.check_ci(COMMIT, VERSION)
            with self.assertRaises(p.release.CheckError):
                p.check_ci("a" * 40, VERSION)
