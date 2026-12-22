import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import promotion as p


COMMIT = "1" * 40
VERSION = "0.1.0-preview.1"
DIGEST = "2" * 64
INDEX = "sha256:" + "3" * 64


class PromotionTests(unittest.TestCase):
    def test_only_six_destinations(self):
        for registry in [*p.TARGETS, "untrusted"]:
            for artifact in ("tool", "aspire", "image", "other"):
                args = (registry, artifact, VERSION, COMMIT, DIGEST, INDEX if artifact == "image" else "")
                if ((registry in ("nuget", "github-packages") and artifact in ("tool", "aspire"))
                        or (registry in ("ghcr", "dockerhub") and artifact == "image")):
                    self.assertEqual(json.loads(p.statement(*args))["destination"], p.TARGETS[registry])
                else:
                    with self.assertRaises(p.release.CheckError):
                        p.statement(*args)

    def test_image_requires_index_and_exact_hash(self):
        for digest, index in [(DIGEST, ""), (DIGEST, INDEX + "\n"), ("*", INDEX), (DIGEST, "latest")]:
            with self.assertRaises(p.release.CheckError):
                p.statement("ghcr", "image", VERSION, COMMIT, digest, index)

    def test_owner_signature_bound_to_registry_and_bytes(self):
        with tempfile.TemporaryDirectory() as tmp:
            key = Path(tmp) / "test"
            subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", key], check=True)
            signer = "tombiddulph " + key.with_suffix(".pub").read_text().strip()
            text = p.statement("nuget", "tool", VERSION, COMMIT, DIGEST, "")
            result = subprocess.run(["ssh-keygen", "-Y", "sign", "-f", key, "-n", p.NAMESPACE],
                                    input=text, capture_output=True, text=True, check=True)
            with patch.object(p, "SIGNER", signer):
                p.verify_signature(text, result.stdout)
                for changed in (text.replace(DIGEST, "a" * 64), text.replace(COMMIT, "b" * 40),
                                p.statement("github-packages", "tool", VERSION, COMMIT, DIGEST, "")):
                    with self.assertRaises(subprocess.CalledProcessError):
                        p.verify_signature(changed, result.stdout)

    def test_no_statement_on_failed_gate(self):
        args = p.argparse.Namespace(staging=None, approvals=None, evidence=None, approval_record_config=None)
        with patch.object(p.release, "gate_staging", return_value=["blocked"]), patch("sys.stdout", new=io.StringIO()) as out:
            with self.assertRaises(p.release.CheckError):
                p.prepare(args, VERSION, COMMIT)
            self.assertEqual("", out.getvalue())

    def test_download_requires_https_and_no_redirect_or_changed_bytes(self):
        with patch.object(p.subprocess, "run") as run:
            for url in ("file:///tmp/file", "http://example.org", "https://user:pass@example.org", 'https://a/"'):
                with self.assertRaises(p.release.CheckError):
                    p.download(url, None, DIGEST)
            run.assert_not_called()
            with tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / "file"
                path.write_bytes(b"demo")
                run.return_value.returncode = 0
                for code in ("302", "200"):
                    run.return_value.stdout = code
                    with self.assertRaises(p.release.CheckError):
                        p.download("https://example.org/file", path, DIGEST)
                p.download("https://example.org/file", path, p.release.sha256_file(path))

    def test_wrong_dispatch_fails_before_credentials(self):
        env = dict(GITHUB_REPOSITORY_ID="1507281708", GITHUB_ACTOR_ID="16706554",
                   GITHUB_EVENT_NAME="workflow_dispatch", GITHUB_RUN_ATTEMPT="1",
                   GITHUB_REF="refs/heads/main", GITHUB_SHA=COMMIT)
        for key in env:
            with patch.dict(os.environ, {**env, key: "other"}, clear=True):
                with self.assertRaises(p.release.CheckError):
                    p.receive(VERSION, COMMIT)

    def test_ci_requires_all_lanes_on_current_commit(self):
        jobs = {
            1: ["dotnet", "Java SDK live suite", "Python SDK smoke", "JavaScript SDK smoke", "Go SDK smoke"],
            2: [f"{job} integration (x64)" for job in ["oci", "browser", "aspire", "masstransit"]],
            3: [f"{job} integration (arm64)" for job in ["oci", "browser", "aspire", "conformance"]],
        }

        def api(cmd):
            path = cmd[-1]
            if path.endswith("commits/main"):
                return json.dumps({"sha": COMMIT})
            if "workflows/" in path:
                ids = [1] if "test.yml" in path else [2, 3]
                return json.dumps({"workflow_runs": [
                    {"id": i, "head_repository": {"id": 1507281708}, "head_sha": COMMIT, "conclusion": "success"}
                    for i in ids]})
            return json.dumps({"jobs": [{"name": j, "conclusion": "success"} for j in jobs[int(path.split("/")[-2])]]})

        with patch.object(p.subprocess, "check_output", side_effect=api):
            p.check_ci(COMMIT)
            jobs[3].pop()
            with self.assertRaises(p.release.CheckError):
                p.check_ci(COMMIT)
            with self.assertRaises(p.release.CheckError):
                p.check_ci("a" * 40)
