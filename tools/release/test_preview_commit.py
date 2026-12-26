import base64
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import preview_commit


REPOSITORY = "tombiddulph/servicebus-lite"
VERSION = "0.2.0-preview.1"
BRANCH = "preview/0.2.0-preview.1-123"
SHA = "a" * 40


class PreviewCommitTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = Path(self.temp.name)
        self.git("init", "-q")
        self.git("config", "user.name", "Test")
        self.git("config", "user.email", "test@example.com")
        (self.repo / "modified.txt").write_text("before\n")
        self.git("add", ".")
        self.git("commit", "--no-gpg-sign", "-qm", "base")
        self.base = self.git("rev-parse", "HEAD")

    def git(self, *args):
        return subprocess.check_output(
            ["git", *args], cwd=self.repo, text=True
        ).strip()

    def stage_changes(self):
        (self.repo / "modified.txt").write_text("after\n")
        (self.repo / "new.txt").write_text("new\n")
        self.git("add", "modified.txt", "new.txt")

    def responses(self, *, verified=True, tree=None, parent=None, head=SHA):
        return [
            {},
            {"data": {"createCommitOnBranch": {"commit": {"oid": SHA}}}},
            {
                "commit": {
                    "verification": {"verified": verified},
                    "tree": {"sha": tree or self.git("write-tree")},
                },
                "parents": [{"sha": parent or self.base}],
            },
            {"object": {"sha": head}},
        ]

    def create(self):
        return preview_commit.create(
            self.repo, REPOSITORY, BRANCH, self.base, VERSION
        )

    def test_creates_signed_commit_from_staged_files(self):
        self.stage_changes()
        with patch.object(preview_commit, "gh", side_effect=self.responses()) as gh:
            self.assertEqual(self.create(), SHA)

        self.assertEqual(gh.call_count, 4)
        self.assertEqual(gh.call_args_list[0].args, (f"repos/{REPOSITORY}/git/refs",))
        self.assertEqual(
            gh.call_args_list[0].kwargs["payload"],
            {"ref": f"refs/heads/{BRANCH}", "sha": self.base},
        )
        graphql = gh.call_args_list[1]
        self.assertEqual(graphql.args, ("graphql",))
        payload = graphql.kwargs["payload"]
        self.assertIn("createCommitOnBranch", payload["query"])
        commit = payload["variables"]["input"]
        self.assertEqual(commit["branch"], {
            "repositoryNameWithOwner": REPOSITORY, "branchName": BRANCH,
        })
        self.assertEqual(commit["expectedHeadOid"], self.base)
        additions = {
            item["path"]: base64.b64decode(item["contents"])
            for item in commit["fileChanges"]["additions"]
        }
        self.assertEqual(additions, {"modified.txt": b"after\n", "new.txt": b"new\n"})
        self.assertEqual(gh.call_args_list[2].args, (f"repos/{REPOSITORY}/commits/{SHA}",))
        self.assertEqual(
            gh.call_args_list[3].args, (f"repos/{REPOSITORY}/git/ref/heads/{BRANCH}",)
        )

    def test_rejects_invalid_commit_or_moved_head(self):
        self.stage_changes()
        cases = (
            {"verified": False},
            {"tree": "b" * 40},
            {"parent": "c" * 40},
            {"head": "d" * 40},
        )
        for case in cases:
            with self.subTest(case=case):
                with patch.object(preview_commit, "gh", side_effect=self.responses(**case)):
                    with self.assertRaises(ValueError):
                        self.create()

    def test_rejects_empty_diff(self):
        with patch.object(preview_commit, "gh") as gh:
            with self.assertRaises(ValueError):
                self.create()
            gh.assert_not_called()

    def test_rejects_deleted_file(self):
        self.git("rm", "-q", "modified.txt")
        with patch.object(preview_commit, "gh") as gh:
            with self.assertRaises(ValueError):
                self.create()
            gh.assert_not_called()


if __name__ == "__main__":
    unittest.main()
