#!/usr/bin/env python3
"""Unit tests for artifact_retention.py (offline, mocked GitHub API)."""

import contextlib
import importlib.util
import io
import json
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs, urlparse

SCRIPT = Path(__file__).with_name("artifact_retention.py")
SPEC = importlib.util.spec_from_file_location("artifact_retention", SCRIPT)
retention = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(retention)

REPO = retention.REPOSITORY
REPO_ID = retention.REPOSITORY_ID
TEST = retention.TEST_WORKFLOW
NATIVE = retention.NATIVE_WORKFLOW
RELEASE = retention.RELEASE_WORKFLOW
NATIVE_NAMES = tuple(f"native-{rid}" for rid in retention.NATIVE_RIDS)
ENV = {
    "GITHUB_REPOSITORY_ID": str(REPO_ID),
    "GITHUB_REPOSITORY": REPO,
    "GITHUB_REF": "refs/heads/main",
    "GITHUB_EVENT_NAME": "schedule",
    "GITHUB_ACTOR_ID": "16706554",
}
SHA1 = "1" * 40
SHA2 = "2" * 40
SHA3 = "3" * 40


class FakeClient:
    def __init__(self, artifacts=(), runs=None, pulls=None, main_sha=SHA3,
                 fail_get=None, fail_delete_after=None):
        self.artifacts = list(artifacts)
        self.runs = runs or {}
        self.pulls = pulls or {}
        self.main_sha = main_sha
        self.fail_get = set(fail_get or ())
        self.fail_delete_after = fail_delete_after
        self.get_calls = []
        self.delete_calls = []
        self.deleted = []
        self.delete_attempts = 0

    def get(self, path):
        self.get_calls.append(path)
        if path in self.fail_get:
            raise retention.CleanupError(f"injected read failure: {path}")
        parsed = urlparse("https://api.github.com/" + path)
        api_path = parsed.path.lstrip("/")
        if api_path == f"repos/{REPO}/commits/main":
            return {"sha": self.main_sha}
        if api_path == f"repos/{REPO}/actions/artifacts":
            query = parse_qs(parsed.query)
            page = int(query.get("page", ["1"])[0])
            total = len(self.artifacts)
            start = (page - 1) * 100
            return {"total_count": total, "artifacts": self.artifacts[start:start + 100]}
        prefix = f"repos/{REPO}/actions/runs/"
        if api_path.startswith(prefix):
            run_id = int(api_path[len(prefix):])
            return self.runs[run_id]
        prefix = f"repos/{REPO}/pulls/"
        if api_path.startswith(prefix):
            number = int(api_path[len(prefix):])
            return self.pulls[number]
        raise AssertionError(f"unexpected API path: {path}")

    def delete(self, path):
        self.delete_calls.append(path)
        self.delete_attempts += 1
        if self.fail_delete_after is not None and self.delete_attempts > self.fail_delete_after:
            raise retention.CleanupError(f"injected delete failure: {path}")
        artifact_id = int(path.rsplit("/", 1)[1])
        self.deleted.append(artifact_id)


class Builder:
    def __init__(self, main_sha=SHA3):
        self.artifacts = []
        self.runs = {}
        self.pulls = {}
        self.main_sha = main_sha
        self.next_artifact_id = 1000

    def artifact(self, name, run_id, *, expired=False, branch=None, sha=None,
                 repo_id=REPO_ID, created_at="2025-01-01T00:00:00Z", raw=None):
        if raw is None:
            raw = {
                "id": self.next_artifact_id,
                "name": name,
                "expired": expired,
                "created_at": created_at,
                "workflow_run": {
                    "id": run_id,
                    "repository_id": repo_id,
                    "head_branch": branch,
                    "head_sha": sha,
                },
            }
        self.next_artifact_id += 1
        self.artifacts.append(raw)
        return raw["id"]

    def run(self, run_id, path=TEST, event="push", branch="main", sha=SHA1,
            status="completed", conclusion="success",
            created_at="2025-01-01T00:00:00Z", attempt=1, pulls=()):
        raw = {
            "id": run_id,
            "repository": {"id": REPO_ID},
            "head_repository": {"id": REPO_ID},
            "path": path,
            "event": event,
            "status": status,
            "conclusion": conclusion,
            "head_branch": branch,
            "head_sha": sha,
            "run_attempt": attempt,
            "created_at": created_at,
            "pull_requests": [{"number": number} for number in pulls],
        }
        self.runs[run_id] = raw
        return raw

    def main_set(self, run_id, workflow, sha, second, *, names=None,
                 conclusion="success", status="completed", expired=(),
                 branch="main", event="push", path=None, created_at=None):
        path = path or (TEST if workflow == "test" else NATIVE)
        created = created_at or f"2025-01-01T00:00:{second:02d}Z"
        self.run(run_id, path=path, event=event, branch=branch, sha=sha,
                 status=status, conclusion=conclusion, created_at=created)
        if names is None:
            names = ["managed"] if workflow == "test" else list(NATIVE_NAMES)
        ids = []
        for name in names:
            ids.append(self.artifact(name, run_id, expired=name in expired,
                                     branch=branch, sha=sha, created_at=created))
        return ids

    def client(self, **kwargs):
        return FakeClient(self.artifacts, self.runs, self.pulls,
                          main_sha=self.main_sha, **kwargs)


def run_cleanup(client, **kwargs):
    kwargs.setdefault("max_pages", 20)
    kwargs.setdefault("max_delete", 100)
    kwargs.setdefault("max_run_lookups", 500)
    with contextlib.redirect_stdout(io.StringIO()):
        return retention.cleanup(ENV, client, **kwargs)


def closed_pr_builder(*, state="closed", status="completed", conclusion="success",
                      names=("broker-1",), attempt=1, pulls=(7,), run_id=50):
    builder = Builder()
    builder.run(run_id, path=TEST, event="pull_request", branch="feature",
                sha=SHA1, status=status, conclusion=conclusion, attempt=attempt,
                pulls=pulls)
    for name in names:
        builder.artifact(name, run_id, branch="feature", sha=SHA1)
    builder.pulls[7] = {"number": 7, "state": state}
    return builder


class TrustedEnvTests(unittest.TestCase):
    def test_only_schedule_or_owner_dispatch_on_main_is_allowed(self):
        builder = Builder()
        for changes in (
            {"GITHUB_REPOSITORY_ID": "1"},
            {"GITHUB_REPOSITORY": "other/repo"},
            {"GITHUB_REF": "refs/heads/feature"},
            {"GITHUB_EVENT_NAME": "pull_request"},
            {"GITHUB_EVENT_NAME": "workflow_dispatch", "GITHUB_ACTOR_ID": "42"},
        ):
            env = dict(ENV, **changes)
            client = builder.client()
            with self.assertRaises(retention.CleanupError):
                retention.cleanup(env, client)
            self.assertEqual(client.get_calls, [])
            self.assertEqual(client.delete_calls, [])

        owner_dispatch = dict(ENV, GITHUB_EVENT_NAME="workflow_dispatch")
        owner_dispatch["GITHUB_ACTOR_ID"] = str(retention.OWNER_ID)
        with contextlib.redirect_stdout(io.StringIO()):
            result = retention.cleanup(owner_dispatch, builder.client())
        self.assertTrue(result["dry_run"])
        self.assertEqual(result["deleted"], [])


class PullRequestCleanupTests(unittest.TestCase):
    def test_completed_closed_pr_deletes_only_attempt_artifacts(self):
        builder = closed_pr_builder(attempt=2, names=(
            "broker-1", "broker-2", "broker-0", "broker-linux-x64", "managed",
            "metrics-linux-x64",
        ))
        client = builder.client()
        result = run_cleanup(client, dry_run=False)
        self.assertEqual(len(result["deleted"]), 2)
        self.assertEqual({item.name for item in result["deleted"]}, {"broker-1", "broker-2"})
        self.assertEqual(len(client.deleted), 2)

    def test_failed_or_cancelled_completed_closed_pr_is_cleaned(self):
        for conclusion in ("failure", "cancelled", "timed_out"):
            builder = closed_pr_builder(conclusion=conclusion)
            result = run_cleanup(builder.client(), dry_run=False)
            self.assertEqual(len(result["deleted"]), 1, conclusion)

    def test_open_pr_or_active_run_is_protected(self):
        for builder in (
            closed_pr_builder(state="open"),
            closed_pr_builder(status="in_progress", conclusion=None),
            closed_pr_builder(status="queued", conclusion=None),
        ):
            client = builder.client()
            result = run_cleanup(client, dry_run=False)
            self.assertEqual(result["deleted"], [])
            self.assertEqual(client.delete_calls, [])

    def test_ambiguous_or_invalid_pr_artifacts_are_protected(self):
        variants = []
        variants.append(closed_pr_builder(names=("broker-1", "broker-1")))
        variants.append(closed_pr_builder(attempt=1, names=("broker-2",)))
        variants.append(closed_pr_builder(pulls=()))
        variants.append(closed_pr_builder(pulls=(7, 8)))
        builder = closed_pr_builder()
        builder.pulls[7] = {"number": 8, "state": "closed"}
        variants.append(builder)
        builder = closed_pr_builder()
        builder.artifacts[0]["workflow_run"]["repository_id"] = 1
        variants.append(builder)
        builder = closed_pr_builder()
        builder.artifacts[0]["workflow_run"]["head_sha"] = SHA2
        variants.append(builder)
        builder = closed_pr_builder()
        del builder.artifacts[0]["workflow_run"]["head_branch"]
        variants.append(builder)
        builder = closed_pr_builder()
        del builder.artifacts[0]["workflow_run"]
        variants.append(builder)
        builder = closed_pr_builder()
        builder.runs[50]["pull_requests"] = "bad"
        variants.append(builder)
        for index, builder in enumerate(variants):
            with self.subTest(index=index):
                client = builder.client()
                result = run_cleanup(client, dry_run=False)
                self.assertEqual(result["deleted"], [])
                self.assertEqual(client.delete_calls, [])

    def test_expired_or_unknown_workflow_is_protected(self):
        builder = closed_pr_builder(attempt=2, names=("broker-1", "broker-2"))
        builder.artifacts[0]["expired"] = True
        result = run_cleanup(builder.client(), dry_run=False)
        self.assertEqual({item.name for item in result["deleted"]}, {"broker-2"})

        builder = closed_pr_builder()
        builder.runs[50]["path"] = RELEASE
        result = run_cleanup(builder.client(), dry_run=False)
        self.assertEqual(result["deleted"], [])


class MainCleanupTests(unittest.TestCase):
    def pair(self, builder, test_id=200, native_id=201, sha=SHA2, second=10):
        builder.main_set(test_id, "test", sha, second)
        builder.main_set(native_id, "native", sha, second + 1)

    def test_superseded_sets_deleted_after_newer_complete_same_sha_pair(self):
        builder = Builder()
        old_test = builder.main_set(100, "test", SHA1, 0, names=["managed", "broker-1"])
        old_native = builder.main_set(101, "native", SHA1, 1, names=[
            *NATIVE_NAMES, "metrics-linux-x64", "broker-linux-x64",
        ])
        newest = []
        newest.extend(builder.main_set(200, "test", SHA2, 10))
        newest.extend(builder.main_set(201, "native", SHA2, 11))
        # The newest complete pair is kept; the old SHA1 pair is deleted.
        client = builder.client()
        result = run_cleanup(client, dry_run=False)
        deleted_names = {item.name for item in result["deleted"]}
        self.assertEqual(deleted_names, {"managed", "native-linux-x64",
                                         "native-linux-arm64", "native-win-x64",
                                         "native-win-arm64", "native-osx-arm64"})
        deleted_ids = {item.artifact_id for item in result["deleted"]}
        # main-push broker-1, metrics-rid and native manual broker-rid remain.
        self.assertNotIn(old_test[1], deleted_ids)
        self.assertNotIn(old_native[5], deleted_ids)
        self.assertNotIn(old_native[6], deleted_ids)
        self.assertTrue(set(old_test) - {old_test[1]} <= deleted_ids)
        self.assertTrue(set(old_native[:5]) <= deleted_ids)
        self.assertFalse(set(newest) & deleted_ids)

    def test_newer_requirement_needs_both_workflows_same_sha_complete(self):
        cases = []
        # Only a newer Test push.
        builder = Builder()
        builder.main_set(100, "test", SHA1, 0)
        builder.main_set(101, "native", SHA1, 1)
        builder.main_set(200, "test", SHA2, 10)
        cases.append(builder)
        # Newer Native set misses a platform.
        builder = Builder()
        builder.main_set(100, "test", SHA1, 0)
        builder.main_set(101, "native", SHA1, 1)
        builder.main_set(200, "test", SHA2, 10)
        builder.main_set(201, "native", SHA2, 11, names=list(NATIVE_NAMES[:-1]))
        cases.append(builder)
        # Newer Native set has an expired platform.
        builder = Builder()
        builder.main_set(100, "test", SHA1, 0)
        builder.main_set(101, "native", SHA1, 1)
        builder.main_set(200, "test", SHA2, 10)
        builder.main_set(201, "native", SHA2, 11, expired={"native-linux-x64"})
        cases.append(builder)
        # Newer runs are on different SHAs.
        builder = Builder()
        builder.main_set(100, "test", SHA1, 0)
        builder.main_set(101, "native", SHA1, 1)
        builder.main_set(200, "test", SHA2, 10)
        builder.main_set(201, "native", SHA3, 11)
        cases.append(builder)
        # Newer Test failed or active.
        for status, conclusion in (("completed", "failure"), ("in_progress", None)):
            builder = Builder()
            builder.main_set(100, "test", SHA1, 0)
            builder.main_set(101, "native", SHA1, 1)
            builder.main_set(200, "test", SHA2, 10, status=status, conclusion=conclusion)
            builder.main_set(201, "native", SHA2, 11)
            cases.append(builder)
        # Newer pair has an additional unknown native name (ambiguous set).
        builder = Builder()
        builder.main_set(100, "test", SHA1, 0)
        builder.main_set(101, "native", SHA1, 1)
        builder.main_set(200, "test", SHA2, 10)
        builder.main_set(201, "native", SHA2, 11, names=[*NATIVE_NAMES, "native-future"])
        cases.append(builder)
        # Newer duplicate complete Test run at the same SHA is ambiguous.
        builder = Builder()
        builder.main_set(100, "test", SHA1, 0)
        builder.main_set(101, "native", SHA1, 1)
        builder.main_set(200, "test", SHA2, 10)
        builder.main_set(202, "test", SHA2, 12)
        builder.main_set(201, "native", SHA2, 11)
        cases.append(builder)
        for index, builder in enumerate(cases):
            with self.subTest(index=index):
                client = builder.client()
                result = run_cleanup(client, dry_run=False)
                self.assertEqual(result["deleted"], [])
                self.assertEqual(client.delete_calls, [])

    def test_incomplete_or_ambiguous_old_set_is_protected(self):
        builder = Builder()
        # Old managed is complete; old native misses one platform.
        builder.main_set(100, "test", SHA1, 0)
        builder.main_set(101, "native", SHA1, 1, names=list(NATIVE_NAMES[:-1]))
        self.pair(builder)
        result = run_cleanup(builder.client(), dry_run=False)
        self.assertEqual({item.name for item in result["deleted"]}, {"managed"})

        builder = Builder()
        builder.main_set(100, "test", SHA1, 0)
        builder.main_set(101, "native", SHA1, 1, names=[*NATIVE_NAMES, "native-linux-x64"])
        self.pair(builder)
        result = run_cleanup(builder.client(), dry_run=False)
        self.assertEqual({item.name for item in result["deleted"]}, {"managed"})

        builder = Builder()
        builder.main_set(100, "test", SHA1, 0)
        builder.main_set(101, "native", SHA1, 1, expired={"native-linux-x64"})
        self.pair(builder)
        result = run_cleanup(builder.client(), dry_run=False)
        self.assertEqual({item.name for item in result["deleted"]}, {"managed"})

    def test_current_and_newest_are_protected(self):
        # Current branch tip old SHA is protected even with a newer pair.
        builder = Builder(main_sha=SHA1)
        builder.main_set(100, "test", SHA1, 0)
        builder.main_set(101, "native", SHA1, 1)
        self.pair(builder)
        result = run_cleanup(builder.client(), dry_run=False)
        self.assertEqual(result["deleted"], [])

        # Current tip pointing at the newest pair keeps that pair; old set goes.
        builder = Builder(main_sha=SHA2)
        builder.main_set(100, "test", SHA1, 0)
        builder.main_set(101, "native", SHA1, 1)
        builder.main_set(200, "test", SHA2, 10)
        builder.main_set(201, "native", SHA2, 11)
        result = run_cleanup(builder.client(), dry_run=False)
        self.assertEqual(len(result["deleted"]), 6)

        # A newer complete Test-only push is still protected as newest Test.
        builder = Builder(main_sha="4" * 40)
        builder.main_set(100, "test", SHA1, 0)
        builder.main_set(101, "native", SHA1, 1)
        self.pair(builder)
        builder.main_set(300, "test", SHA3, 30)
        result = run_cleanup(builder.client(), dry_run=False)
        deleted_runs = {item.run_id for item in result["deleted"]}
        self.assertNotIn(300, deleted_runs)
        self.assertIn(100, deleted_runs)

    def test_release_bundles_and_other_names_are_never_deleted(self):
        builder = Builder()
        builder.main_set(90, "test", SHA1, 0, path=RELEASE, names=["managed"])
        builder.main_set(91, "native", SHA1, 0, path=RELEASE, names=list(NATIVE_NAMES))
        builder.main_set(92, "test", SHA1, 0, event="workflow_dispatch",
                         names=["broker-1", "managed"])
        builder.main_set(93, "native", SHA1, 0, event="workflow_dispatch",
                         names=["broker-linux-x64", "native-linux-x64"])
        builder.main_set(100, "test", SHA1, 0, names=[
            "broker-1", "release-abc", "release-source-abc", "candidate-linux-x64",
            "metrics-linux-x64", "managed-copy",
        ])
        builder.main_set(101, "native", SHA1, 1, names=[
            "metrics-linux-x64", "broker-linux-x64",
        ])
        self.pair(builder)
        client = builder.client()
        result = run_cleanup(client, dry_run=False)
        self.assertEqual(result["deleted"], [])
        self.assertEqual(client.delete_calls, [])

    def test_invalid_metadata_or_unknown_workflow_names_are_protected(self):
        builder = Builder()
        builder.main_set(100, "test", SHA1, 0)
        builder.main_set(101, "native", SHA1, 1)
        # Invalid metadata on one native artifact protects that whole run.
        builder.artifacts[1]["workflow_run"]["repository_id"] = 1
        self.pair(builder)
        result = run_cleanup(builder.client(), dry_run=False)
        self.assertEqual({item.name for item in result["deleted"]}, {"managed"})

        builder = Builder()
        builder.main_set(100, "test", SHA1, 0, path=".github/workflows/other.yml")
        builder.main_set(101, "native", SHA1, 1, names=["native-future"])
        self.pair(builder)
        result = run_cleanup(builder.client(), dry_run=False)
        self.assertEqual(result["deleted"], [])

    def test_bounded_deletion_and_dry_run(self):
        builder = Builder()
        builder.main_set(100, "test", SHA1, 0)
        builder.main_set(101, "native", SHA1, 1)
        self.pair(builder)
        client = builder.client()
        result = run_cleanup(client, dry_run=True, max_delete=2)
        self.assertEqual(result["deleted"], [])
        self.assertEqual(client.delete_calls, [])
        self.assertEqual(len(result["selected"]), 2)
        self.assertEqual(result["deferred"], 4)
        self.assertTrue(all(item.artifact_id for item in result["selected"]))

        client = builder.client()
        result = run_cleanup(client, dry_run=False, max_delete=2)
        self.assertEqual(len(result["deleted"]), 2)
        self.assertEqual(len(client.deleted), 2)
        self.assertEqual(result["deferred"], 4)

    def test_inventory_scan_and_run_lookup_bounds_fail_closed(self):
        builder = Builder()
        for index in range(205):
            builder.artifact(f"other-{index}", 900 + index, branch="main", sha=SHA1)
        self.pair(builder)
        client = builder.client()
        with self.assertRaises(retention.CleanupError):
            run_cleanup(client, max_pages=1)
        self.assertEqual(client.delete_calls, [])

        builder = Builder()
        builder.main_set(100, "test", SHA1, 0)
        builder.main_set(101, "test", SHA2, 1)
        builder.main_set(102, "native", SHA2, 2)
        client = builder.client()
        with self.assertRaises(retention.CleanupError):
            run_cleanup(client, max_run_lookups=1)
        self.assertEqual(client.delete_calls, [])

    def test_multi_page_inventory_is_read_completely(self):
        builder = Builder()
        for index in range(150):
            builder.artifact(f"other-{index}", 900 + index, branch="main", sha=SHA1)
        builder.main_set(100, "test", SHA1, 0)
        builder.main_set(101, "native", SHA1, 1)
        self.pair(builder)
        client = builder.client()
        result = run_cleanup(client, dry_run=False)
        self.assertEqual(len(result["deleted"]), 6)
        artifact_pages = [call for call in client.get_calls
                          if "/actions/artifacts?" in call]
        self.assertEqual(len(artifact_pages), 2)

    def test_stale_inventory_count_protects_main_sets(self):
        builder = Builder()
        builder.main_set(100, "test", SHA1, 0)
        builder.main_set(101, "native", SHA1, 1)
        self.pair(builder)
        client = builder.client()
        get = client.get

        def stale(path):
            data = get(path)
            if "/actions/artifacts?" in path:
                data["total_count"] += 1
            return data

        client.get = stale
        self.assertEqual(run_cleanup(client, dry_run=False)["deleted"], [])

    def test_read_failure_aborts_before_any_delete(self):
        builder = Builder()
        builder.main_set(100, "test", SHA1, 0)
        builder.main_set(101, "native", SHA1, 1)
        self.pair(builder)
        client = builder.client(fail_get={f"repos/{REPO}/actions/runs/200"})
        with self.assertRaises(retention.CleanupError):
            run_cleanup(client, dry_run=False)
        self.assertEqual(client.delete_calls, [])

    def test_delete_failure_stops_and_raises(self):
        builder = Builder()
        builder.main_set(100, "test", SHA1, 0)
        builder.main_set(101, "native", SHA1, 1)
        self.pair(builder)
        client = builder.client(fail_delete_after=1)
        with self.assertRaises(retention.CleanupError):
            run_cleanup(client, dry_run=False)
        self.assertEqual(len(client.delete_calls), 2)
        self.assertEqual(len(client.deleted), 1)

    def test_cli_defaults_to_dry_run_and_supports_apply(self):
        builder = Builder()
        closed = closed_pr_builder()
        client = FakeClient(closed.artifacts, closed.runs, closed.pulls, main_sha=SHA3)
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(retention.main(["--dry-run"], env=ENV, client=client), 0)
        self.assertEqual(client.delete_calls, [])
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(retention.main(["--apply"], env=ENV, client=client), 0)
        self.assertEqual(len(client.delete_calls), 1)

        bad_env = dict(ENV, GITHUB_REF="refs/heads/other")
        with contextlib.redirect_stdout(io.StringIO()), \
                contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(retention.main(["--dry-run"], env=bad_env, client=client), 1)

    def test_github_client_uses_gh_api(self):
        client = retention.GitHubClient()
        with patch("subprocess.check_output", return_value=json.dumps({"ok": True})) as call:
            self.assertEqual(client.get("repos/x/y"), {"ok": True})
            call.assert_called_once_with(
                ["gh", "api", "repos/x/y"], text=True, timeout=30
            )
        with patch("subprocess.run") as run:
            client.delete("repos/x/y/actions/artifacts/1")
            run.assert_called_once()
            self.assertEqual(
                run.call_args.args[0],
                ["gh", "api", "--method", "DELETE", "repos/x/y/actions/artifacts/1"],
            )


if __name__ == "__main__":
    unittest.main()
