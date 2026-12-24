#!/usr/bin/env python3
"""Delete narrowly scoped, superseded GitHub Actions artifacts.

This script is run only from trusted scheduler/main-branch code.  It never
executes repository code and defaults to a dry run.  The only artifact names it
may delete are:

* ``broker-<attempt>`` from completed Test pull-request runs whose pull request
  is closed;
* ``managed`` from successful main-push Test runs that have been superseded by
  a newer successful main-push Test and Native AOT pair on the same commit;
* ``native-<rid>`` from successful main-push Native AOT runs with a complete
  eligible platform set, under the same superseding-pair rule.

Everything else (release assets, manual review archives, metrics, unknown or
ambiguous names, active/incomplete runs, current/newest and release artifacts)
is left untouched.  Any uncertain or malformed input fails closed during the
read-only planning phase, before a single DELETE is issued.
"""

import argparse
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import os
import re
import subprocess
import sys

REPOSITORY = "tombiddulph/servicebus-lite"
REPOSITORY_ID = 1507281708
OWNER_ID = 16706554

TEST_WORKFLOW = ".github/workflows/test.yml"
NATIVE_WORKFLOW = ".github/workflows/native-aot.yml"
RELEASE_WORKFLOW = ".github/workflows/nuget.yml"

MANAGED_NAME = "managed"
NATIVE_RIDS = ("linux-x64", "linux-arm64", "win-x64", "win-arm64", "osx-arm64")
NATIVE_NAMES = frozenset(f"native-{rid}" for rid in NATIVE_RIDS)

SHA_RE = re.compile(r"[0-9a-f]{40}")
PR_BROKER_RE = re.compile(r"broker-([1-9][0-9]*)")

DEFAULT_MAX_PAGES = 20
DEFAULT_MAX_DELETE = 100
DEFAULT_MAX_RUN_LOOKUPS = 500


class CleanupError(Exception):
    """A fail-closed cleanup error."""


def is_positive_int(value):
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def parse_timestamp(value):
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    return parsed.astimezone(timezone.utc)


def validate_trusted_env(env):
    if env.get("GITHUB_REPOSITORY_ID") != str(REPOSITORY_ID):
        raise CleanupError("Untrusted repository id")
    if env.get("GITHUB_REPOSITORY") != REPOSITORY:
        raise CleanupError("Untrusted repository")
    if env.get("GITHUB_REF") != "refs/heads/main":
        raise CleanupError("Cleanup is restricted to refs/heads/main")
    event = env.get("GITHUB_EVENT_NAME")
    if event == "schedule":
        return
    if event == "workflow_dispatch":
        if env.get("GITHUB_ACTOR_ID") != str(OWNER_ID):
            raise CleanupError("Manual cleanup is restricted to the repository owner")
        return
    raise CleanupError("Cleanup is restricted to schedule or owner workflow_dispatch")


class GitHubClient:
    """Small gh-api wrapper with bounded timeouts and no credential handling."""

    def __init__(self, timeout=30):
        self.timeout = timeout

    def get(self, path):
        try:
            output = subprocess.check_output(
                ["gh", "api", path], text=True, timeout=self.timeout
            )
            return json.loads(output)
        except subprocess.CalledProcessError as error:
            raise CleanupError(f"GitHub API read failed: {path}") from error
        except (subprocess.TimeoutExpired, OSError, ValueError) as error:
            raise CleanupError(f"GitHub API read failed: {path}") from error

    def delete(self, path):
        try:
            subprocess.run(
                ["gh", "api", "--method", "DELETE", path],
                check=True,
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=self.timeout,
            )
        except subprocess.CalledProcessError as error:
            raise CleanupError(f"GitHub API delete failed: {path}") from error
        except (subprocess.TimeoutExpired, OSError) as error:
            raise CleanupError(f"GitHub API delete failed: {path}") from error


@dataclass(frozen=True)
class Artifact:
    id: int
    name: str
    expired: bool
    run_id: int | None
    metadata_repo_id: int | None
    metadata_branch: str | None
    metadata_sha: str | None
    created_at: datetime | None


@dataclass(frozen=True)
class Run:
    id: int
    path: str
    event: str
    status: str
    conclusion: str | None
    head_branch: str
    head_sha: str
    run_attempt: int
    created_at: datetime | None
    pull_requests: tuple[int, ...]


@dataclass(frozen=True)
class MainSet:
    workflow: str
    run_id: int
    sha: str
    order: tuple[datetime, int]
    artifact_ids: tuple[int, ...]
    artifact_names: tuple[str, ...]


@dataclass(frozen=True)
class Deletion:
    artifact_id: int
    name: str
    run_id: int
    run_sha: str
    reason: str
    order: tuple[datetime, int]


def parse_artifact(raw):
    if not isinstance(raw, dict):
        raise CleanupError("Malformed artifact inventory entry")
    artifact_id = raw.get("id")
    name = raw.get("name")
    expired = raw.get("expired", False)
    if not is_positive_int(artifact_id) or not isinstance(name, str) or not name:
        raise CleanupError("Malformed artifact id or name")
    if not isinstance(expired, bool):
        raise CleanupError("Malformed artifact expiry flag")

    workflow_run = raw.get("workflow_run")
    run_id = None
    metadata_repo_id = None
    metadata_branch = None
    metadata_sha = None
    if isinstance(workflow_run, dict):
        candidate_run = workflow_run.get("id")
        if is_positive_int(candidate_run):
            run_id = candidate_run
        candidate_repo = workflow_run.get("repository_id")
        if is_positive_int(candidate_repo):
            metadata_repo_id = candidate_repo
        candidate_branch = workflow_run.get("head_branch")
        if isinstance(candidate_branch, str) and candidate_branch:
            metadata_branch = candidate_branch
        candidate_sha = workflow_run.get("head_sha")
        if isinstance(candidate_sha, str) and SHA_RE.fullmatch(candidate_sha):
            metadata_sha = candidate_sha

    return Artifact(
        id=artifact_id,
        name=name,
        expired=expired,
        run_id=run_id,
        metadata_repo_id=metadata_repo_id,
        metadata_branch=metadata_branch,
        metadata_sha=metadata_sha,
        created_at=parse_timestamp(raw.get("created_at")),
    )


def candidate_name(name):
    return (
        name == MANAGED_NAME
        or name.startswith("native-")
        or PR_BROKER_RE.fullmatch(name) is not None
    )


def list_artifacts(client, max_pages):
    if not is_positive_int(max_pages):
        raise CleanupError("max_pages must be a positive integer")
    artifacts = []
    total = None
    page = 1
    while True:
        path = f"repos/{REPOSITORY}/actions/artifacts?per_page=100&page={page}"
        response = client.get(path)
        if not isinstance(response, dict):
            raise CleanupError("Malformed artifact inventory response")
        page_total = response.get("total_count")
        items = response.get("artifacts")
        if (
            not isinstance(page_total, int)
            or isinstance(page_total, bool)
            or page_total < 0
            or not isinstance(items, list)
        ):
            raise CleanupError("Malformed artifact inventory response")
        if total is None:
            total = page_total
            if total > max_pages * 100:
                raise CleanupError("Artifact inventory exceeds the configured scan bound")
        elif total != page_total:
            raise CleanupError("Artifact inventory changed during paging")
        if len(items) > 100:
            raise CleanupError("Artifact inventory page exceeds the API limit")
        artifacts.extend(parse_artifact(item) for item in items)
        if len(artifacts) >= total:
            break
        if not items:
            # GitHub can include expired records in total_count after they
            # disappear from the pages. Never infer a superseded main set
            # from a partial inventory. PR closure is checked independently.
            print("Incomplete GitHub inventory; protecting all main artifacts.")
            artifacts = [a for a in artifacts if a.name.startswith("broker-")]
            total = len(artifacts)
            break
        if page >= max_pages:
            raise CleanupError("Artifact inventory exceeds the configured scan bound")
        page += 1
    if len(artifacts) != total:
        raise CleanupError("Artifact inventory count mismatch")
    ids = [artifact.id for artifact in artifacts]
    if len(ids) != len(set(ids)):
        raise CleanupError("Duplicate artifact id in inventory")
    return artifacts


def parse_run(raw, run_id):
    if not isinstance(raw, dict):
        return None
    repository = raw.get("repository")
    if not isinstance(repository, dict) or repository.get("id") != REPOSITORY_ID:
        return None
    head_repository = raw.get("head_repository")
    if head_repository is not None:
        if not isinstance(head_repository, dict) or not is_positive_int(head_repository.get("id")):
            return None
    if raw.get("id") != run_id:
        return None
    path = raw.get("path")
    event = raw.get("event")
    status = raw.get("status")
    conclusion = raw.get("conclusion")
    head_branch = raw.get("head_branch")
    head_sha = raw.get("head_sha")
    run_attempt = raw.get("run_attempt")
    if (
        not isinstance(path, str)
        or not path
        or not isinstance(event, str)
        or not event
        or not isinstance(status, str)
        or not status
        or not isinstance(head_branch, str)
        or not head_branch
        or not isinstance(head_sha, str)
        or not SHA_RE.fullmatch(head_sha)
        or not is_positive_int(run_attempt)
    ):
        return None
    if conclusion is not None and not isinstance(conclusion, str):
        return None

    raw_pulls = raw.get("pull_requests", [])
    if raw_pulls is None:
        raw_pulls = []
    if not isinstance(raw_pulls, list):
        return None
    pull_numbers = []
    for pull in raw_pulls:
        if not isinstance(pull, dict) or not is_positive_int(pull.get("number")):
            return None
        pull_numbers.append(pull["number"])
    if len(pull_numbers) != len(set(pull_numbers)):
        return None

    return Run(
        id=run_id,
        path=path,
        event=event,
        status=status,
        conclusion=conclusion,
        head_branch=head_branch,
        head_sha=head_sha,
        run_attempt=run_attempt,
        created_at=parse_timestamp(raw.get("created_at")),
        pull_requests=tuple(pull_numbers),
    )


def run_group_is_consistent(run, group):
    for artifact in group:
        if not candidate_name(artifact.name):
            continue
        if (
            artifact.metadata_repo_id != REPOSITORY_ID
            or artifact.metadata_sha is None
            or artifact.metadata_branch is None
        ):
            return False
        if artifact.metadata_sha != run.head_sha:
            return False
        if artifact.metadata_branch != run.head_branch:
            return False
    return True


def artifact_order(artifact, run):
    timestamp = artifact.created_at or run.created_at or datetime.min.replace(tzinfo=timezone.utc)
    return timestamp, run.id


def plan_cleanup(client, max_pages, max_run_lookups):
    artifacts = list_artifacts(client, max_pages)

    # Fetch the current default-branch tip up front.  A failure here aborts the
    # planning phase before any deletion.
    main_response = client.get(f"repos/{REPOSITORY}/commits/main")
    if not isinstance(main_response, dict):
        raise CleanupError("Malformed main branch response")
    current_sha = main_response.get("sha")
    if not isinstance(current_sha, str) or not SHA_RE.fullmatch(current_sha):
        raise CleanupError("Malformed current main SHA")

    groups = defaultdict(list)
    for artifact in artifacts:
        if artifact.run_id is not None:
            groups[artifact.run_id].append(artifact)

    run_cache = {}
    pull_cache = {}

    def get_run(run_id):
        if run_id in run_cache:
            return run_cache[run_id]
        if len(run_cache) >= max_run_lookups:
            raise CleanupError("Workflow run lookup bound exceeded")
        raw = client.get(f"repos/{REPOSITORY}/actions/runs/{run_id}")
        run = parse_run(raw, run_id)
        run_cache[run_id] = run
        return run

    def get_pull(number):
        if number in pull_cache:
            return pull_cache[number]
        raw = client.get(f"repos/{REPOSITORY}/pulls/{number}")
        pull_cache[number] = raw
        return raw

    deletions = []
    test_sets = []
    native_sets = []
    protected_run_ids = set()

    for run_id, group in sorted(groups.items()):
        if not any(candidate_name(artifact.name) for artifact in group):
            continue
        run = get_run(run_id)
        if run is None:
            protected_run_ids.add(run_id)
            continue
        if run.status != "completed":
            protected_run_ids.add(run_id)
            continue
        if not run_group_is_consistent(run, group):
            protected_run_ids.add(run_id)
            continue

        if run.path == TEST_WORKFLOW:
            if run.event == "pull_request":
                _plan_pull_request(run, group, get_pull, deletions, protected_run_ids)
            elif run.event == "push" and run.head_branch == "main":
                _plan_managed_set(run, group, test_sets, protected_run_ids)
        elif run.path == NATIVE_WORKFLOW:
            if run.event == "push" and run.head_branch == "main":
                _plan_native_set(run, group, native_sets, protected_run_ids)
        else:
            # Release bundles and every other workflow/name remain untouched.
            protected_run_ids.add(run_id)

    _plan_superseded_main(
        test_sets,
        native_sets,
        protected_run_ids,
        current_sha,
        deletions,
    )

    # Sort oldest first so a per-run bound always favors the oldest eligible
    # artifacts and remains deterministic.
    deletions.sort(key=lambda item: (item.order, item.artifact_id))
    return deletions


def _plan_pull_request(run, group, get_pull, deletions, protected_run_ids):
    broker = [artifact for artifact in group if PR_BROKER_RE.fullmatch(artifact.name)]
    if not broker:
        return
    if len(run.pull_requests) != 1:
        protected_run_ids.add(run.id)
        return
    number = run.pull_requests[0]
    pull = get_pull(number)
    if not isinstance(pull, dict) or pull.get("state") != "closed":
        protected_run_ids.add(run.id)
        return
    if pull.get("number") != number:
        protected_run_ids.add(run.id)
        return
    counts = Counter(artifact.name for artifact in broker)
    if any(count != 1 for count in counts.values()):
        protected_run_ids.add(run.id)
        return
    attempts = [int(PR_BROKER_RE.fullmatch(artifact.name).group(1)) for artifact in broker]
    if any(attempt > run.run_attempt for attempt in attempts):
        protected_run_ids.add(run.id)
        return
    for artifact in broker:
        if artifact.expired:
            continue
        deletions.append(
            Deletion(
                artifact_id=artifact.id,
                name=artifact.name,
                run_id=run.id,
                run_sha=run.head_sha,
                reason="closed-pull-request",
                order=artifact_order(artifact, run),
            )
        )


def _plan_managed_set(run, group, test_sets, protected_run_ids):
    managed = [artifact for artifact in group if artifact.name == MANAGED_NAME]
    if not managed:
        return
    if run.conclusion != "success" or len(managed) != 1:
        protected_run_ids.add(run.id)
        return
    artifact = managed[0]
    if artifact.expired or run.created_at is None:
        protected_run_ids.add(run.id)
        return
    test_sets.append(
        MainSet(
            workflow="test",
            run_id=run.id,
            sha=run.head_sha,
            order=(run.created_at, run.id),
            artifact_ids=(artifact.id,),
            artifact_names=(artifact.name,),
        )
    )


def _plan_native_set(run, group, native_sets, protected_run_ids):
    native = [artifact for artifact in group if artifact.name.startswith("native-")]
    if not native:
        return
    names = [artifact.name for artifact in native]
    if (
        run.conclusion != "success"
        or run.created_at is None
        or len(names) != len(NATIVE_NAMES)
        or set(names) != NATIVE_NAMES
        or any(artifact.expired for artifact in native)
    ):
        protected_run_ids.add(run.id)
        return
    native_sets.append(
        MainSet(
            workflow="native",
            run_id=run.id,
            sha=run.head_sha,
            order=(run.created_at, run.id),
            artifact_ids=tuple(artifact.id for artifact in native),
            artifact_names=tuple(artifact.name for artifact in native),
        )
    )


def _plan_superseded_main(test_sets, native_sets, protected_run_ids, current_sha, deletions):
    test_by_sha = defaultdict(list)
    native_by_sha = defaultdict(list)
    for item in test_sets:
        test_by_sha[item.sha].append(item)
    for item in native_sets:
        native_by_sha[item.sha].append(item)

    # A SHA with more than one complete set for the same workflow is ambiguous:
    # protect every set at that SHA rather than choose an arbitrary winner.
    ambiguous_shas = set()
    for table in (test_by_sha, native_by_sha):
        for sha, items in table.items():
            if len(items) > 1:
                ambiguous_shas.add(sha)
    for sha in ambiguous_shas:
        for item in (*test_by_sha.get(sha, ()), *native_by_sha.get(sha, ())):
            protected_run_ids.add(item.run_id)

    pairs = []
    for sha in sorted(test_by_sha.keys() & native_by_sha.keys()):
        if sha in ambiguous_shas:
            continue
        test_run = test_by_sha[sha][0]
        native_run = native_by_sha[sha][0]
        pairs.append((sha, test_run, native_run))

    newest_by_workflow = {}
    if test_sets:
        newest_by_workflow["test"] = max(test_sets, key=lambda item: item.order).run_id
    if native_sets:
        newest_by_workflow["native"] = max(native_sets, key=lambda item: item.order).run_id
    newest_run_ids = set(newest_by_workflow.values())

    for item in (*test_sets, *native_sets):
        if item.run_id in protected_run_ids or item.run_id in newest_run_ids:
            continue
        if item.sha == current_sha:
            protected_run_ids.add(item.run_id)
            continue
        superseded = any(
            pair_sha != item.sha
            and pair_test.order > item.order
            and pair_native.order > item.order
            for pair_sha, pair_test, pair_native in pairs
        )
        if not superseded:
            continue
        for artifact_id, artifact_name in zip(item.artifact_ids, item.artifact_names):
            deletions.append(
                Deletion(
                    artifact_id=artifact_id,
                    name=artifact_name,
                    run_id=item.run_id,
                    run_sha=item.sha,
                    reason="superseded-main",
                    order=item.order,
                )
            )


def cleanup(env, client, *, dry_run=True, max_pages=DEFAULT_MAX_PAGES,
            max_delete=DEFAULT_MAX_DELETE, max_run_lookups=DEFAULT_MAX_RUN_LOOKUPS):
    validate_trusted_env(env)
    if not is_positive_int(max_pages):
        raise CleanupError("max_pages must be a positive integer")
    if not is_positive_int(max_run_lookups):
        raise CleanupError("max_run_lookups must be a positive integer")
    if not isinstance(max_delete, int) or isinstance(max_delete, bool) or max_delete < 0:
        raise CleanupError("max_delete must be a non-negative integer")

    candidates = plan_cleanup(client, max_pages, max_run_lookups)
    selected = candidates[:max_delete]
    deferred = len(candidates) - len(selected)
    deleted = []
    for item in selected:
        if dry_run:
            print(f"DRY-RUN would delete artifact {item.artifact_id} {item.name} "
                  f"from run {item.run_id} ({item.reason})")
            continue
        client.delete(f"repos/{REPOSITORY}/actions/artifacts/{item.artifact_id}")
        deleted.append(item)
        print(f"Deleted artifact {item.artifact_id} {item.name} "
              f"from run {item.run_id} ({item.reason})")
    if dry_run:
        print(f"Artifact cleanup (dry-run): {len(candidates)} eligible, {len(selected)} would delete, "
              f"{deferred} deferred")
    else:
        print(f"Artifact cleanup: {len(candidates)} eligible, {len(selected)} selected, "
              f"{len(deleted)} deleted, {deferred} deferred")
    return {
        "dry_run": bool(dry_run),
        "eligible": len(candidates),
        "selected": selected,
        "deleted": deleted,
        "deferred": deferred,
    }


def main(argv=None, env=None, client=None):
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", dest="dry_run", action="store_true",
                      help="show eligible artifacts without deleting them (default)")
    mode.add_argument("--apply", dest="dry_run", action="store_false",
                      help="explicitly delete eligible artifacts")
    parser.set_defaults(dry_run=True)
    parser.add_argument("--max-pages", type=int, default=DEFAULT_MAX_PAGES)
    parser.add_argument("--max-delete", type=int, default=DEFAULT_MAX_DELETE)
    parser.add_argument("--max-runs", type=int, default=DEFAULT_MAX_RUN_LOOKUPS)
    args = parser.parse_args(argv)

    if env is None:
        env = os.environ
    if client is None:
        client = GitHubClient()
    try:
        result = cleanup(
            env,
            client,
            dry_run=args.dry_run,
            max_pages=args.max_pages,
            max_delete=args.max_delete,
            max_run_lookups=args.max_runs,
        )
    except CleanupError as error:
        print(f"::error::{error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
