"""Dispatch and follow the two Integration runs belonging to this preparation."""

import json
import os
import re
import subprocess
import time

REPO = "tombiddulph/servicebus-lite"
REPO_ID = 1507281708
WORKFLOW = "integration.yml"
LANES = {
    "all": ("x64", ("browser", "oci", "aspire", "testcontainers", "masstransit", "wolverine", "rust", "identity")),
    "arm64": ("arm64", ("conformance", "browser", "oci", "aspire", "testcontainers")),
}


def api(path, payload=None):
    args = ["gh", "api", f"repos/{REPO}/{path}"]
    if payload is not None:
        args.extend(["--method", "POST", "--input", "-"])
    return json.loads(subprocess.check_output(
        args, text=True, input=json.dumps(payload) if payload else None, timeout=45))


def require_head(sha):
    if api("commits/main")["sha"] != sha:
        raise ValueError("Release candidate is no longer main")


def dispatch(sha, lane):
    require_head(sha)
    result = api(f"actions/workflows/{WORKFLOW}/dispatches", {
        "ref": "main", "return_run_details": True, "inputs": {"lane": lane, "reuse": "true"},
    })
    run_id = result["workflow_run_id"]
    if type(run_id) is not int or run_id <= 0:
        raise ValueError("Invalid Integration run ID")
    url = f"https://github.com/{REPO}/actions/runs/{run_id}"
    print(f"Integration {lane}: {url}", flush=True)
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
        print(f"- [Integration {lane}]({url}) for `{sha}`", file=summary)
    return run_id


def finished(sha, lane, run_id):
    path = f"actions/runs/{run_id}"
    run = api(path)
    expected = {
        "id": run_id, "head_sha": sha, "head_branch": "main", "event": "workflow_dispatch",
        "path": f".github/workflows/{WORKFLOW}", "run_attempt": 1,
    }
    if (any(run.get(k) != v for k, v in expected.items())
            or run["head_repository"]["id"] != REPO_ID):
        raise ValueError(f"Unexpected Integration run for {lane}")
    if run["status"] != "completed":
        return False
    if run["conclusion"] != "success":
        raise ValueError(f"Integration {lane} failed: {run_id}")
    arch, checks = LANES[lane]
    jobs = api(f"{path}/jobs?per_page=100")["jobs"]
    for check in checks:
        name = f"{check} integration ({arch})"
        if [j["conclusion"] for j in jobs if j["name"] == name] != ["success"]:
            raise ValueError(f"Missing or unsuccessful {name}")
    return True


def main():
    sha = os.environ["GITHUB_SHA"]
    if (not re.fullmatch("[a-f0-9]{40}", sha)
            or os.environ["GITHUB_REPOSITORY_ID"] != str(REPO_ID)
            or os.environ["GITHUB_REF"] != "refs/heads/main"
            or os.environ["GITHUB_EVENT_NAME"] != "workflow_dispatch"
            or os.environ["GITHUB_ACTOR_ID"] != "16706554"):
        raise ValueError("Expected release-owner dispatch on main")
    pending = {lane: dispatch(sha, lane) for lane in LANES}
    deadline = time.monotonic() + 40 * 60
    while pending:
        if time.monotonic() >= deadline:
            raise TimeoutError("Integration did not finish within 40 minutes")
        for lane, run_id in list(pending.items()):
            if finished(sha, lane, run_id):
                del pending[lane]
        if pending:
            time.sleep(30)
    require_head(sha)


if __name__ == "__main__":
    main()
