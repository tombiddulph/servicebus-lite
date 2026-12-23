"""Finish only the approved preview.2 build after the NuGet matrix stalled."""

import io
import json
import os
from pathlib import Path
import sys
from urllib.error import HTTPError
from urllib.request import urlopen
from zipfile import ZipFile

import github_release
import promotion
from private_rehearsal import CheckError

VERSION = "0.1.0-preview.2"
COMMIT = "7543a678f31f7ec29083811d3ed3c2c583419f43"
RUN = 51306439420
ARTIFACT = 17652325171
# SHA256SUMS digest recorded by the successful registry jobs of the original run.
CHECKSUM = "9e4b8ff228be5cd928785c7076f632d420e2bcca584db22fb710db4816090199"
TESTING = f"ServiceBusLite.Testing.{VERSION}.nupkg"
RECOVERY_FILES = {
    ".github/workflows/nuget.yml", "tools/release/private_rehearsal.py",
    "tools/release/promotion.py", "tools/release/github_release.py",
    "tools/release/recover_preview_2.py", "tools/release/test_recover_preview_2.py",
    "docs/maintainers/release-runbook.md", "tools/release/test_github_release.py",
}


def check_source(head):
    # The original workflow requires main == COMMIT before every upload.
    # A recovery dispatch must instead be on a strictly newer, recovery-only main.
    comparison = promotion.api(f"compare/{COMMIT}...{head}")
    if (comparison["status"] != "ahead" or comparison["merge_base_commit"]["sha"] != COMMIT
            or not comparison["files"] or any(f["filename"] not in RECOVERY_FILES
            or f["status"] not in {"added", "modified"} for f in comparison["files"])):
        raise CheckError("Expected only the preview.2 recovery changes since the candidate")
    run = promotion.api(f"actions/runs/{RUN}")
    if (run["head_sha"] != COMMIT or run["head_branch"] != "main" or run["run_attempt"] != 1
            or run["actor"]["id"] != 16706554 or run["path"] != ".github/workflows/nuget.yml"
            or run["event"] != "workflow_dispatch" or run["display_title"] != f"publish / {VERSION}"):
        raise CheckError("Unexpected original publication run")
    artifact = promotion.api(f"actions/artifacts/{ARTIFACT}")
    if (artifact["expired"] or artifact["workflow_run"]["id"] != RUN
            or artifact["workflow_run"]["head_sha"] != COMMIT or artifact["name"] != f"preview-{COMMIT}"):
        raise CheckError("Unexpected original release artifact")
    jobs = {j["name"]: j for j in promotion.api(f"actions/runs/{RUN}/jobs")["jobs"]}
    expected = {
        "preflight", "Approve public candidate and registry pipeline", "build",
        "dockerhub", "github (ghcr, servicebus-lite)", "nuget (ServiceBusLite)",
        "nuget (ServiceBusLite.Aspire.Hosting)", "github (github-packages, ServiceBusLite)",
        "github (github-packages, ServiceBusLite.Aspire.Hosting)",
        "github (github-packages, ServiceBusLite.Testing)",
    }
    if any(jobs[name]["conclusion"] != "success" for name in expected):
        raise CheckError("Missing approval, build or successful registry upload")
    return jobs["nuget (ServiceBusLite.Testing)"]


def matches_feed(package):
    """NuGet.org adds a repository signature. Compare every other entry."""
    url = f"https://api.nuget.org/v3-flatcontainer/servicebuslite.testing/{VERSION}/{TESTING.lower()}"
    try:
        with urlopen(url, timeout=30) as response:
            data = response.read()
    except HTTPError as error:
        if error.code == 404:
            return False
        raise
    with ZipFile(package) as approved, ZipFile(io.BytesIO(data)) as published:
        names = set(published.namelist())
        if (len(names) != len(published.namelist())
                or names - {".signature.p7s"} != set(approved.namelist())
                or any(published.read(n) != approved.read(n) for n in approved.namelist())):
            raise CheckError("Existing NuGet package differs from approved Testing package")
    return True


def check_missing(job, present, operation):
    if present:
        return False
    if (operation != "nuget" or job["id"] != 158497277396 or job["runner_name"] is not None
            or job["steps"] or job["status"] not in {"queued", "waiting", "completed"}
            or job["conclusion"] not in {None, "cancelled", "timed_out", "failure"}):
        raise CheckError("Testing is unavailable or a previous push may have started; inspect before proceeding")
    return True


def main(operation):
    inputs = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())["inputs"]
    if (operation not in {"nuget", "release"} or inputs.get("mode") != "recover-preview-2"
            or inputs.get("version") != VERSION or inputs.get("confirmed") != "true"
            or os.environ["GITHUB_REPOSITORY_ID"] != "1507281708"
            or os.environ["GITHUB_ACTOR_ID"] != "16706554" or os.environ["GITHUB_RUN_ATTEMPT"] != "1"
            or os.environ["GITHUB_REF"] != "refs/heads/main" or os.environ["GITHUB_EVENT_NAME"] != "workflow_dispatch"):
        raise CheckError("Expected a confirmed, fresh preview.2 recovery dispatch by the owner on main")
    head = os.environ["GITHUB_SHA"]
    assets = Path(os.environ["RUNNER_TEMP"]) / "assets"
    promotion.verify(assets, VERSION, COMMIT, CHECKSUM)
    promotion.check_results(COMMIT)
    job = check_source(head)
    github_release.check_preconditions(f"v{VERSION}", head)
    missing = check_missing(job, matches_feed(assets / TESTING), operation)
    if operation == "nuget":
        with open(os.environ["GITHUB_OUTPUT"], "a") as output:
            print(f"missing={str(missing).lower()}", file=output)
    else:
        github_release.finalize(assets, VERSION, COMMIT, expected_main=head)


if __name__ == "__main__":
    main(sys.argv[1])
