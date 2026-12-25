"""Accept a trusted hybrid macOS result for this push, or skip when unavailable."""
import json
import os
import re
import subprocess
import time


def read_status(sha, run_id, attempt):
    description = f"Native AOT for push run {run_id}"
    if attempt != "1":
        description += f" attempt {attempt}"
    skip_description = f"Skipped: {description}"
    # The statuses endpoint returns newest first and is scoped to the exact SHA.
    rows = json.loads(subprocess.check_output([
        "gh", "api", f"repos/tombiddulph/servicebus-lite/commits/{sha}/statuses?per_page=100",
    ], text=True, timeout=10))
    result = None
    skipped = False
    for row in rows:
        if row["context"] != "macOS / hybrid" or row["creator"]["id"] != 16706554:
            continue
        if row["description"] not in (description, skip_description):
            continue
        state = row["state"]
        if state in ("failure", "error"):
            return state
        if row["description"] == skip_description and state == "success":
            skipped = True
            continue
        if result is None:
            result = state
    return "skip" if skipped else result


def route(env):
    attempt = env.get("GITHUB_RUN_ATTEMPT", "")
    if (env.get("GITHUB_REPOSITORY_ID") != "1507281708" or env.get("GITHUB_ACTOR_ID") != "16706554"
            or env.get("GITHUB_EVENT_NAME") != "push" or env.get("GITHUB_REF") != "refs/heads/main"
            or not re.fullmatch("[1-9][0-9]{0,18}", attempt)
            or (attempt != "1" and env.get("GITHUB_TRIGGERING_ACTOR") != "tombiddulph")
            or not re.fullmatch("[a-f0-9]{40}", env.get("GITHUB_SHA", ""))
            or not re.fullmatch("[0-9]+", env.get("GITHUB_RUN_ID", ""))
            or not re.fullmatch("[0-9]{10}", env.get("READY_AT", ""))
            or not 0 <= time.time() - int(env["READY_AT"]) < 90):
        return "skip"

    # Allow the standby host two detection intervals to claim this push.
    start = time.monotonic()
    deadline = start + 90
    claimed = False
    while time.monotonic() < deadline:
        try:
            state = read_status(env["GITHUB_SHA"], env["GITHUB_RUN_ID"], attempt)
        except (subprocess.SubprocessError, ValueError, KeyError, TypeError, OSError):
            print("::warning::Cannot verify macOS status; skipping or failing native macOS.")
            return "failure" if claimed else "skip"
        if state == "skip":
            return "skip"
        if state == "success":
            return "success"
        if state in ("failure", "error"):
            return "failure"
        if state == "pending":
            claimed = True
            deadline = start + 720
        elif state is not None:
            return "failure"
        time.sleep(10)
    if claimed:
        print("::warning::Hybrid macOS claimed this push without a final result; failing native macOS.")
        return "failure"
    print("::warning::No hybrid macOS result before the deadline; skipping native macOS.")
    return "skip"


if __name__ == "__main__":
    result = route(os.environ)
    print("macOS routing result:", result)
    with open(os.environ["GITHUB_OUTPUT"], "a") as output:
        print(f"result={result}", file=output)
