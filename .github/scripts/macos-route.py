"""Accept a trusted macOS result for this push, otherwise use hosted macOS."""
import json
import os
import re
import subprocess
import time


def read_status(sha, run_id):
    # The statuses endpoint returns newest first and is scoped to the exact SHA.
    rows = json.loads(subprocess.check_output([
        "gh", "api", f"repos/tombiddulph/servicebus-lite/commits/{sha}/statuses?per_page=100",
    ], text=True, timeout=10))
    for row in rows:
        if (row["context"] == "macOS / hybrid" and row["creator"]["id"] == 16706554
                and row["description"] == f"Native AOT for push run {run_id}"):
            return row["state"]
    return None


def route(env):
    if (env.get("GITHUB_REPOSITORY_ID") != "1507281708" or env.get("GITHUB_ACTOR_ID") != "16706554"
            or env.get("GITHUB_EVENT_NAME") != "push" or env.get("GITHUB_REF") != "refs/heads/main"
            or env.get("GITHUB_RUN_ATTEMPT") != "1"
            or not re.fullmatch("[a-f0-9]{40}", env.get("GITHUB_SHA", ""))
            or not re.fullmatch("[0-9]+", env.get("GITHUB_RUN_ID", ""))
            or not re.fullmatch("[0-9]{10}", env.get("READY_AT", ""))
            or not 0 <= time.time() - int(env["READY_AT"]) < 90):
        return "hosted"

    # Allow the standby host two detection intervals to claim this push.
    start = time.monotonic()
    deadline = start + 90
    while time.monotonic() < deadline:
        try:
            state = read_status(env["GITHUB_SHA"], env["GITHUB_RUN_ID"])
        except (subprocess.SubprocessError, ValueError, KeyError, TypeError, OSError):
            print("::warning::Cannot verify macOS status; scheduling hosted validation.")
            return "hosted"
        if state in ("success", "failure"):
            return state
        if state == "pending":
            deadline = start + 720
        elif state is not None:
            return "hosted"
        time.sleep(10)
    print("::warning::No confirmed hybrid result before the deadline; using hosted macOS.")
    return "hosted"


if __name__ == "__main__":
    result = route(os.environ)
    print("macOS routing result:", result)
    with open(os.environ["GITHUB_OUTPUT"], "a") as output:
        print(f"result={result}", file=output)
