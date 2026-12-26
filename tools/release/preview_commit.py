"""Create a GitHub-signed preview commit from the staged candidate."""

import base64
import json
import os
from pathlib import Path
import re
import subprocess
import sys


def gh(endpoint, payload=None):
    command = ["gh", "api", endpoint]
    if payload is not None:
        command.extend(["--method", "POST", "--input", "-"])
    return json.loads(subprocess.check_output(
        command, input=json.dumps(payload).encode() if payload is not None else None))


def create(repo: Path, repository: str, branch: str, base: str, version: str) -> str:
    def git(*args):
        return subprocess.check_output(["git", *args], cwd=repo)

    if not re.fullmatch(rf"preview/{re.escape(version)}-[0-9]+", branch):
        raise ValueError("Expected a run-specific preview branch")
    if git("rev-parse", "HEAD").decode().strip() != base:
        raise ValueError("Candidate source changed")
    tree = git("write-tree").decode().strip()
    changes = git("diff-tree", "-r", "-z", "--no-renames", "--name-status", base, tree)
    if not changes:
        raise ValueError("No candidate changes")
    fields = changes.rstrip(b"\0").split(b"\0")
    additions = []
    for status, raw_path in zip(fields[::2], fields[1::2], strict=True):
        if status not in (b"A", b"M"):
            raise ValueError("Only additions and modifications are allowed")
        path = raw_path.decode()
        blob = git("cat-file", "blob", f"{tree}:{path}")
        additions.append({"path": path, "contents": base64.b64encode(blob).decode()})

    # Never reset or reuse an existing remote branch. GitHub signs the mutation
    # as the authenticated app; expectedHeadOid prevents a concurrent update.
    api = f"repos/{repository}"
    gh(f"{api}/git/refs", payload={"ref": f"refs/heads/{branch}", "sha": base})
    result = gh("graphql", payload={
        "query": """mutation($input: CreateCommitOnBranchInput!) {
            createCommitOnBranch(input: $input) { commit { oid } }
        }""",
        "variables": {"input": {
            "branch": {"repositoryNameWithOwner": repository, "branchName": branch},
            "expectedHeadOid": base,
            "message": {"headline": f"Prepare preview {version}"},
            "fileChanges": {"additions": additions},
        }},
    })
    sha = result["data"]["createCommitOnBranch"]["commit"]["oid"]
    remote = gh(f"{api}/commits/{sha}")
    commit = remote["commit"]
    if commit["verification"]["verified"] is not True:
        raise ValueError(f"GitHub did not verify the signature of {sha}")
    if commit["tree"]["sha"] != tree or [p["sha"] for p in remote["parents"]] != [base]:
        raise ValueError("Remote commit differs from the staged candidate or source")
    if gh(f"{api}/git/ref/heads/{branch}")["object"]["sha"] != sha:
        raise ValueError("Remote preview branch moved")
    return sha


if __name__ == "__main__":
    print(create(Path.cwd(), os.environ["GITHUB_REPOSITORY"], sys.argv[1],
                 os.environ["SOURCE_SHA"], os.environ["VERSION"]))
