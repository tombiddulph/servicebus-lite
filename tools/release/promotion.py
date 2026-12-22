"""Prepare a statement locally or verify a signed handoff on a protected runner."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile
from urllib.parse import urlsplit

import multiarch
import private_rehearsal as release


SIGNER = "tombiddulph ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIFWVtfCTBqXLzudpe+ubNWOEjPbzNAy9O/hR4ZFRss6C"
NAMESPACE = "servicebus-lite-promotion-v1"
TARGETS = {
    "nuget": "https://api.nuget.org/v3/index.json",
    "github-packages": "https://nuget.pkg.github.com/tombiddulph/index.json",
    "ghcr": "ghcr.io/tombiddulph/servicebus-lite",
    "dockerhub": "docker.io/tombiddulph/servicebus-lite",
}


def filename(registry, artifact, version):
    if registry in ("ghcr", "dockerhub") and artifact == "image":
        return f"servicebus-lite-{version}.multi.oci.tar"
    if registry in ("nuget", "github-packages") and artifact in ("tool", "aspire"):
        return release.ARTIFACTS[artifact]["filename"].format(version=version)
    raise release.CheckError("Invalid registry and artifact combination")


def check_ci(commit):
    def api(path):
        return json.loads(subprocess.check_output(
            ["gh", "api", "repos/tombiddulph/servicebus-lite/" + path]))

    if api("commits/main")["sha"] != commit:
        raise release.CheckError("Candidate is no longer main")
    required = {
        ("test.yml", "push"): {"dotnet", "Java SDK live suite", "Python SDK smoke",
                               "JavaScript SDK smoke", "Go SDK smoke"},
        ("integration.yml", "workflow_dispatch"): {
            f"{job} integration ({arch})"
            for arch, jobs in (("x64", ("oci", "browser", "aspire", "masstransit")),
                               ("arm64", ("oci", "browser", "aspire", "conformance")))
            for job in jobs
        },
    }
    for (workflow, event), expected in required.items():
        runs = api(f"actions/workflows/{workflow}/runs?branch=main&head_sha={commit}&event={event}&per_page=100")
        # Newest result for each lane wins, including an in-progress or failed rerun.
        results = {}
        for run in runs["workflow_runs"]:
            if run["head_repository"]["id"] != 1507281708 or run["head_sha"] != commit:
                continue
            for job in api(f"actions/runs/{run['id']}/jobs?filter=latest")["jobs"]:
                results.setdefault(job["name"], run["conclusion"] == job["conclusion"] == "success")
            if expected <= results.keys():
                break
        if not all(results.get(name) for name in expected):
            raise release.CheckError(f"Missing or unsuccessful candidate checks in {workflow}")


def statement(registry, artifact, version, commit, digest, index):
    name = filename(registry, artifact, version)
    if not (release.COMMIT_RE.fullmatch(commit) and release.SHA256_RE.fullmatch(digest)
            and release.VERSION_RE.fullmatch(version)):
        raise release.CheckError("Invalid candidate identity")
    if artifact == "image":
        if not index.startswith("sha256:") or not release.SHA256_RE.fullmatch(index[7:]):
            raise release.CheckError("Expected the distribution index digest")
    elif index:
        raise release.CheckError("Unexpected image index")
    return json.dumps({
        "format": NAMESPACE, "decision": "publish", "repository": release.REPO_URL,
        "destination": TARGETS[registry], "commit": commit, "version": version,
        "filename": name, "sha256": digest, "index": index,
    }, sort_keys=True) + "\n"


def verify_signature(text, signature):
    with tempfile.TemporaryDirectory() as tmp:
        allowed = Path(tmp) / "allowed"
        allowed.write_text(SIGNER + "\n", encoding="ascii")
        sig = Path(tmp) / "approval.sig"
        sig.write_text(signature.strip() + "\n", encoding="ascii")
        subprocess.run(["ssh-keygen", "-Y", "verify", "-f", str(allowed), "-I", "tombiddulph",
                        "-n", NAMESPACE, "-s", str(sig)], input=text.encode(), check=True)


def prepare(args, version, commit):
    problems = release.gate_staging(args.staging, release.ROOT, args.approvals, args.evidence,
                                    args.approval_record_config)
    if problems:
        raise release.CheckError("Promotion blocked: " + "; ".join(problems))
    name = filename(args.registry, args.artifact, version)
    index = ""
    if args.artifact == "image":
        if args.multiarch is None:
            raise release.CheckError("Missing multi-platform staging directory")
        info = multiarch.verify(args.multiarch / name, commit, version)
        if info != json.loads((args.multiarch / "multiarch.json").read_text()):
            raise release.CheckError("Multi-platform report mismatch")
        digest, index = info["archiveSha256"], info["index"]
    else:
        provenance = json.loads((args.staging / "provenance.json").read_text())
        digest = provenance["artifacts"][args.artifact]["sha256"]
        if release.sha256_file(args.staging / "artifacts" / name) != digest:
            raise release.CheckError("Staged package changed")
    print(statement(args.registry, args.artifact, version, commit, digest, index), end="")


def download(url, path, digest):
    # Keep the signed download URL out of shell arguments, errors and summaries.
    parts = urlsplit(url)
    if (parts.scheme != "https" or not parts.hostname or parts.username is not None
            or parts.fragment or any(c.isspace() or c in '"\\' for c in url)):
        raise release.CheckError("Expected a private HTTPS download URL")
    response = subprocess.run(
        ["curl", "-q", "--silent", "--fail", "--proto", "=https", "--max-time", "300",
         "--max-filesize", "536870912", "--output", str(path), "--write-out", "%{http_code}",
         "--config", "-"], input=f'url = "{url}"\n', text=True, capture_output=True,
    )
    if response.returncode or response.stdout != "200" or release.sha256_file(path) != digest:
        raise release.CheckError("Download failed or bytes differ from owner approval")


def receive(version, commit):
    env = os.environ
    if (env["GITHUB_REPOSITORY_ID"] != "1507281708" or env["GITHUB_ACTOR_ID"] != "16706554"
            or env["GITHUB_EVENT_NAME"] != "workflow_dispatch" or env["GITHUB_RUN_ATTEMPT"] != "1"
            or env["GITHUB_REF"] != "refs/heads/main" or env["GITHUB_SHA"] != commit):
        raise release.CheckError("Expected a fresh owner dispatch at the checked-out main revision")
    inputs = json.loads(Path(env["GITHUB_EVENT_PATH"]).read_text())["inputs"]
    registry, artifact = inputs["destination"], inputs["artifact"]
    digest, index = inputs["sha256"], inputs.get("index", "")
    text = statement(registry, artifact, version, commit, digest, index)
    verify_signature(text, env["PROMOTION_SIGNATURE"])
    path = Path(tempfile.mkdtemp(dir=env["RUNNER_TEMP"])) / filename(registry, artifact, version)
    download(env["CANDIDATE_URL"], path, digest)
    if artifact == "image":
        if multiarch.verify(path, commit, version)["index"] != index:
            raise release.CheckError("Unapproved image index")
    else:
        meta, _ = release.parse_nuspec(path)
        if (meta["id"] != release.ARTIFACTS[artifact]["id"] or meta["version"] != version
                or release.package_repository_diagnostics(path.name, meta, commit)
                or release.package_license_diagnostics(path.name, meta)
                or release.package_root_file_diagnostics(path, release.ROOT)):
            raise release.CheckError("Package identity or metadata mismatch")
    print(text, end="")
    with open(env["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
        print(f"path={path}\nversion={version}\nindex={index}", file=output)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="operation", required=True)
    local = commands.add_parser("prepare")
    local.add_argument("registry", choices=TARGETS)
    local.add_argument("artifact", choices=["tool", "aspire", "image"])
    local.add_argument("--staging", type=Path, required=True)
    local.add_argument("--multiarch", type=Path)
    local.add_argument("--approvals", type=Path)
    local.add_argument("--evidence", type=Path)
    local.add_argument("--approval-record-config", type=Path, required=True)
    commands.add_parser("receive")
    commands.add_parser("check-ci")
    args = parser.parse_args()
    commit, _, clean = release.repo_state(release.ROOT)
    versions = release.read_versions(release.ROOT)
    if not clean or len(set(versions)) != 1:
        raise release.CheckError("Expected clean checkout and matching versions")
    if args.operation == "check-ci":
        event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())["inputs"]
        if event["destination"] != "check-ci":
            statement(event["destination"], event["artifact"], versions[0], commit,
                      event.get("sha256", ""), event.get("index", ""))
        check_ci(commit)
    elif args.operation == "prepare":
        prepare(args, versions[0], commit)
    else:
        receive(versions[0], commit)


if __name__ == "__main__":
    main()
