"""Check an owner dispatch and pass the same verified assets between Actions jobs."""

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess

import downloads
import multiarch
import private_rehearsal as release


def api(path):
    return json.loads(subprocess.check_output(["gh", "api", "repos/tombiddulph/servicebus-lite/" + path]))


def check_ci(commit):
    if api("commits/main")["sha"] != commit:
        raise release.CheckError("Candidate is no longer main")
    required = {
        ("native-aot.yml", "push"): {f"Native AOT ({rid})" for rid in downloads.RIDS},
        ("test.yml", "push"): {"dotnet", "Java SDK live suite", "Python SDK smoke",
                               "JavaScript SDK smoke", "Go SDK smoke", "Rust SDK smoke"},
        ("integration.yml", "workflow_dispatch"): {
            f"{job} integration ({arch})"
            for arch, jobs in (("x64", ("oci", "browser", "aspire", "masstransit")),
                               ("arm64", ("oci", "browser", "aspire", "conformance")))
            for job in jobs
        },
    }
    for (workflow, event), expected in required.items():
        runs = api(f"actions/workflows/{workflow}/runs?branch=main&head_sha={commit}&event={event}&per_page=100")
        results = {}
        for run in runs["workflow_runs"]:
            if run["head_repository"]["id"] != 1507281708 or run["head_sha"] != commit:
                continue
            for job in api(f"actions/runs/{run['id']}/jobs?filter=latest")["jobs"]:
                results.setdefault(job["name"], run["conclusion"] == job["conclusion"] == "success")
            # Push matrices must qualify in one run. Integration is dispatched
            # separately for each architecture and may span multiple runs.
            if event == "push" or expected <= results.keys():
                break
        if not all(results.get(name) for name in expected):
            raise release.CheckError(f"Missing or unsuccessful candidate checks in {workflow}")


def check_dispatch(env, inputs, version, commit, operation):
    expected = {
        "GITHUB_REPOSITORY_ID": "1507281708", "GITHUB_ACTOR_ID": "16706554",
        "GITHUB_EVENT_NAME": "workflow_dispatch", "GITHUB_RUN_ATTEMPT": "1",
        "GITHUB_REF": "refs/heads/main", "GITHUB_SHA": commit,
    }
    if any(env.get(k) != v for k, v in expected.items()):
        raise release.CheckError("Expected a fresh owner dispatch from main")
    if not release.PUBLIC_VERSION_RE.fullmatch(version):
        raise release.CheckError("Expected 0.MINOR.PATCH or 0.MINOR.PATCH-preview.N")
    if inputs.get("mode") == "rehearse" and operation in ("preflight", "bundle"):
        return
    if (inputs.get("mode") != "publish" or inputs.get("confirmed") != "true"
            or inputs.get("version") != version):
        raise release.CheckError("Publication requires exact version and explicit confirmation")


def packages(version):
    return tuple(release.format_version(key, version) for key in release.PACKAGE_KEYS)


def filenames(version):
    return (*downloads.names(version), *packages(version), f"servicebus-lite-{version}.multi.oci.tar", "multiarch.json", "LICENSE",
            "THIRD-PARTY-NOTICES.md", "release-notes.md")


def checksums(directory, version):
    names = filenames(version)
    return "".join(f"{release.sha256_file(directory / name)}  {name}\n" for name in names)


def verify(directory, version, commit, expected):
    names = set(filenames(version)) | {"SHA256SUMS"}
    entries = list(directory.iterdir())
    if ({p.name for p in entries} != names or any(p.is_symlink() or not p.is_file() for p in entries)):
        raise release.CheckError("Unexpected or missing release assets")
    sums = directory / "SHA256SUMS"
    if release.sha256_file(sums) != expected or sums.read_bytes() != checksums(directory, version).encode():
        raise release.CheckError("Release checksums do not match the build job")
    report = multiarch.verify(directory / f"servicebus-lite-{version}.multi.oci.tar", commit, version)
    if report != json.loads((directory / "multiarch.json").read_text()):
        raise release.CheckError("Multi-platform index mismatch")
    for key, name in zip(release.PACKAGE_KEYS, packages(version), strict=True):
        path = directory / name
        meta, names = release.parse_nuspec(path)
        if (meta["version"] != version or f"{meta['id']}.{version}.nupkg" != name
                or meta["id"] != release.ARTIFACTS[key]["id"]
                or release.package_repository_diagnostics(name, meta, commit)
                or release.package_license_diagnostics(name, meta)
                or release.package_root_file_diagnostics(path, release.ROOT)
                or release.package_payload_diagnostics(path, key, names)):
            raise release.CheckError("Package identity or metadata mismatch")
    return report["index"]


def bundle(temp, version, commit):
    stage, multi, assets = temp / "rehearsal", temp / "multi", temp / "assets"
    errors = release.verify_staging(stage, release.ROOT, commit)
    if errors:
        raise release.CheckError("; ".join(errors))
    notices = json.loads((stage / "notices/notice-report.json").read_text())["artifacts"]
    if not all(notices[key]["distributionNoticeReady"] is True for key in release.ARTIFACTS):
        raise release.CheckError("Missing distribution notices")
    assets.mkdir()
    downloads.stage(temp, assets, version)
    image, report, license_file, third_party, notes = filenames(version)[-5:]
    for name in packages(version):
        shutil.copyfile(stage / "artifacts" / name, assets / name)
    for source in (multi / image, multi / report, release.ROOT / license_file, release.ROOT / third_party):
        shutil.copyfile(source, assets / source.name)
    template = release.ROOT / "docs/release-notes" / f"{version}.github.md"
    index = json.loads((assets / report).read_text())["index"]
    (assets / notes).write_text(template.read_text() + f"\nCommit: `{commit}`  \nOCI index: `{index}`\n")
    sums = assets / "SHA256SUMS"
    sums.write_text(checksums(assets, version))
    digest = release.sha256_file(sums)
    verify(assets, version, commit, digest)
    return digest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=["preflight", "bundle", "verify"])
    operation = parser.parse_args().operation
    commit, _, clean = release.repo_state(release.ROOT)
    versions = release.read_versions(release.ROOT)
    if not clean or len(set(versions)) != 1:
        raise release.CheckError("Expected clean checkout and matching versions")
    version = versions[0]
    inputs = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())["inputs"]
    check_dispatch(os.environ, inputs, version, commit, operation)
    temp = Path(os.environ["RUNNER_TEMP"])
    if operation == "bundle":
        digest = bundle(temp, version, commit)
        with open(os.environ["GITHUB_OUTPUT"], "a") as output:
            print(f"checksum={digest}", file=output)
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
            print(f"## {version} at `{commit}`\n\n```\n{(temp / 'assets/SHA256SUMS').read_text()}```", file=summary)
        return
    check_ci(commit)
    tag = f"v{version}"
    if any(ref["ref"] == f"refs/tags/{tag}" for ref in api(f"git/matching-refs/tags/{tag}")):
        raise release.CheckError("Release tag already exists")
    if operation == "verify":
        index = verify(temp / "assets", version, commit, os.environ["EXPECTED_CHECKSUM"])
        with open(os.environ["GITHUB_OUTPUT"], "a") as output:
            print(f"index={index}", file=output)


if __name__ == "__main__":
    main()
