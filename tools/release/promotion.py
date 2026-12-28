"""Check an owner dispatch and pass the same verified assets between Actions jobs."""

import argparse
import io
import json
import os
import re
from pathlib import Path
import shutil
import subprocess
import zipfile

import downloads
import multiarch
import private_rehearsal as release


PREPARE_REQUIRED_JOBS = (
    "preflight",
    "Approve public candidate and registry pipeline",
    "Qualify integration lanes",
    "build",
    "Verify full CI after preparation",
)
PUBLISH_REQUIRED_JOBS = (
    "preflight",
    "Approve public candidate and registry pipeline",
    "build",
)
SOURCE_RECORD_NAME = "release-source.json"
MAX_SOURCE_RECORD_BYTES = 4096
NATIVE_MACOS_JOB = "Native AOT (osx-arm64)"
HYBRID_MACOS_JOB = "Retrieve hybrid macOS archive"


def api(path):
    return json.loads(subprocess.check_output(["gh", "api", "repos/tombiddulph/servicebus-lite/" + path]))


def api_bytes(path):
    return subprocess.check_output(["gh", "api", "repos/tombiddulph/servicebus-lite/" + path])


def check_ci(commit, version, *, include_integration=True):
    if api("commits/main")["sha"] != commit:
        raise release.CheckError("Candidate is no longer main")
    native_rids = downloads.release_rids(version)
    native_jobs = {f"Native AOT ({rid})" for rid in native_rids}
    if "osx-arm64" in native_rids:
        native_jobs.add(HYBRID_MACOS_JOB)
    required = {
        ("native-aot.yml", "push"): native_jobs,
        ("test.yml", "push"): {"dotnet", "MCP tool package (ubuntu-24.04)", "MCP tool package (windows-2025)",
                               "Java SDK live suite", "Python SDK smoke",
                               "JavaScript SDK smoke", "Go SDK smoke", "Rust SDK smoke"},
    }
    if include_integration:
        required[("integration.yml", "workflow_dispatch")] = {
            f"{job} integration ({arch})"
            for arch, jobs in (("x64", ("oci", "browser", "aspire", "testcontainers", "masstransit")),
                               ("arm64", ("oci", "browser", "aspire", "testcontainers", "conformance")))
            for job in jobs
        }
    for (workflow, event), expected in required.items():
        runs = api(f"actions/workflows/{workflow}/runs?branch=main&head_sha={commit}&event={event}&per_page=100")
        results = {}
        for run in runs["workflow_runs"]:
            if run["head_repository"]["id"] != 1507281708 or run["head_sha"] != commit:
                continue
            jobs = api(f"actions/runs/{run['id']}/jobs?filter=latest&per_page=100")["jobs"]
            run_ok = run["conclusion"] == "success"
            if not run_ok and workflow == "native-aot.yml" and NATIVE_MACOS_JOB not in expected:
                # Historical 0.1.0 macOS deferral can keep the aggregate run
                # pending or fail it. Require every other job in this same push
                # to have already succeeded.
                non_success = {j["name"] for j in jobs if j["conclusion"] != "success"}
                run_ok = bool(non_success) and non_success <= {NATIVE_MACOS_JOB, HYBRID_MACOS_JOB}
            for job in jobs:
                results.setdefault(job["name"], run_ok and job["conclusion"] == "success")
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
    mode = inputs.get("mode")
    reuse = mode in ("publish", "recover")
    if reuse:
        if (operation not in ("preflight", "verify")
                or not re.fullmatch("[1-9][0-9]{0,18}", inputs.get("original_run", ""))
                or not re.fullmatch("[0-9a-f]{64}", inputs.get("checksum", ""))):
            label = "Recovery" if mode == "recover" else "Publication"
            source = "original publish" if mode == "recover" else "prepare"
            raise release.CheckError(f"{label} requires the {source} run and SHA256SUMS digest")
    elif inputs.get("original_run") or inputs.get("checksum"):
        raise release.CheckError("Run and checksum inputs are only valid for publish and recover")
    if mode == "rehearse" and operation in ("preflight", "bundle"):
        return
    if mode == "prepare":
        if operation not in ("preflight", "bundle", "recheck"):
            raise release.CheckError("Prepare cannot verify or publish release assets")
        if inputs.get("confirmed") != "true" or inputs.get("version") != version:
            raise release.CheckError("Preparation requires exact version and explicit confirmation")
        return
    if (not reuse or inputs.get("confirmed") != "true"
            or inputs.get("version") != version):
        raise release.CheckError("Publication requires exact version and explicit confirmation")


def _check_run(run, commit, title, conclusions):
    if (run["head_sha"] != commit or run["head_branch"] != "main" or run["run_attempt"] != 1
            or run["head_repository"]["id"] != 1507281708 or run["actor"]["id"] != 16706554
            or run["event"] != "workflow_dispatch" or run["path"] != ".github/workflows/nuget.yml"
            or run["display_title"] != title or run["status"] != "completed"
            or run["conclusion"] not in conclusions):
        raise release.CheckError(f"Invalid source run for {title}")


def _check_jobs(path, required, message):
    jobs = api(f"{path}/jobs?per_page=100")["jobs"]
    for name in required:
        if [j["conclusion"] for j in jobs if j["name"] == name] != ["success"]:
            raise release.CheckError(message)


def _unique_live_artifact(artifacts, name, message):
    matches = [a for a in artifacts if a["name"] == name]
    if len(matches) != 1 or matches[0]["expired"] or not isinstance(matches[0]["id"], int):
        raise release.CheckError(message)
    return matches[0]


def _read_source_record(artifact):
    if artifact.get("size_in_bytes", 0) > MAX_SOURCE_RECORD_BYTES:
        raise release.CheckError("Original artifact source record is unexpectedly large")
    raw = api_bytes(f"actions/artifacts/{artifact['id']}/zip")
    if len(raw) > MAX_SOURCE_RECORD_BYTES:
        raise release.CheckError("Original artifact source record is unexpectedly large")
    try:
        with zipfile.ZipFile(io.BytesIO(raw)) as archive:
            items = archive.infolist()
            if (len(items) != 1 or items[0].filename != SOURCE_RECORD_NAME
                    or items[0].is_dir() or items[0].file_size == 0
                    or items[0].file_size > MAX_SOURCE_RECORD_BYTES
                    or items[0].external_attr & 0x410
                    or (items[0].external_attr >> 28) not in (0, 8)
                    or archive.testzip() is not None):
                raise release.CheckError("Invalid original artifact source record")
            data = json.loads(archive.read(SOURCE_RECORD_NAME).decode("utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, zipfile.BadZipFile) as error:
        raise release.CheckError("Invalid original artifact source record") from error
    if (not isinstance(data, dict)
            or set(data) != {"prepare_run", "artifact", "checksum"}
            or not all(isinstance(v, str) for v in data.values())
            or not re.fullmatch("[1-9][0-9]{0,18}", data["prepare_run"])
            or not re.fullmatch("[1-9][0-9]{0,18}", data["artifact"])
            or not re.fullmatch("[0-9a-f]{64}", data["checksum"])):
        raise release.CheckError("Invalid original artifact source record")
    return data


def prepare_artifact(run_id, version, commit):
    """Only reuse an approved, completed artifact from a successful prepare run."""
    path = f"actions/runs/{run_id}"
    run = api(path)
    _check_run(run, commit, f"prepare / {version}", ("success",))
    _check_jobs(path, PREPARE_REQUIRED_JOBS, "Prepare approval, integration, build or recheck missing")
    artifacts = api(f"{path}/artifacts?per_page=100")["artifacts"]
    artifact = _unique_live_artifact(artifacts, f"release-{commit}",
                                     "Prepared artifact missing, ambiguous or expired")
    return str(artifact["id"])


def recovery_artifact(run_id, version, commit, expected_checksum=None):
    """Only reuse an approved, completed artifact from a failed original publication."""
    path = f"actions/runs/{run_id}"
    run = api(path)
    _check_run(run, commit, f"publish / {version}", ("failure", "cancelled", "timed_out"))
    _check_jobs(path, PUBLISH_REQUIRED_JOBS, "Original candidate approval or build missing")
    artifacts = api(f"{path}/artifacts?per_page=100")["artifacts"]
    release_matches = [a for a in artifacts if a["name"] == f"release-{commit}"]
    source_matches = [a for a in artifacts if a["name"] == f"release-source-{commit}"]
    if release_matches and source_matches:
        raise release.CheckError("Original artifact source is ambiguous")
    if release_matches:
        artifact = _unique_live_artifact(artifacts, f"release-{commit}",
                                         "Original artifact missing, ambiguous or expired")
        return str(artifact["id"]), str(run_id)
    if source_matches:
        record = _unique_live_artifact(artifacts, f"release-source-{commit}",
                                       "Original artifact source missing, ambiguous or expired")
        source = _read_source_record(record)
        if expected_checksum is None or source["checksum"] != expected_checksum:
            raise release.CheckError("Recovery checksum does not match the original publish run")
        prepared = prepare_artifact(source["prepare_run"], version, commit)
        if prepared != source["artifact"]:
            raise release.CheckError("Original prepared artifact changed")
        return prepared, source["prepare_run"]
    raise release.CheckError("Original artifact missing, ambiguous or expired")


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
    for rid in downloads.release_rids(version):
        downloads.check_native(directory / downloads.native_name(version, rid), version, rid)
    downloads.check_explorer(directory / f"servicebus-lite-{version}-explorer.zip", version)
    report = multiarch.verify(directory / f"servicebus-lite-{version}.multi.oci.tar", commit, version,
                              candidates=directory)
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
                or release.package_payload_diagnostics(path, key, names)
                or (key == "mcp" and release.mcp_package_diagnostics(path, release.ROOT, version))):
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


def check_preview_notes(repo: Path, version: str) -> None:
    """Keep the preparation PR's placeholders out of the public artifact."""
    for suffix in (".md", ".github.md"):
        path = repo / "docs/release-notes" / f"{version}{suffix}"
        text = path.read_text(encoding="utf-8")
        if not text.strip() or "DRAFT — human review required" in text or "TODO:" in text:
            raise release.CheckError(f"Complete the draft release notes in {path.name}")
    changelog = (repo / "CHANGELOG.md").read_text(encoding="utf-8")
    section = changelog.partition(f"\n## [{version}]")[2].partition("\n## ")[0]
    if not section.partition("\n")[2].strip() or "DRAFT" in section or "Human review required:" in section:
        raise release.CheckError(f"Complete the changelog for {version}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=["preflight", "bundle", "recheck", "verify"])
    operation = parser.parse_args().operation
    commit, _, clean = release.repo_state(release.ROOT)
    versions = release.read_versions(release.ROOT)
    if not clean or len(set(versions)) != 1:
        raise release.CheckError("Expected clean checkout and matching versions")
    version = versions[0]
    inputs = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())["inputs"]
    check_dispatch(os.environ, inputs, version, commit, operation)
    if operation == "preflight" and inputs["mode"] == "prepare" and "-preview." in version:
        check_preview_notes(release.ROOT, version)
    temp = Path(os.environ["RUNNER_TEMP"])
    if operation == "bundle":
        digest = bundle(temp, version, commit)
        with open(os.environ["GITHUB_OUTPUT"], "a") as output:
            print(f"checksum={digest}", file=output)
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
            print(f"## {version} at `{commit}`\n\nSHA256SUMS digest: `{digest}`\n\n"
                  f"```\n{(temp / 'assets/SHA256SUMS').read_text()}```", file=summary)
        return
    check_ci(commit, version, include_integration=not (operation == "preflight" and inputs["mode"] == "prepare"))
    tag = f"v{version}"
    if any(ref["ref"] == f"refs/tags/{tag}" for ref in api(f"git/matching-refs/tags/{tag}")):
        raise release.CheckError("Release tag already exists")
    if operation == "recheck":
        return
    if inputs["mode"] in ("publish", "recover"):
        if inputs["mode"] == "publish":
            artifact = prepare_artifact(inputs["original_run"], version, commit)
            artifact_run = inputs["original_run"]
        else:
            artifact, artifact_run = recovery_artifact(inputs["original_run"], version, commit, inputs["checksum"])
        if operation == "preflight":
            with open(os.environ["GITHUB_OUTPUT"], "a") as output:
                print(f"artifact={artifact}", file=output)
                print(f"artifact_run={artifact_run}", file=output)
        elif (artifact != os.environ["ORIGINAL_ARTIFACT"]
              or artifact_run != os.environ["ORIGINAL_ARTIFACT_RUN"]
              or inputs["checksum"] != os.environ["EXPECTED_CHECKSUM"]):
            raise release.CheckError("Approved artifact, source run or checksum changed")
    if operation == "verify":
        index = verify(temp / "assets", version, commit, os.environ["EXPECTED_CHECKSUM"])
        with open(os.environ["GITHUB_OUTPUT"], "a") as output:
            print(f"index={index}", file=output)


if __name__ == "__main__":
    main()
