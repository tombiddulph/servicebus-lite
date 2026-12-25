#!/usr/bin/env python3
"""Retrieve and verify a pinned hybrid macOS archive for a trusted main push."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import xml.etree.ElementTree as ET
import zipfile
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
NATIVE_CSPROJ = REPO_ROOT / "src" / "ServiceBusLite.Native" / "ServiceBusLite.Native.csproj"
RELEASE_TOOLS = REPO_ROOT / "tools" / "release"
if str(RELEASE_TOOLS) not in sys.path:
    sys.path.insert(0, str(RELEASE_TOOLS))

import downloads  # noqa: E402
import private_rehearsal as release  # noqa: E402

PUBLIC_REPO_ID = "1507281708"
OWNER_ID_STR = "16706554"
OWNER_ID = 16706554
PRIVATE_REPO = os.environ.get("HYBRID_REPOSITORY", "")
APPROVE_WORKFLOW = "approve-macos.yml"
APPROVE_WORKFLOW_PATH = f".github/workflows/{APPROVE_WORKFLOW}"
TARGET_RID = "osx-arm64"
OUTPUT_DIR_NAME = "hybrid-native"

SHA_RE = re.compile(r"^[0-9a-f]{40}$")
RUN_ID_RE = re.compile(r"^[1-9][0-9]{0,18}$")
DIGEST_RE = re.compile(r"^sha256:([0-9a-f]{64})$")

API_TIMEOUT_SECONDS = 30
DOWNLOAD_TIMEOUT_SECONDS = 120
MAX_PAGES = 10
MAX_API_BYTES = 16 * 1024 * 1024
MAX_ZIP_BYTES = 256 * 1024 * 1024
MAX_ARCHIVE_BYTES = 256 * 1024 * 1024


class HybridError(Exception):
    """Sanitized failure safe to print in public workflow logs."""


def _is_exact_int(value: object) -> bool:
    return type(value) is int


def _is_owner(value: object) -> bool:
    return isinstance(value, dict) and _is_exact_int(value.get("id")) and value["id"] == OWNER_ID


def _is_private_repo(value: object) -> bool:
    return (
        isinstance(value, dict)
        and value.get("full_name") == PRIVATE_REPO
        and _is_owner(value.get("owner"))
    )


def _gh_env(env: dict[str, str], token: str) -> dict[str, str]:
    isolated = {
        "PATH": env.get("PATH", ""),
        "HOME": env.get("HOME", ""),
        "GH_TOKEN": token,
        "GH_HOST": "github.com",
        "GH_PROMPT_DISABLED": "1",
        "NO_COLOR": "1",
    }
    tmpdir = env.get("TMPDIR")
    if tmpdir:
        isolated["TMPDIR"] = tmpdir
    return isolated


def validate_env(env: dict[str, str]) -> tuple[str, str, str, str, Path]:
    attempt = env.get("GITHUB_RUN_ATTEMPT", "")
    if not re.fullmatch(r"tombiddulph/[A-Za-z0-9][A-Za-z0-9_.-]*", PRIVATE_REPO):
        raise HybridError("Missing or invalid hybrid repository configuration")
    if (
        env.get("GITHUB_REPOSITORY_ID") != PUBLIC_REPO_ID
        or env.get("GITHUB_ACTOR_ID") != OWNER_ID_STR
        or env.get("GITHUB_EVENT_NAME") != "push"
        or env.get("GITHUB_REF") != "refs/heads/main"
        or not RUN_ID_RE.fullmatch(attempt)
        or (attempt != "1" and env.get("GITHUB_TRIGGERING_ACTOR") != "tombiddulph")
    ):
        raise HybridError("Invalid or untrusted workflow environment")
    public_sha = env.get("GITHUB_SHA", "")
    push_id = env.get("GITHUB_RUN_ID", "")
    if not SHA_RE.fullmatch(public_sha) or not RUN_ID_RE.fullmatch(push_id):
        raise HybridError("Invalid public commit SHA or run identifier")
    hybrid_revision = env.get("HYBRID_REVISION", "")
    if not SHA_RE.fullmatch(hybrid_revision):
        raise HybridError("Invalid or missing HYBRID_REVISION")
    token = env.get("GH_TOKEN", "")
    if not token or not token.strip() or any(ch in token for ch in ("\r", "\n")):
        raise HybridError("Missing HYBRID_ACTIONS_READ credential")
    raw_temp = env.get("RUNNER_TEMP", "")
    if not raw_temp:
        raise HybridError("Invalid RUNNER_TEMP directory")
    runner_temp = Path(raw_temp)
    if runner_temp.is_symlink() or not runner_temp.is_dir():
        raise HybridError("Invalid RUNNER_TEMP directory")
    return public_sha, push_id, hybrid_revision, token, runner_temp


def _extract_versions(xml_path: Path) -> list[str]:
    try:
        tree = ET.parse(xml_path)
    except (OSError, ET.ParseError) as error:
        raise HybridError(f"Cannot read valid version from {xml_path.name}") from error
    return [
        (elem.text or "").strip()
        for elem in tree.getroot().iter()
        if elem.tag == "Version" or elem.tag.endswith("}Version")
    ]


def _find_directory_build_props(start: Path) -> Path | None:
    for directory in (start, *start.parents):
        candidate = directory / "Directory.Build.props"
        if candidate.is_file():
            return candidate
    return None


def read_version(csproj_path: Path = NATIVE_CSPROJ) -> str:
    versions = _extract_versions(csproj_path)
    if not versions:
        props_path = _find_directory_build_props(csproj_path.resolve().parent)
        if props_path is not None:
            versions = _extract_versions(props_path)
    if (
        len(versions) != 1
        or not versions[0]
        or "+" in versions[0]
        or not release.VERSION_RE.fullmatch(versions[0])
    ):
        raise HybridError("Cannot read valid version from ServiceBusLite.Native.csproj")
    return versions[0]


def api_json(endpoint: str, gh_env: dict[str, str]) -> object:
    cmd = [
        "gh",
        "api",
        "--hostname",
        "github.com",
        "--method",
        "GET",
        "-H",
        "Accept: application/vnd.github+json",
        "-H",
        "X-GitHub-Api-Version: 2022-11-28",
        endpoint,
    ]
    try:
        proc = subprocess.run(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            stdin=subprocess.DEVNULL,
            env=gh_env,
            timeout=API_TIMEOUT_SECONDS,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as error:
        raise HybridError("GitHub API request failed") from error
    if proc.returncode != 0:
        raise HybridError("GitHub API request failed")
    if len(proc.stdout) > MAX_API_BYTES:
        raise HybridError("GitHub API response exceeded size limit")
    try:
        return json.loads(proc.stdout.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as error:
        raise HybridError("Invalid GitHub API response") from error


def list_paginated(base_endpoint: str, items_key: str, gh_env: dict[str, str]) -> list[dict]:
    collected: list[dict] = []
    expected_total: int | None = None
    sep = "&" if "?" in base_endpoint else "?"
    for page in range(1, MAX_PAGES + 1):
        payload = api_json(f"{base_endpoint}{sep}per_page=100&page={page}", gh_env)
        if not isinstance(payload, dict):
            raise HybridError("Invalid GitHub API response")
        total = payload.get("total_count")
        items = payload.get(items_key)
        if not _is_exact_int(total) or total < 0 or not isinstance(items, list):
            raise HybridError("Invalid GitHub API response")
        if expected_total is None:
            expected_total = total
        elif total != expected_total:
            raise HybridError("GitHub API listing changed during pagination")
        if not all(isinstance(item, dict) for item in items):
            raise HybridError("Invalid GitHub API response")
        collected.extend(items)
        if len(collected) >= expected_total:
            if len(collected) != expected_total:
                raise HybridError("GitHub API listing count mismatch")
            return collected
        if not items:
            raise HybridError("GitHub API listing was incomplete")
    raise HybridError("GitHub API listing exceeded page limit")


def is_matching_run(run: dict, public_sha: str, hybrid_revision: str, attempt: str) -> bool:
    run_id = run.get("id")
    triggering_actor = run.get("triggering_actor")
    title = f"Approved macOS {public_sha}"
    if attempt != "1":
        title += f" attempt {attempt}"
    return (
        _is_exact_int(run_id)
        and run_id > 0
        and run.get("event") == "workflow_dispatch"
        and run.get("path") == APPROVE_WORKFLOW_PATH
        and run.get("head_branch") == "main"
        and run.get("head_sha") == hybrid_revision
        and run.get("status") == "completed"
        and run.get("conclusion") == "success"
        and _is_exact_int(run.get("run_attempt"))
        and run["run_attempt"] == 1
        and run.get("display_title") == title
        and _is_owner(run.get("actor"))
        and (triggering_actor is None or _is_owner(triggering_actor))
        and _is_private_repo(run.get("repository"))
        and _is_private_repo(run.get("head_repository"))
    )


def find_approved_run(public_sha: str, hybrid_revision: str, gh_env: dict[str, str], attempt: str = "1") -> int:
    endpoint = (
        f"repos/{PRIVATE_REPO}/actions/workflows/{APPROVE_WORKFLOW}/runs"
        f"?event=workflow_dispatch&branch=main&head_sha={hybrid_revision}&status=success"
    )
    runs = list_paginated(endpoint, "workflow_runs", gh_env)
    matches = [run for run in runs if is_matching_run(run, public_sha, hybrid_revision, attempt)]
    if len(matches) != 1:
        raise HybridError("Expected exactly one matching approved macOS run")
    return matches[0]["id"]


def find_hybrid_artifact(
    run_id: int,
    public_sha: str,
    push_id: str,
    hybrid_revision: str,
    gh_env: dict[str, str],
    attempt: str = "1",
) -> tuple[int, int, str]:
    expected_name = f"hybrid-{public_sha}-{push_id}"
    if attempt != "1":
        expected_name += f"-{attempt}"
    endpoint = f"repos/{PRIVATE_REPO}/actions/runs/{run_id}/artifacts"
    artifacts = list_paginated(endpoint, "artifacts", gh_env)
    matches = [artifact for artifact in artifacts if artifact.get("name") == expected_name]
    if len(matches) != 1:
        raise HybridError("Expected a unique unexpired hybrid artifact")
    artifact = matches[0]
    artifact_id = artifact.get("id")
    if not _is_exact_int(artifact_id) or artifact_id <= 0 or artifact.get("expired") is not False:
        raise HybridError("Expected a unique unexpired hybrid artifact")
    workflow_run = artifact.get("workflow_run")
    if (
        not isinstance(workflow_run, dict)
        or not _is_exact_int(workflow_run.get("id"))
        or workflow_run["id"] != run_id
        or workflow_run.get("head_sha") != hybrid_revision
        or workflow_run.get("head_branch") != "main"
    ):
        raise HybridError("Hybrid artifact metadata failed verification")
    digest = artifact.get("digest")
    match = DIGEST_RE.fullmatch(digest) if isinstance(digest, str) else None
    if match is None:
        raise HybridError("Hybrid artifact is missing a valid sha256 digest")
    size_in_bytes = artifact.get("size_in_bytes")
    if not _is_exact_int(size_in_bytes) or size_in_bytes <= 0 or size_in_bytes > MAX_ZIP_BYTES:
        raise HybridError("Hybrid artifact size is missing or exceeds limit")
    return artifact_id, size_in_bytes, match.group(1)


def _open_exclusive(path: Path, mode: int):
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    return os.fdopen(os.open(path, flags, mode), "wb")


def download_artifact(
    artifact_id: int,
    dest: Path,
    expected_size: int,
    expected_sha256: str,
    gh_env: dict[str, str],
) -> None:
    cmd = [
        "gh",
        "api",
        "--hostname",
        "github.com",
        "--method",
        "GET",
        "-H",
        "Accept: application/vnd.github+json",
        "-H",
        "X-GitHub-Api-Version: 2022-11-28",
        f"repos/{PRIVATE_REPO}/actions/artifacts/{artifact_id}/zip",
    ]
    limit = min(expected_size, MAX_ZIP_BYTES)
    digest = hashlib.sha256()
    written = 0
    try:
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            stdin=subprocess.DEVNULL,
            env=gh_env,
        )
    except OSError as error:
        raise HybridError("Hybrid artifact download failed") from error
    try:
        if proc.stdout is None:
            raise HybridError("Hybrid artifact download failed")
        with _open_exclusive(dest, 0o600) as output:
            while True:
                chunk = proc.stdout.read(1024 * 1024)
                if not chunk:
                    break
                written += len(chunk)
                if written > limit:
                    proc.kill()
                    proc.wait(timeout=10)
                    raise HybridError("Downloaded hybrid artifact exceeded expected size")
                digest.update(chunk)
                output.write(chunk)
        returncode = proc.wait(timeout=DOWNLOAD_TIMEOUT_SECONDS)
    except HybridError:
        raise
    except (OSError, subprocess.SubprocessError) as error:
        proc.kill()
        try:
            proc.wait(timeout=10)
        except subprocess.SubprocessError:
            pass
        raise HybridError("Hybrid artifact download failed") from error
    finally:
        if proc.stdout is not None:
            proc.stdout.close()
    if returncode != 0:
        raise HybridError("Hybrid artifact download failed")
    if written != expected_size or not hmac.compare_digest(digest.hexdigest(), expected_sha256):
        raise HybridError("Downloaded hybrid artifact failed size or SHA-256 verification")


def extract_single_file(zip_path: Path, expected_file_name: str, dest: Path) -> int:
    try:
        with zipfile.ZipFile(zip_path, "r") as archive:
            items = archive.infolist()
            if len(items) != 1:
                raise HybridError("Hybrid artifact zip must contain exactly one safe expected file")
            info = items[0]
            if (
                info.filename != expected_file_name
                or info.is_dir()
                or (info.flag_bits & 0x1)
                or info.file_size <= 0
                or info.file_size > MAX_ARCHIVE_BYTES
                or (info.external_attr & 0x410)
                or (info.external_attr >> 28) not in (0, 8)
            ):
                raise HybridError("Hybrid artifact zip must contain exactly one safe expected file")
            if archive.testzip() is not None:
                raise HybridError("Hybrid artifact zip failed integrity verification")
            written = 0
            with archive.open(info, "r") as source, _open_exclusive(dest, 0o644) as output:
                while True:
                    chunk = source.read(1024 * 1024)
                    if not chunk:
                        break
                    written += len(chunk)
                    if written > info.file_size or written > MAX_ARCHIVE_BYTES:
                        raise HybridError("Hybrid artifact zip entry exceeded declared size")
                    output.write(chunk)
            if written != info.file_size:
                raise HybridError("Hybrid artifact zip entry size mismatch")
            return written
    except HybridError:
        raise
    except (zipfile.BadZipFile, zipfile.LargeZipFile, EOFError, OSError, RuntimeError, ValueError) as error:
        raise HybridError("Hybrid artifact zip must contain exactly one safe expected file") from error


def retrieve_and_verify(env: dict[str, str], csproj_path: Path = NATIVE_CSPROJ) -> tuple[Path, str, int]:
    public_sha, push_id, hybrid_revision, token, runner_temp = validate_env(env)
    version = read_version(csproj_path)
    expected_file_name = downloads.native_name(version, TARGET_RID)
    output_dir = runner_temp / OUTPUT_DIR_NAME
    if output_dir.exists() or output_dir.is_symlink():
        raise HybridError("Output directory already exists")
    gh_env = _gh_env(env, token)
    attempt = env["GITHUB_RUN_ATTEMPT"]
    run_id = find_approved_run(public_sha, hybrid_revision, gh_env, attempt)
    artifact_id, expected_size, expected_sha256 = find_hybrid_artifact(
        run_id, public_sha, push_id, hybrid_revision, gh_env, attempt
    )
    created_output = False
    try:
        with tempfile.TemporaryDirectory(prefix="sbl-hybrid-", dir=runner_temp) as work:
            work_path = Path(work)
            zip_path = work_path / "artifact.zip"
            staged_archive = work_path / expected_file_name
            download_artifact(artifact_id, zip_path, expected_size, expected_sha256, gh_env)
            archive_size = extract_single_file(zip_path, expected_file_name, staged_archive)
            try:
                downloads.check_native(staged_archive, version, TARGET_RID)
            except (
                release.CheckError,
                tarfile.TarError,
                zipfile.BadZipFile,
                EOFError,
                OSError,
                KeyError,
                UnicodeError,
                ValueError,
            ) as error:
                raise HybridError("Hybrid archive failed native payload verification") from error
            output_dir.mkdir(mode=0o755)
            created_output = True
            target = output_dir / expected_file_name
            os.replace(staged_archive, target)
            return target, expected_file_name, archive_size
    except Exception:
        if created_output:
            shutil.rmtree(output_dir, ignore_errors=True)
        raise


def main() -> int:
    try:
        _, file_name, size = retrieve_and_verify(dict(os.environ))
    except HybridError as error:
        print(f"error: Hybrid archive verification failed: {error}", file=sys.stderr)
        return 1
    except Exception:
        print("error: Hybrid archive verification failed: unexpected error", file=sys.stderr)
        return 1
    print(f"Verified hybrid archive for {TARGET_RID}: {file_name} ({size} bytes)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
