#!/usr/bin/env python3
"""Download trusted Test and Native AOT workflow artifacts for this main push.

The tool never uploads or publishes anything. It resolves successful main push
runs for the exact GITHUB_SHA and canonical repository, validates the run, job
and artifact provenance exposed by the GitHub API, verifies each downloaded ZIP
against the API SHA-256 digest, extracts it with strict path and size guards,
and stages the verified inputs for the existing release helpers.
"""

from __future__ import annotations

import argparse
import http.client
import json
import os
from pathlib import Path
import re
import shutil
import ssl
import stat
import sys
import tempfile
from urllib.error import HTTPError, URLError
from urllib.parse import urljoin, urlsplit
import urllib.request
import zipfile
import zlib

if str(Path(__file__).resolve().parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).resolve().parent))

import downloads
import managed as managed_build
import private_rehearsal as release

CheckError = release.CheckError

OWNER = "tombiddulph"
REPO = "servicebus-lite"
REPO_ID = 1507281708
API_ROOT = f"https://api.github.com/repos/{OWNER}/{REPO}/"
WORKFLOW_PATHS = {
    "test.yml": ".github/workflows/test.yml",
    "native-aot.yml": ".github/workflows/native-aot.yml",
}
TEST_JOBS = (
    "pack",
    "dotnet",
    "Java SDK live suite",
    "Python SDK smoke",
    "JavaScript SDK smoke",
    "Go SDK smoke",
    "Rust SDK smoke",
)
DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
MAX_JSON_BYTES = 4 * 1024 * 1024
MAX_ARCHIVE_BYTES = 2 * 1024 * 1024 * 1024
MAX_EXTRACTED_BYTES = 4 * 1024 * 1024 * 1024
MAX_EXTRACTED_ENTRIES = 20_000
MAX_REDIRECTS = 5
TIMEOUT_SECONDS = 60
CHUNK_SIZE = 1024 * 1024


def _token(env: dict[str, str]) -> str:
    token = env.get("GH_TOKEN", "")
    if (
        not isinstance(token, str)
        or not token
        or token != token.strip()
        or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in token)
    ):
        raise CheckError("GH_TOKEN must be a non-empty token without control characters")
    return token


def check_context(env: dict[str, str]) -> str:
    event = env.get("GITHUB_EVENT_NAME", "")
    ref = env.get("GITHUB_REF", "")
    if event in ("pull_request", "pull_request_target") or ref.startswith("refs/pull/"):
        raise CheckError("Refusing pull request context")
    if env.get("GITHUB_HEAD_REF") or env.get("GITHUB_BASE_REF"):
        raise CheckError("Refusing pull request context")
    if event not in ("push", "workflow_dispatch"):
        raise CheckError("Expected a main push or owner release dispatch context")
    if ref != "refs/heads/main":
        raise CheckError("Expected refs/heads/main")
    if env.get("GITHUB_REPOSITORY_ID") != str(REPO_ID):
        raise CheckError("Unexpected canonical repository id")
    repository = env.get("GITHUB_REPOSITORY")
    if repository is not None and repository != f"{OWNER}/{REPO}":
        raise CheckError("Unexpected canonical repository name")
    commit = env.get("GITHUB_SHA", "")
    if not release.COMMIT_RE.fullmatch(commit):
        raise CheckError("GITHUB_SHA must be a full lowercase commit SHA")
    _token(env)
    return commit


def resolve_version(repo: Path = release.ROOT) -> str:
    versions = release.read_versions(Path(repo))
    if not versions or len(set(versions)) != 1:
        raise CheckError("Expected matching package, native, Explorer and Dockerfile versions")
    version = versions[0]
    if not release.PUBLIC_VERSION_RE.fullmatch(version):
        raise CheckError(f"Unsupported public version: {version!r}")
    return version


def _validate_https_url(url: str) -> None:
    if not isinstance(url, str) or not url or url != url.strip():
        raise CheckError("Invalid HTTPS URL")
    if "\\" in url or any(ch.isspace() or ord(ch) < 0x20 or ord(ch) == 0x7F for ch in url):
        raise CheckError("Invalid HTTPS URL")
    try:
        parts = urlsplit(url)
        _ = parts.port
    except ValueError as error:
        raise CheckError("Malformed HTTPS URL") from error
    if parts.scheme != "https" or not parts.hostname or parts.username is not None or parts.password is not None:
        raise CheckError("Only plain HTTPS URLs are allowed")


def _https_opener() -> urllib.request.OpenerDirector:
    opener = urllib.request.OpenerDirector()
    opener.add_handler(urllib.request.ProxyHandler())
    opener.add_handler(urllib.request.UnknownHandler())
    opener.add_handler(urllib.request.HTTPSHandler(context=ssl.create_default_context()))
    opener.add_handler(urllib.request.HTTPDefaultErrorHandler())
    opener.add_handler(urllib.request.HTTPErrorProcessor())
    return opener


def _one_header(headers: object, name: str) -> list[str]:
    get_all = getattr(headers, "get_all", None)
    if callable(get_all):
        values = get_all(name)
        return list(values) if values else []
    return []


def _response_headers(response: object) -> object:
    headers = getattr(response, "headers", None)
    if headers is None and hasattr(response, "info"):
        headers = response.info()
    return headers


def _http_request(
    url: str,
    *,
    env: dict[str, str],
    accept: str,
    max_bytes: int,
    destination: Path | None = None,
) -> bytes | None:
    _validate_https_url(url)
    token = _token(env)
    api_host = "api.github.com"
    visited: set[str] = set()
    current = url
    opener = _https_opener()
    for hop in range(MAX_REDIRECTS + 1):
        if current in visited:
            raise CheckError("Redirect loop while contacting GitHub")
        visited.add(current)
        parts = urlsplit(current)
        headers = {"Accept": accept, "User-Agent": "servicebus-lite-ci-inputs/1.0"}
        if parts.hostname == api_host:
            headers["Authorization"] = f"Bearer {token}"
            headers["X-GitHub-Api-Version"] = "2022-11-28"
        request = urllib.request.Request(current, headers=headers, method="GET")
        try:
            with opener.open(request, timeout=TIMEOUT_SECONDS) as response:
                status = getattr(response, "status", None)
                if status is None:
                    status = response.getcode()
                if status != 200:
                    raise CheckError(f"Unexpected HTTP {status} from GitHub")
                response_headers = _response_headers(response)
                content_types = _one_header(response_headers, "Content-Type")
                if any(value.split(";", 1)[0].strip().lower() in ("text/html", "application/xhtml+xml")
                       for value in content_types):
                    raise CheckError("Unexpected HTML response from GitHub")
                length_values = _one_header(response_headers, "Content-Length")
                if length_values:
                    stripped = [value.strip() for value in length_values]
                    if len(set(stripped)) != 1 or not stripped[0].isdigit():
                        raise CheckError("Invalid Content-Length from GitHub")
                    if int(stripped[0]) > max_bytes:
                        raise CheckError("GitHub response exceeds configured size limit")
                if destination is None:
                    chunks: list[bytes] = []
                    total = 0
                    while True:
                        chunk = response.read(64 * 1024)
                        if not chunk:
                            break
                        total += len(chunk)
                        if total > max_bytes:
                            raise CheckError("GitHub response exceeds configured size limit")
                        chunks.append(chunk)
                    return b"".join(chunks)
                total = 0
                with destination.open("xb") as output:
                    while True:
                        chunk = response.read(CHUNK_SIZE)
                        if not chunk:
                            break
                        total += len(chunk)
                        if total > max_bytes:
                            raise CheckError("GitHub response exceeds configured size limit")
                        output.write(chunk)
                return None
        except HTTPError as error:
            code = error.code
            error_headers = error.headers
            try:
                error.close()
            except OSError:
                pass
            if code in (301, 302, 303, 307, 308):
                if hop >= MAX_REDIRECTS:
                    raise CheckError("Too many redirects from GitHub") from None
                locations = _one_header(error_headers, "Location")
                if len(locations) != 1 or not locations[0]:
                    raise CheckError("GitHub redirect is missing a single Location header")
                next_url = urljoin(current, locations[0])
                _validate_https_url(next_url)
                current = next_url
                continue
            raise CheckError(f"GitHub returned HTTP {code}") from None
        except CheckError:
            raise
        except (URLError, TimeoutError, ssl.SSLError, http.client.HTTPException, OSError) as error:
            raise CheckError(f"Request to GitHub failed: {type(error).__name__}") from error
    raise CheckError("Too many redirects from GitHub")


def api_json(path: str, *, env: dict[str, str]) -> dict:
    if path.startswith("/") or ".." in path.split("?")[0].split("/"):
        raise CheckError("Invalid GitHub API path")
    raw = _http_request(
        API_ROOT + path,
        env=env,
        accept="application/vnd.github+json",
        max_bytes=MAX_JSON_BYTES,
    )
    assert raw is not None
    try:
        doc = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise CheckError("GitHub API returned invalid JSON") from error
    if not isinstance(doc, dict):
        raise CheckError("GitHub API returned a non-object JSON response")
    return doc


def api_download(path: str, destination: Path, *, env: dict[str, str]) -> None:
    if path.startswith("/") or ".." in path.split("?")[0].split("/"):
        raise CheckError("Invalid GitHub API download path")
    _http_request(
        API_ROOT + path,
        env=env,
        accept="application/octet-stream",
        max_bytes=MAX_ARCHIVE_BYTES,
        destination=destination,
    )


def _list_field(doc: dict, field: str) -> list:
    value = doc.get(field)
    if not isinstance(value, list):
        raise CheckError(f"GitHub API response is missing {field}")
    total = doc.get("total_count")
    if total is not None and (type(total) is not int or total != len(value)):
        raise CheckError(f"Incomplete or inconsistent GitHub API {field} listing")
    return value


def _run_matches(run: object, workflow: str, commit: str) -> bool:
    if not isinstance(run, dict):
        return False
    if run.get("head_sha") != commit or run.get("head_branch") != "main":
        return False
    if run.get("event") != "push" or run.get("path") != WORKFLOW_PATHS[workflow]:
        return False
    head_repository = run.get("head_repository")
    if not isinstance(head_repository, dict) or head_repository.get("id") != REPO_ID:
        return False
    repository = run.get("repository")
    if repository is not None and (
        not isinstance(repository, dict) or repository.get("id") != REPO_ID
    ):
        return False
    return True


def select_run(workflow: str, commit: str, *, env: dict[str, str]) -> dict:
    if workflow not in WORKFLOW_PATHS:
        raise CheckError(f"Unsupported workflow: {workflow}")
    path = (
        f"actions/workflows/{workflow}/runs"
        f"?branch=main&head_sha={commit}&event=push&per_page=100"
    )
    runs = _list_field(api_json(path, env=env), "workflow_runs")
    matches = [run for run in runs if _run_matches(run, workflow, commit)]
    if len(matches) != 1:
        raise CheckError(
            f"Missing or ambiguous trusted {workflow} main push run for {commit}"
        )
    run = matches[0]
    run_id = run.get("id")
    if type(run_id) is not int or run_id <= 0:
        raise CheckError(f"Invalid {workflow} run id")
    attempt = run.get("run_attempt")
    if (type(attempt) is not int or attempt < 1 or
            (attempt > 1 and (run.get("triggering_actor") or {}).get("id") != 16706554)):
        raise CheckError(f"Refusing {workflow} rerun attempt {attempt!r}")
    if run.get("status") != "completed" or run.get("conclusion") != "success":
        raise CheckError(f"Selected {workflow} run is not a completed successful push")
    return run


def validate_jobs(run: dict, expected_jobs: tuple[str, ...] | list[str], *, env: dict[str, str]) -> dict:
    run_id = run["id"]
    attempt = run["run_attempt"]
    commit = run["head_sha"]
    jobs = _list_field(
        api_json(f"actions/runs/{run_id}/jobs?filter=latest&per_page=100", env=env),
        "jobs",
    )
    matched = {}
    if run["run_attempt"] > 1 and any(j.get("name") == "Retrieve hybrid macOS archive"
                                     and j.get("conclusion") == "success" for j in jobs):
        expected_jobs = [*expected_jobs, "Retrieve hybrid macOS archive"]
    for name in expected_jobs:
        matches = [
            job
            for job in jobs
            if isinstance(job, dict)
            and job.get("name") == name
            and job.get("run_id") == run_id
            and job.get("run_attempt") == attempt
            and job.get("head_sha") == commit
        ]
        if len(matches) != 1:
            raise CheckError(f"Missing or ambiguous trusted job {name!r} in run {run_id}")
        job = matches[0]
        if type(job.get("id")) is not int or job["id"] <= 0:
            raise CheckError(f"Invalid job id for {name!r}")
        if job.get("status") != "completed" or job.get("conclusion") != "success":
            raise CheckError(f"Job {name!r} did not complete successfully")
        matched[name] = job
    return matched


def validate_artifact(artifact: object, expected_name: str, run_id: int, commit: str) -> dict:
    if not isinstance(artifact, dict) or artifact.get("name") != expected_name:
        raise CheckError(f"Missing or invalid artifact {expected_name!r}")
    artifact_id = artifact.get("id")
    if type(artifact_id) is not int or artifact_id <= 0:
        raise CheckError(f"Invalid artifact id for {expected_name!r}")
    if artifact.get("expired") is not False:
        raise CheckError(f"Artifact {expected_name!r} is expired or has invalid expiry state")
    digest = artifact.get("digest")
    if not isinstance(digest, str) or not DIGEST_RE.fullmatch(digest):
        raise CheckError(f"Artifact {expected_name!r} has an invalid API digest")
    size = artifact.get("size_in_bytes")
    if size is not None and (
        type(size) is not int or size <= 0 or size > MAX_ARCHIVE_BYTES
    ):
        raise CheckError(f"Artifact {expected_name!r} has an invalid size")
    expected_url = f"{API_ROOT}actions/artifacts/{artifact_id}/zip"
    if artifact.get("archive_download_url") is not None and artifact["archive_download_url"] != expected_url:
        raise CheckError(f"Artifact {expected_name!r} has an unexpected download URL")
    workflow_run = artifact.get("workflow_run")
    if not isinstance(workflow_run, dict):
        raise CheckError(f"Artifact {expected_name!r} has no workflow run provenance")
    expected_provenance = {
        "id": run_id,
        "repository_id": REPO_ID,
        "head_repository_id": REPO_ID,
        "head_branch": "main",
        "head_sha": commit,
    }
    if any(workflow_run.get(key) != value for key, value in expected_provenance.items()):
        raise CheckError(f"Artifact {expected_name!r} has untrusted workflow run provenance")
    return artifact


def resolve_artifacts(
    run: dict,
    names: tuple[str, ...] | list[str],
    *,
    env: dict[str, str],
) -> dict[str, dict]:
    run_id = run["id"]
    commit = run["head_sha"]
    artifacts = _list_field(
        api_json(f"actions/runs/{run_id}/artifacts?per_page=100", env=env),
        "artifacts",
    )
    resolved: dict[str, dict] = {}
    for name in names:
        matches = [
            artifact
            for artifact in artifacts
            if isinstance(artifact, dict) and artifact.get("name") == name
        ]
        if len(matches) != 1:
            raise CheckError(f"Missing or ambiguous artifact {name!r} in run {run_id}")
        resolved[name] = validate_artifact(matches[0], name, run_id, commit)
    return resolved


def resolve_workflow(
    workflow: str,
    commit: str,
    expected_jobs: tuple[str, ...] | list[str],
    artifact_names: tuple[str, ...] | list[str],
    *,
    env: dict[str, str],
) -> dict[str, dict]:
    run = select_run(workflow, commit, env=env)
    jobs = validate_jobs(run, expected_jobs, env=env)
    artifacts = resolve_artifacts(run, artifact_names, env=env)
    if run["run_attempt"] > 1:
        # GitHub carries forward the original timestamps of successful jobs
        # when an owner retries only the failed jobs. Reject stale uploads.
        for name, artifact in artifacts.items():
            producer = "pack" if name == "managed" else f"Native AOT ({name.removeprefix('native-')})"
            if name == "native-osx-arm64" and "Retrieve hybrid macOS archive" in jobs:
                producer = "Retrieve hybrid macOS archive"
            job = jobs[producer]
            times = (job.get("started_at"), artifact.get("created_at"), job.get("completed_at"))
            if not all(isinstance(t, str) and re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", t)
                       for t in times) or not times[0] <= times[1] <= times[2]:
                raise CheckError(f"{name} does not belong to the successful {producer} job")
    return artifacts


def download_artifact(
    artifact: dict,
    destination: Path,
    *,
    env: dict[str, str],
) -> None:
    artifact_id = artifact["id"]
    path = f"actions/artifacts/{artifact_id}/zip"
    try:
        api_download(path, destination, env=env)
    except CheckError:
        raise
    except Exception as error:
        raise CheckError(f"Failed downloading artifact {artifact['name']!r}") from error
    if destination.is_symlink() or not destination.is_file():
        raise CheckError(f"Downloaded artifact {artifact['name']!r} is not a regular file")
    size = destination.stat().st_size
    if size <= 0 or size > MAX_ARCHIVE_BYTES:
        raise CheckError(f"Downloaded artifact {artifact['name']!r} has an invalid size")
    declared_size = artifact.get("size_in_bytes")
    if declared_size is not None and size != declared_size:
        raise CheckError(f"Downloaded artifact {artifact['name']!r} size does not match the API")
    actual = "sha256:" + release.sha256_file(destination)
    if actual != artifact["digest"]:
        raise CheckError(f"Downloaded artifact {artifact['name']!r} SHA-256 digest does not match the API")


def extract_zip(
    archive_path: Path,
    destination: Path,
    *,
    allowed_prefixes: tuple[str, ...] | None = None,
    expected_names: set[str] | None = None,
) -> list[str]:
    if destination.exists() or destination.is_symlink():
        raise CheckError(f"Extraction destination already exists: {destination}")
    destination.mkdir(mode=0o700, parents=True)
    names: list[str] = []
    try:
        with zipfile.ZipFile(archive_path) as archive:
            infos = archive.infolist()
            if not infos or len(infos) > MAX_EXTRACTED_ENTRIES:
                raise CheckError("Artifact ZIP has an invalid number of entries")
            total = 0
            seen_files: set[str] = set()
            seen_dirs: set[str] = set()
            file_infos: list[zipfile.ZipInfo] = []
            for info in infos:
                name = info.filename
                if (
                    not isinstance(name, str)
                    or not name
                    or "\\" in name
                    or "\x00" in name
                    or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in name)
                ):
                    raise CheckError(f"Unsafe artifact ZIP entry name: {name!r}")
                if info.flag_bits & 0x1:
                    raise CheckError(f"Encrypted artifact ZIP entry is not allowed: {name!r}")
                if type(info.file_size) is not int or info.file_size < 0:
                    raise CheckError(f"Invalid artifact ZIP entry size: {name!r}")
                is_directory = info.is_dir()
                if is_directory:
                    if not name.endswith("/"):
                        raise CheckError(f"Invalid artifact ZIP directory entry: {name!r}")
                    base = name[:-1]
                    normalized = release.normalize_archive_path(base)
                    if (
                        not normalized
                        or normalized != base
                        or base.startswith("/")
                        or "//" in base
                        or info.file_size != 0
                        or info.external_attr & 0x400
                        or (info.external_attr >> 28) not in (0, 4)
                    ):
                        raise CheckError(f"Unsafe artifact ZIP directory path: {name!r}")
                    if base in seen_files or base in seen_dirs:
                        raise CheckError(f"Duplicate artifact ZIP entry: {name!r}")
                    if allowed_prefixes is not None and not any(
                        base == prefix or base.startswith(prefix + "/")
                        for prefix in allowed_prefixes
                    ):
                        raise CheckError(f"Unexpected artifact ZIP top-level path: {name!r}")
                    seen_dirs.add(base)
                    continue
                normalized = release.normalize_archive_path(name)
                if not normalized or normalized != name or name.startswith("/") or "//" in name:
                    raise CheckError(f"Unsafe artifact ZIP entry path: {name!r}")
                if name in seen_files or name in seen_dirs:
                    raise CheckError(f"Duplicate artifact ZIP entry: {name!r}")
                if (
                    info.external_attr & 0x410
                    or (info.external_attr >> 28) not in (0, 8)
                ):
                    raise CheckError(f"Artifact ZIP entry is not a regular file: {name!r}")
                if info.file_size > MAX_EXTRACTED_BYTES or total + info.file_size > MAX_EXTRACTED_BYTES:
                    raise CheckError("Artifact ZIP expands beyond the configured size limit")
                total += info.file_size
                if allowed_prefixes is not None and not any(
                    name.startswith(prefix + "/") and len(name) > len(prefix) + 1
                    for prefix in allowed_prefixes
                ):
                    raise CheckError(f"Unexpected artifact ZIP top-level path: {name!r}")
                seen_files.add(name)
                names.append(name)
                file_infos.append(info)
            if not names:
                raise CheckError("Artifact ZIP contains no regular files")
            if expected_names is not None and set(names) != expected_names:
                raise CheckError(
                    f"Artifact ZIP contents do not match expected files: {sorted(set(names))}"
                )

            written_total = 0
            for info in file_infos:
                target = destination / info.filename
                target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
                flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
                try:
                    fd = os.open(target, flags, 0o600)
                except OSError as error:
                    raise CheckError(f"Cannot create extracted file {info.filename!r}: {error}") from error
                try:
                    with os.fdopen(fd, "wb") as output, archive.open(info, "r") as source:
                        written = 0
                        while chunk := source.read(CHUNK_SIZE):
                            written += len(chunk)
                            written_total += len(chunk)
                            if (
                                written > info.file_size
                                or written_total > MAX_EXTRACTED_BYTES
                                or written_total > total
                            ):
                                raise CheckError("Artifact ZIP exceeded its declared or allowed size")
                            output.write(chunk)
                        if written != info.file_size:
                            raise CheckError(f"Truncated artifact ZIP entry: {info.filename!r}")
                except CheckError:
                    raise
                except OSError as error:
                    raise CheckError(f"Cannot extract artifact ZIP entry {info.filename!r}") from error
            if written_total != total:
                raise CheckError("Artifact ZIP extracted size mismatch")
    except CheckError:
        raise
    except (
        zipfile.BadZipFile,
        zipfile.LargeZipFile,
        RuntimeError,
        NotImplementedError,
        zlib.error,
        EOFError,
        ValueError,
        OSError,
    ) as error:
        raise CheckError(f"Invalid or unsafe artifact ZIP: {error}") from error
    return names


def validate_native_candidate(directory: Path, version: str, rid: str) -> Path:
    name = downloads.native_name(version, rid)
    sidecar_name = name + ".sha256"
    entries = list(directory.iterdir())
    entry_names = {entry.name for entry in entries}
    if (
        name not in entry_names
        or not entry_names <= {name, sidecar_name}
        or any(entry.is_symlink() or not entry.is_file() for entry in entries)
    ):
        raise CheckError(f"Missing or altered native artifact output for {rid}")
    archive = directory / name
    digest = release.sha256_file(archive)
    expected_sidecar = f"{digest}  {name}\n"
    sidecar_path = directory / sidecar_name
    if sidecar_path.exists():
        try:
            sidecar = sidecar_path.read_text(encoding="utf-8")
        except (OSError, UnicodeError) as error:
            raise CheckError(f"Cannot read native checksum sidecar for {rid}") from error
        if sidecar != expected_sidecar:
            raise CheckError(f"Native checksum sidecar mismatch for {rid}")
    else:
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
        try:
            fd = os.open(sidecar_path, flags, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as output:
                output.write(expected_sidecar)
        except OSError as error:
            raise CheckError(f"Cannot write native checksum sidecar for {rid}") from error
    if archive.stat().st_size <= 0:
        raise CheckError(f"Native archive for {rid} must not be empty")
    return archive


def _prepare_output(output: Path, targets: tuple[str, ...]) -> Path:
    raw = Path(os.path.abspath(str(output)))
    if os.path.lexists(raw):
        info = os.lstat(raw)
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
            raise CheckError(f"Output path must be a non-symlink directory: {raw}")
    else:
        parent = raw.parent
        if not parent.exists() or parent.is_symlink() or not parent.is_dir():
            raise CheckError(f"Output parent must be an existing non-symlink directory: {parent}")
        try:
            os.mkdir(raw, 0o700)
        except OSError as error:
            raise CheckError(f"Cannot create output directory {raw}: {error}") from error
    for target in targets:
        if os.path.lexists(raw / target):
            raise CheckError(f"Output target already exists: {raw / target}")
    return raw


def prepare_inputs(
    output: Path,
    *,
    env: dict[str, str],
    managed_only: bool = False,
    linux_only: bool = False,
) -> dict[str, Path]:
    commit = check_context(env)
    version = resolve_version()
    targets = ("managed",) if managed_only else ("managed", "native")
    output = _prepare_output(output, ("managed", "native"))

    managed_artifact = resolve_workflow(
        "test.yml", commit, TEST_JOBS, ("managed",), env=env
    )["managed"]

    selected_rids: list[str] = []
    native_artifacts: dict[str, dict] = {}
    if not managed_only:
        release_rids = tuple(downloads.release_rids(version))
        selected_rids = list(release_rids)
        if linux_only:
            selected_rids = [rid for rid in selected_rids if rid.startswith("linux-")]
        if not selected_rids:
            raise CheckError("No native release platforms selected")
        expected_jobs = tuple(f"Native AOT ({rid})" for rid in selected_rids)
        names = tuple(f"native-{rid}" for rid in selected_rids)
        native_artifacts = resolve_workflow(
            "native-aot.yml", commit, expected_jobs, names, env=env
        )

    work = Path(tempfile.mkdtemp(prefix=".ci-inputs-", dir=output))
    try:
        artifacts_dir = work / "artifacts"
        staged = work / "staged"
        artifacts_dir.mkdir(mode=0o700)
        staged.mkdir(mode=0o700)

        managed_zip = artifacts_dir / "managed.zip"
        download_artifact(managed_artifact, managed_zip, env=env)
        managed = staged / "managed"
        extract_zip(managed_zip, managed, allowed_prefixes=("feed", "explorer"))
        try:
            managed_build.validate_managed_dir(managed, version)
        except managed_build.ManagedError as error:
            raise CheckError(str(error)) from error

        if not managed_only:
            native = staged / "native"
            native.mkdir(mode=0o700)
            for rid in selected_rids:
                name = f"native-{rid}"
                zip_path = artifacts_dir / f"{name}.zip"
                download_artifact(native_artifacts[name], zip_path, env=env)
                candidate = native / f"candidate-{rid}"
                extract_zip(zip_path, candidate)
                validate_native_candidate(candidate, version, rid)

        # Re-check both roots before the final rename so no verified output is overwritten.
        for target in ("managed", "native"):
            if os.path.lexists(output / target):
                raise CheckError(f"Output target already exists: {output / target}")
        moved: list[Path] = []
        try:
            for target in targets:
                source = staged / target
                destination = output / target
                os.rename(source, destination)
                moved.append(destination)
        except OSError as error:
            for destination in moved:
                shutil.rmtree(destination, ignore_errors=True)
            raise CheckError(f"Cannot move verified inputs into output: {error}") from error
        return {target: output / target for target in targets}
    finally:
        shutil.rmtree(work, ignore_errors=True)


def main(argv: list[str] | None = None, *, env: dict[str, str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path, help="Existing output directory")
    parser.add_argument("--managed-only", action="store_true", help="Only fetch managed Test inputs")
    parser.add_argument("--linux-only", action="store_true", help="Only fetch Linux native inputs")
    args = parser.parse_args(argv)
    active_env = dict(os.environ if env is None else env)
    try:
        prepared = prepare_inputs(
            args.output,
            env=active_env,
            managed_only=args.managed_only,
            linux_only=args.linux_only,
        )
    except CheckError as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    for name, path in prepared.items():
        print(f"{name}: {path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
