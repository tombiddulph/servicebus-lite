#!/usr/bin/env python3
"""Finalize an immutable GitHub prerelease for tombiddulph/servicebus-lite.

This command is only for a separately approved, protected workflow after the
registry jobs and downloaded-asset verification have succeeded. It never
deletes tags, releases or assets. Any partial or ambiguous state fails closed
and requires manual inspection before another attempt.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from pathlib import Path
from urllib.parse import quote

import private_rehearsal as release

HOST = "github.com"
REPO = "tombiddulph/servicebus-lite"
REPO_API = f"repos/{REPO}"
RELEASE_QUERY = "?per_page=100"
_UNSET = object()


def artifact_names(version: str) -> tuple[str, ...]:
    return (
        f"ServiceBusLite.{version}.nupkg",
        f"ServiceBusLite.Aspire.Hosting.{version}.nupkg",
        f"ServiceBusLite.Testing.{version}.nupkg",
        f"servicebus-lite-{version}.multi.oci.tar",
        "multiarch.json",
        "LICENSE",
        "THIRD-PARTY-NOTICES.md",
        "SHA256SUMS",
        "release-notes.md",
    )


def parse_checksums(path: Path, names: set[str], hashes: dict[str, str]) -> None:
    try:
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeError) as error:
        raise release.CheckError(f"Cannot read SHA256SUMS: {error}") from error
    entries: dict[str, str] = {}
    for line_number, line in enumerate(text.splitlines(), 1):
        if not line:
            raise release.CheckError(f"SHA256SUMS line {line_number} is blank")
        match = re.fullmatch(r"([0-9a-f]{64}) [ *](.+)", line)
        if not match:
            raise release.CheckError(f"SHA256SUMS line {line_number} is malformed")
        digest, name = match.groups()
        if name in entries:
            raise release.CheckError(f"SHA256SUMS lists {name} more than once")
        entries[name] = digest
    expected = names - {"SHA256SUMS"}
    if set(entries) != expected:
        missing = sorted(expected - set(entries))
        unexpected = sorted(set(entries) - expected)
        raise release.CheckError(
            f"SHA256SUMS does not cover the exact files (missing={missing}, unexpected={unexpected})"
        )
    for name, digest in entries.items():
        if digest != hashes[name]:
            raise release.CheckError(f"SHA256SUMS hash mismatch for {name}")


def inspect_directory(directory: Path, version: str) -> tuple[dict[str, dict], str]:
    if directory.is_symlink():
        raise release.CheckError("Asset directory must not be a symlink")
    if not directory.is_dir():
        raise release.CheckError("Asset directory does not exist or is not a directory")
    expected_names = set(artifact_names(version))
    try:
        entries = list(directory.iterdir())
    except OSError as error:
        raise release.CheckError(f"Cannot read asset directory: {error}") from error
    actual_names = {entry.name for entry in entries}
    if actual_names != expected_names:
        missing = sorted(expected_names - actual_names)
        unexpected = sorted(actual_names - expected_names)
        raise release.CheckError(
            f"Asset directory must be flat and exact (missing={missing}, unexpected={unexpected})"
        )
    assets: dict[str, dict] = {}
    hashes: dict[str, str] = {}
    for entry in entries:
        if entry.is_symlink() or not entry.is_file():
            raise release.CheckError(f"Asset {entry.name} must be a regular non-symlink file")
        try:
            size = entry.stat().st_size
            digest = release.sha256_file(entry)
        except OSError as error:
            raise release.CheckError(f"Cannot read asset {entry.name}: {error}") from error
        if size == 0:
            raise release.CheckError(f"Asset {entry.name} is empty")
        assets[entry.name] = {"path": entry, "size": size, "sha256": digest}
        hashes[entry.name] = digest
    parse_checksums(directory / "SHA256SUMS", expected_names, hashes)
    try:
        notes = (directory / "release-notes.md").read_text(encoding="utf-8")
    except (OSError, UnicodeError) as error:
        raise release.CheckError(f"Cannot read release-notes.md: {error}") from error
    if not notes.strip():
        raise release.CheckError("release-notes.md is empty")
    return assets, notes


def is_not_found(stderr: str) -> bool:
    return re.search(r"HTTP\s+404\b", stderr) is not None


def run_gh(arguments: list[str], input_text: str | None = None, allow_not_found: bool = False) -> str | None:
    command = ["gh", *arguments]
    try:
        process = subprocess.run(
            command,
            input=input_text,
            text=True,
            capture_output=True,
            check=False,
        )
    except OSError as error:
        raise release.CheckError(f"Unable to run gh: {error}") from error
    if process.returncode != 0:
        stderr = process.stderr or ""
        if allow_not_found and is_not_found(stderr):
            return None
        detail = (stderr or process.stdout or "").strip().replace("\n", " ")[:400]
        raise release.CheckError(
            f"gh {arguments[0]} failed with exit {process.returncode}: {detail}"
        )
    return process.stdout


def api(
    method: str,
    endpoint: str,
    payload: object = _UNSET,
    allow_not_found: bool = False,
    paginate: bool = False,
) -> object:
    arguments = ["api", "--hostname", HOST, "--method", method]
    if paginate:
        arguments.extend(["--paginate", "--slurp"])
    input_text = None
    if payload is not _UNSET:
        arguments.extend(["--input", "-"])
        input_text = json.dumps(payload, sort_keys=True)
    arguments.append(endpoint)
    output = run_gh(arguments, input_text=input_text, allow_not_found=allow_not_found)
    if output is None:
        return None
    try:
        return json.loads(output)
    except json.JSONDecodeError as error:
        raise release.CheckError(
            f"GitHub API returned invalid JSON for {method} {endpoint}: {error}"
        ) from error


def tag_endpoint(tag: str) -> str:
    return f"{REPO_API}/git/ref/tags/{quote(tag, safe='')}"


def release_endpoint(release_id: int) -> str:
    return f"{REPO_API}/releases/{release_id}"


def check_immutability_confirmation() -> None:
    # The repository settings endpoint requires admin read, which an Actions
    # GITHUB_TOKEN does not have. The owner confirms this through the protected
    # final approval and dispatch input before this command is invoked.
    if os.environ.get("IMMUTABILITY_CONFIRMED") != "true":
        raise release.CheckError(
            "IMMUTABILITY_CONFIRMED=true is required from the protected owner approval"
        )


def check_main(commit: str) -> None:
    data = api("GET", f"{REPO_API}/commits/main")
    if not isinstance(data, dict) or data.get("sha") != commit:
        raise release.CheckError(f"main is no longer at candidate commit {commit}")


def list_releases() -> list[dict]:
    data = api("GET", f"{REPO_API}/releases{RELEASE_QUERY}", paginate=True)
    if not isinstance(data, list):
        raise release.CheckError("Release list response is ambiguous")
    if all(isinstance(page, list) for page in data):
        releases = [item for page in data for item in page]
    elif all(isinstance(item, dict) for item in data):
        releases = data
    else:
        raise release.CheckError("Release list response is ambiguous")
    if not all(isinstance(item, dict) for item in releases):
        raise release.CheckError("Release list response contains a non-object entry")
    return releases


def releases_with_tag(releases: list[dict], tag: str) -> list[dict]:
    matches = []
    for item in releases:
        if not isinstance(item.get("tag_name"), str):
            raise release.CheckError("Release list entry has no string tag_name")
        if item["tag_name"] == tag:
            matches.append(item)
    return matches


def check_tag_commit(tag: str, commit: str) -> None:
    data = api("GET", tag_endpoint(tag))
    if not isinstance(data, dict) or data.get("ref") != f"refs/tags/{tag}":
        raise release.CheckError(f"Tag {tag} ref is missing or ambiguous")
    target = data.get("object")
    if (
        not isinstance(target, dict)
        or target.get("type") != "commit"
        or target.get("sha") != commit
    ):
        raise release.CheckError(f"Tag {tag} does not point at commit {commit}")


def check_preconditions(tag: str, commit: str) -> None:
    check_immutability_confirmation()
    check_main(commit)
    existing_tag = api("GET", tag_endpoint(tag), allow_not_found=True)
    if existing_tag is not None:
        raise release.CheckError(f"Tag {tag} already exists or its state is ambiguous")
    if releases_with_tag(list_releases(), tag):
        raise release.CheckError(f"GitHub release for tag {tag} already exists")


def create_tag(tag: str, commit: str) -> None:
    ref = f"refs/tags/{tag}"
    data = api("POST", f"{REPO_API}/git/refs", {"ref": ref, "sha": commit})
    target = data.get("object") if isinstance(data, dict) else None
    if (
        not isinstance(data, dict)
        or data.get("ref") != ref
        or not isinstance(target, dict)
        or target.get("type") != "commit"
        or target.get("sha") != commit
    ):
        raise release.CheckError(f"Tag {tag} creation returned an unexpected or ambiguous response")


def get_release(release_id: int) -> dict:
    data = api("GET", release_endpoint(release_id))
    if not isinstance(data, dict):
        raise release.CheckError(f"Release {release_id} response is ambiguous")
    return data


def check_release_state(
    data: dict,
    release_id: int,
    tag: str,
    *,
    draft: bool,
    prerelease: bool,
) -> None:
    if (
        type(data.get("id")) is not int
        or data.get("id") != release_id
        or data.get("tag_name") != tag
        or data.get("draft") is not draft
        or data.get("prerelease") is not prerelease
    ):
        raise release.CheckError(f"Release {release_id} for {tag} has unexpected state")


def verify_assets(assets: object, expected: dict[str, dict]) -> None:
    if not isinstance(assets, list):
        raise release.CheckError("Release asset list response is ambiguous")
    by_name: dict[str, dict] = {}
    for asset in assets:
        if not isinstance(asset, dict) or not isinstance(asset.get("name"), str):
            raise release.CheckError("Release asset response is malformed")
        name = asset["name"]
        if name in by_name:
            raise release.CheckError(f"Release contains duplicate asset {name}")
        by_name[name] = asset
    if set(by_name) != set(expected):
        missing = sorted(set(expected) - set(by_name))
        unexpected = sorted(set(by_name) - set(expected))
        raise release.CheckError(
            f"Release assets are not exact (missing={missing}, unexpected={unexpected})"
        )
    for name, local in expected.items():
        asset = by_name[name]
        if type(asset.get("size")) is not int or asset["size"] != local["size"]:
            raise release.CheckError(f"Server size mismatch for asset {name}")
        if asset.get("digest") != f"sha256:{local['sha256']}":
            raise release.CheckError(f"Server SHA-256 mismatch for asset {name}")
        state = asset.get("state")
        if state is not None and state != "uploaded":
            raise release.CheckError(f"Server asset {name} is not uploaded")


def verify_server_assets(release_id: int, expected: dict[str, dict]) -> None:
    assets = api("GET", f"{release_endpoint(release_id)}/assets{RELEASE_QUERY}")
    verify_assets(assets, expected)


def create_draft(tag: str, commit: str, notes: str) -> int:
    data = api(
        "POST",
        f"{REPO_API}/releases",
        {
            "tag_name": tag,
            "target_commitish": commit,
            "name": tag,
            "body": notes,
            "draft": True,
            "prerelease": True,
            "make_latest": "false",
        },
    )
    if not isinstance(data, dict):
        raise release.CheckError("Draft release creation returned an unexpected response")
    release_id = data.get("id")
    if (
        type(release_id) is not int
        or release_id <= 0
        or data.get("tag_name") != tag
        or data.get("draft") is not True
        or data.get("prerelease") is not True
    ):
        raise release.CheckError("Draft release creation returned an unexpected or ambiguous response")
    if data.get("assets") not in (None, []):
        raise release.CheckError("New draft release unexpectedly contains assets")
    return release_id


def upload_assets(tag: str, paths: list[Path]) -> None:
    # No --clobber: existing assets are always an error, never overwritten.
    run_gh(["release", "upload", tag, *(str(path) for path in paths), "--repo", f"{HOST}/{REPO}"])


def recheck_before_publish(
    release_id: int,
    tag: str,
    commit: str,
    expected: dict[str, dict],
    *,
    expected_main: str | None = None,
) -> None:
    check_immutability_confirmation()
    check_main(expected_main or commit)
    check_tag_commit(tag, commit)
    draft = get_release(release_id)
    check_release_state(draft, release_id, tag, draft=True, prerelease=True)
    verify_server_assets(release_id, expected)
    matches = releases_with_tag(list_releases(), tag)
    if (
        len(matches) != 1
        or type(matches[0].get("id")) is not int
        or matches[0]["id"] != release_id
    ):
        raise release.CheckError(f"Releases for tag {tag} are ambiguous before publishing")


def publish_release(release_id: int, tag: str) -> dict:
    data = api(
        "PATCH",
        release_endpoint(release_id),
        {"draft": False, "prerelease": True, "make_latest": "false"},
    )
    if not isinstance(data, dict):
        raise release.CheckError("Publish response is ambiguous")
    check_release_state(data, release_id, tag, draft=False, prerelease=True)
    return data


def finalize(directory: Path, version: str, commit: str, *, expected_main: str | None = None) -> dict:
    if not isinstance(version, str) or not release.VERSION_RE.fullmatch(version):
        raise release.CheckError("VERSION must be an exact semantic version")
    if "-" not in version.split("+", 1)[0]:
        raise release.CheckError("VERSION must be a prerelease version")
    if not isinstance(commit, str) or not release.COMMIT_RE.fullmatch(commit):
        raise release.CheckError("COMMIT must be an exact lowercase 40-hex commit SHA")
    tag = f"v{version}"
    assets, notes = inspect_directory(Path(directory), version)
    expected = {
        name: {"size": assets[name]["size"], "sha256": assets[name]["sha256"]}
        for name in artifact_names(version)
    }
    check_preconditions(tag, expected_main or commit)
    try:
        create_tag(tag, commit)
        check_tag_commit(tag, commit)
    except release.CheckError as error:
        raise release.CheckError(
            f"Tag {tag} creation failed or is ambiguous; inspect the tag at {commit} before "
            f"retrying. No release was created. {error}"
        ) from error
    try:
        release_id = create_draft(tag, commit, notes)
    except release.CheckError as error:
        raise release.CheckError(
            f"Draft release creation for {tag} failed or is ambiguous; inspect existing "
            f"releases and tag {tag} before retrying. {error}"
        ) from error
    try:
        draft = get_release(release_id)
        check_release_state(draft, release_id, tag, draft=True, prerelease=True)
        verify_server_assets(release_id, {})
        upload_assets(tag, [assets[name]["path"] for name in artifact_names(version)])
        verify_server_assets(release_id, expected)
    except release.CheckError as error:
        raise release.CheckError(
            f"Draft release {release_id} for {tag} was not published and may be partial; "
            f"inspect release {release_id} and tag {tag} before manual cleanup or retry. {error}"
        ) from error
    try:
        recheck_before_publish(release_id, tag, commit, expected, expected_main=expected_main)
    except release.CheckError as error:
        raise release.CheckError(
            f"Pre-publish verification failed for draft release {release_id} ({tag}); it was "
            f"not published and may be partial. {error}"
        ) from error
    try:
        publish_release(release_id, tag)
    except release.CheckError as error:
        raise release.CheckError(
            f"Publishing release {release_id} for {tag} failed or is ambiguous; inspect the "
            f"release and tag before retrying. {error}"
        ) from error
    try:
        final = get_release(release_id)
        check_release_state(final, release_id, tag, draft=False, prerelease=True)
        if final.get("immutable") is not True:
            raise release.CheckError("Published release does not report immutable=true")
        verify_server_assets(release_id, expected)
        check_tag_commit(tag, commit)
    except release.CheckError as error:
        raise release.CheckError(
            f"Published release {release_id} for {tag} failed final verification; do not retry "
            f"or mutate it; inspect the immutable release and tag {tag} at {commit}. {error}"
        ) from error
    return final


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("version")
    parser.add_argument("commit")
    args = parser.parse_args(argv)
    try:
        final = finalize(args.directory, args.version, args.commit)
    except release.CheckError as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    print(
        f"Finalized immutable prerelease {final['tag_name']} "
        f"(release {final['id']}) with {len(final.get('assets', []))} server assets"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
