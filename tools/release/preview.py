#!/usr/bin/env python3
"""Discover the next preview without publishing; optionally apply candidate edits."""
import argparse
import difflib
import json
import re
import subprocess
import sys
import urllib.error
import urllib.request
from pathlib import Path

import managed
import private_rehearsal

ROOT = Path(__file__).resolve().parents[2]
OWNER = "tombiddulph"
REPO = "servicebus-lite"
PACKAGES = tuple(managed.PACKAGE_IDS[key] for key in managed.PACKAGE_KEYS)
RECOVERY = "See docs/maintainers/release-runbook.md for recovery."


class DiscoveryError(Exception):
    pass


class NotFound(DiscoveryError):
    pass


def run(*args, cwd=ROOT):
    try:
        return subprocess.check_output(args, cwd=cwd, text=True, stderr=subprocess.PIPE).strip()
    except (subprocess.CalledProcessError, OSError) as exc:
        if args[0] == "gh" and "/packages/" in args[-1]:
            if isinstance(exc, subprocess.CalledProcessError) and "(HTTP 404)" in (exc.stderr or ""):
                raise NotFound(f"No package at {args[-1]}") from exc
            raise DiscoveryError(f"Cannot read {args[-1]}; check GitHub Packages access (read:packages)") from exc
        raise DiscoveryError(f"Command failed: {args[0]}: {exc}") from exc


def http_json(url):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "servicebus-lite-preview"}), timeout=30) as response:
            return json.load(response)
    except urllib.error.HTTPError as exc:
        error = NotFound if exc.code == 404 else DiscoveryError
        raise error(f"Unable to read {url}: {exc}") from exc
    except (OSError, ValueError) as exc:
        raise DiscoveryError(f"Unable to read {url}: {exc}") from exc


def gh_pages(endpoint):
    # --slurp preserves page boundaries, including an empty last page.
    try:
        pages = json.loads(run("gh", "api", "--paginate", "--slurp", endpoint))
        if not isinstance(pages, list) or not all(isinstance(page, list) for page in pages):
            raise ValueError("unexpected response")
        return [item for page in pages for item in page]
    except (ValueError, TypeError) as exc:
        raise DiscoveryError(f"Invalid GitHub response for {endpoint}: {exc}") from exc


def validate_base(base):
    if not private_rehearsal.PUBLIC_VERSION_RE.fullmatch(base) or "-" in base:
        raise DiscoveryError("Target must be a stable 0.MINOR.PATCH version without v, suffix or metadata")


def remote_sha(repo):
    lines = run("git", "ls-remote", "--heads", "origin", "refs/heads/main", cwd=repo).splitlines()
    if len(lines) != 1 or not re.fullmatch(r"[0-9a-f]{40}\s+refs/heads/main", lines[0]):
        raise DiscoveryError("Cannot establish origin/main SHA")
    return lines[0].split()[0]


def changes_version(number):
    files = gh_pages(f"repos/{OWNER}/{REPO}/pulls/{number}/files?per_page=100")
    if len(files) >= 3000:
        raise DiscoveryError(f"GitHub may have truncated the file list for PR #{number}")
    for item in files:
        if item.get("filename") == "Directory.Build.props":
            patch = item.get("patch")
            if not patch or re.search(r"(?m)^[+-].*<Version>", patch):
                return True
    return False


def discover(repo, base):
    validate_base(base)
    sha = remote_sha(repo)
    if run("git", "rev-parse", "HEAD", cwd=repo) != sha:
        raise DiscoveryError("HEAD must equal current origin/main; update your checkout first")
    if run("git", "rev-parse", "--is-shallow-repository", cwd=repo) != "false":
        raise DiscoveryError("Full Git history is required")
    refs = run("git", "ls-remote", "--tags", "origin", cwd=repo)
    tags = {line.split("refs/tags/", 1)[1].removesuffix("^{}") for line in refs.splitlines() if "refs/tags/" in line}
    # Additions across all main history include candidates that were subsequently replaced.
    history = run("git", "log", "--format=", "-p", "--diff-merges=first-parent", "--no-ext-diff",
                  sha, "--", "Directory.Build.props", "CHANGELOG.md", cwd=repo)
    pattern = re.compile(rf"(?<![0-9A-Za-z.])v?({re.escape(base)}(?:-preview\.[1-9][0-9]*)?)(?![0-9A-Za-z.+-])")
    # Ignore example commands and incidental mentions in changelog prose.
    declarations = re.findall(r"(?m)^\+\s*(?:<Version>|## \[)([^<\]\n]+)", history)
    merged = {v for v in declarations if pattern.fullmatch(v)}
    prs = gh_pages(f"repos/{OWNER}/{REPO}/pulls?state=open&base=main&per_page=100")
    for pr in prs:
        if not isinstance(pr, dict) or not isinstance(pr.get("number"), int) or pr.get("state") != "open":
            raise DiscoveryError("Invalid GitHub pull request response")
        title = pr.get("title") or ""
        branch = (pr.get("head") or {}).get("ref") or ""
        if (pattern.search(title) or pattern.search(branch) or branch.startswith(f"preview/{base}-preview.")
                or changes_version(pr["number"])):
            raise DiscoveryError(f"Conflicting open PR #{pr.get('number')}; resolve it first")
    registries = {}
    for package in PACKAGES:
        try:
            data = http_json(f"https://api.nuget.org/v3-flatcontainer/{package.lower()}/index.json")
        except NotFound:
            if package not in (managed.MCP_ID, managed.TESTCONTAINERS_ID):
                raise
            data = {"versions": []}
        if (not isinstance(data, dict) or not isinstance(data.get("versions"), list)
                or not all(isinstance(v, str) for v in data["versions"])):
            raise DiscoveryError(f"Invalid NuGet response for {package}")
        registries[f"nuget:{package}"] = set(data["versions"])
        # The endpoint requires a token with package access even for some public packages.
        try:
            versions = gh_pages(f"users/{OWNER}/packages/nuget/{package}/versions?per_page=100")
        except NotFound:
            if package not in (managed.MCP_ID, managed.TESTCONTAINERS_ID):
                raise
            versions = []
        if any(not isinstance(v, dict) or not isinstance(v.get("name"), str) for v in versions):
            raise DiscoveryError(f"Invalid GitHub Packages response for {package}")
        registries[f"github:{package}"] = {v["name"] for v in versions}
    versions = gh_pages(f"users/{OWNER}/packages/container/{REPO}/versions?per_page=100")
    try:
        registries["ghcr"] = {tag for v in versions for tag in v["metadata"]["container"]["tags"]}
    except (KeyError, TypeError) as exc:
        raise DiscoveryError("Invalid GHCR response") from exc
    url = f"https://hub.docker.com/v2/repositories/{OWNER}/{REPO}/tags?page_size=100"
    docker_tags = set()
    seen = set()
    while url:
        if url in seen or not url.startswith("https://hub.docker.com/v2/"):
            raise DiscoveryError("Invalid Docker Hub pagination")
        seen.add(url)
        page = http_json(url)
        if not isinstance(page, dict) or not isinstance(page.get("results"), list) or "next" not in page:
            raise DiscoveryError("Invalid Docker Hub response")
        try:
            docker_tags.update(item["name"] for item in page["results"])
        except (KeyError, TypeError) as exc:
            raise DiscoveryError("Invalid Docker Hub tag") from exc
        url = page["next"]
    registries["dockerhub"] = docker_tags
    releases = gh_pages(f"repos/{OWNER}/{REPO}/releases?per_page=100")
    if any(not isinstance(r, dict) or not isinstance(r.get("tag_name"), str) for r in releases):
        raise DiscoveryError("Invalid GitHub Releases response")
    registries["release"] = {r["tag_name"].removeprefix("v") for r in releases}
    tag_versions = {t.removeprefix("v") for t in tags}
    all_versions = merged | tag_versions | set().union(*registries.values())
    if base in tag_versions or any(base in values for values in registries.values()):
        raise DiscoveryError(f"Stable {base} already exists; {RECOVERY}")
    for version in {t.removeprefix("v") for t in tags}:
        if version in tags and f"v{version}" in tags and pattern.fullmatch(version):
            raise DiscoveryError(f"Duplicate tags for {version}; {RECOVERY}")
    candidates = {v for v in all_versions if re.fullmatch(re.escape(base) + r"-preview\.[1-9][0-9]*", v)}
    for version in sorted(candidates):
        # Preview 1 shipped before the MCP tool joined the public feed.
        missing = {name for name, values in registries.items() if version not in values}
        present = set(registries) - missing
        if version == "0.2.0-preview.1":
            missing -= {f"nuget:{managed.MCP_ID}", f"github:{managed.MCP_ID}"}
        if present and missing:
            raise DiscoveryError(f"Partial release {version}: missing from {', '.join(sorted(missing))}. {RECOVERY}")
        if present and version not in tag_versions:
            raise DiscoveryError(f"Published release {version} has no tag. {RECOVERY}")
        if version in tag_versions and missing:
            raise DiscoveryError(f"Unresolved tagged release {version}. {RECOVERY}")
    n = max((int(v.rsplit(".", 1)[1]) for v in candidates), default=0) + 1
    return sha, f"{base}-preview.{n}", sorted(candidates)


def prepare_edits(repo, version):
    try:
        import preview_edits
        edits = preview_edits.candidate_edits(repo, version)
    except Exception as exc:
        raise DiscoveryError(f"Unable to generate candidate edits: {exc}") from exc
    if not isinstance(edits, dict) or not edits:
        raise DiscoveryError("Candidate edits must be a nonempty path-to-bytes dictionary")
    originals = {}
    for name, content in edits.items():
        if not isinstance(name, str) or not isinstance(content, bytes):
            raise DiscoveryError("Invalid candidate edit")
        path = Path(name)
        if path.is_absolute() or ".." in path.parts or str(path) != name or (repo / path).is_symlink():
            raise DiscoveryError(f"Unsafe edit path: {name}")
        resolved = (repo / path).resolve()
        if not resolved.is_relative_to(repo.resolve()):
            raise DiscoveryError(f"Unsafe edit path: {name}")
        originals[name] = resolved.read_bytes() if resolved.exists() else None
    return edits, originals


def print_diff(edits, originals):
    for name in sorted(edits):
        try:
            old = (originals[name] or b"").decode("utf-8").splitlines(keepends=True)
            new = edits[name].decode("utf-8").splitlines(keepends=True)
        except UnicodeDecodeError as exc:
            raise DiscoveryError(f"Non-UTF-8 candidate edit: {name}") from exc
        sys.stdout.writelines(difflib.unified_diff(old, new, fromfile=f"a/{name}" if originals[name] is not None else "/dev/null", tofile=f"b/{name}"))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target-version", required=True)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--expected-version")
    parser.add_argument("--expected-sha")
    parser.add_argument("--github-output", type=Path)
    args = parser.parse_args(argv)
    try:
        if args.apply and (not args.expected_version or not args.expected_sha):
            raise DiscoveryError("--apply requires --expected-version and --expected-sha")
        if args.apply and run("git", "status", "--porcelain", "--untracked-files=all", cwd=ROOT):
            raise DiscoveryError("Apply requires a clean checkout")
        if args.apply and run("git", "branch", "--show-current", cwd=ROOT) in ("", "main"):
            raise DiscoveryError("Apply requires a clean non-main branch")
        sha, version, candidates = discover(ROOT, args.target_version)
        print(f"Source SHA: {sha}\nProposed version: {version}\nPrevious candidates: {', '.join(candidates) or 'none'}")
        edits, originals = prepare_edits(ROOT, version)
        print_diff(edits, originals)
        if args.apply:
            if (version, sha) != (args.expected_version, args.expected_sha):
                raise DiscoveryError("Stale expected version or SHA")
            if discover(ROOT, args.target_version)[:2] != (sha, version):
                raise DiscoveryError("Discovery changed; proposal is stale")
            if run("git", "status", "--porcelain", "--untracked-files=all", cwd=ROOT):
                raise DiscoveryError("Checkout changed during discovery")
            for name, original in originals.items():
                path = ROOT / name
                if (path.read_bytes() if path.exists() else None) != original:
                    raise DiscoveryError(f"Edit drift: {name}")
            written = []
            try:
                for name, content in edits.items():
                    path = ROOT / name
                    path.parent.mkdir(parents=True, exist_ok=True)
                    written.append(name)
                    path.write_bytes(content)
            except OSError:
                for name in reversed(written):
                    path = ROOT / name
                    if originals[name] is None:
                        path.unlink(missing_ok=True)
                    else:
                        path.write_bytes(originals[name])
                raise
        if args.github_output:
            with args.github_output.open("a", encoding="utf-8") as output:
                output.write(f"version={version}\nsha={sha}\n")
        return 0
    except (DiscoveryError, OSError) as exc:
        print(f"preview: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
