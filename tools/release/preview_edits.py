"""Construct review-only release candidate edits; never write to the checkout."""

from __future__ import annotations

import re
from pathlib import Path

import private_rehearsal as release


_VERSION = release.PUBLIC_VERSION_RE
_FILES = {
    "Directory.Build.props": (r"<Version>([^<]+)</Version>", 1),
    "Dockerfile": (r'org\.opencontainers\.image\.version="([^"]+)"', 1),
    "src/ServiceBusLite.Aspire.Hosting/ServiceBusLiteResourceBuilderExtensions.cs":
        (r'(?m)^\s*private const string DefaultImageTag = "([^"]+)";', 1),
    "src/ServiceBusLite.Aspire.Hosting/ServiceBusLiteToolResourceBuilderExtensions.cs":
        (r'(?m)^\s*private const string Version = "([^"]+)";', 1),
    "src/ServiceBusLite.Aspire.Hosting.Azure/AzureServiceBusLiteExtensions.cs":
        (r'(?m)^\s*private const string DefaultTag = "([^"]+)";', 1),
    "src/ServiceBusLite.Testcontainers/README.md":
        (r"(?:ghcr\.io/tombiddulph/servicebus-lite:|(?<![/.])tombiddulph/servicebus-lite:|ServiceBusLite\.Testcontainers --version )([^`\s]+)", 4),
    "src/ServiceBusLite.Testcontainers/ServiceBusLiteBuilder.cs":
        (r'(?m)^\s*public const string DefaultImageTag = "([^"]+)";', 1),
    "tests/ServiceBusLite.Aspire.Hosting.Tests/ServiceBusLiteResourceTests.cs":
        (r'ghcr\.io/tombiddulph/servicebus-lite:([^"]+)', 1),
    "tests/ServiceBusLite.Aspire.Hosting.Azure.Tests/AzureServiceBusLiteTests.cs":
        (r'ghcr\.io/tombiddulph/servicebus-lite:([^"]+)', 1),
    "tests/ServiceBusLite.Aspire.Hosting.Tests/ServiceBusLiteToolResourceTests.cs":
        (r'ServiceBusLite(?:\.([^"]+)\.nupkg|@([^"]+))', 4),
}


def _order(version: str) -> tuple[int, int, int, int]:
    base, _, preview = version.partition("-preview.")
    _, minor, patch = map(int, base.split("."))
    return minor, patch, not bool(preview), int(preview or 0)


def _notes(version: str, previous: str, github: bool) -> str:
    heading = "###" if github else "##"
    title = f"{'###' if github else '#'} Service Bus Lite {version}\n\n"
    roadmap = (f"https://github.com/tombiddulph/servicebus-lite/blob/v{version}/docs/roadmap.md"
               if github else release.ROADMAP_LINK)
    return f"""{title}**DRAFT — human review required before publication.**

{heading} Changes since {previous}

- TODO: Review and summarize changes since {previous}; do not publish this draft.

{heading} Artefacts and installation

Opt in to this exact version; stable installations remain available.

```sh
dnx ServiceBusLite@{version}
dotnet tool install --global ServiceBusLite.Mcp --version {version}
dotnet add package ServiceBusLite.Aspire.Hosting --version {version}
dotnet add package ServiceBusLite.Testing --version {version}
dotnet add package ServiceBusLite.Testcontainers --version {version}
docker pull ghcr.io/tombiddulph/servicebus-lite:{version}
```

{heading} Upgrade notes

- TODO: Describe migration steps and any breaking changes since {previous}.

{heading} Known compatibility differences

- TODO: Review compatibility and limitations for this candidate.
- Administration is unauthenticated; use trusted environments and synthetic data.
- See the [roadmap]({roadmap}) for outstanding compatibility work.

{heading} Rollback

Stop clients and the broker, restore the previous stable packages and pinned image,
and restore the pre-upgrade SQLite backup including WAL sidecars.
"""


def candidate_edits(repo: Path, version: str) -> dict[str, bytes]:
    """Return complete replacement bytes keyed by repository-relative path."""
    if not isinstance(version, str) or not _VERSION.fullmatch(version):
        raise ValueError("Expected a public 0.MINOR.PATCH[-preview.N] version")
    repo = Path(repo)
    try:
        versions = release.read_versions(repo)
        previous = versions[0]
        if not _VERSION.fullmatch(previous) or any(v != previous for v in versions):
            raise ValueError("Existing release versions disagree")
        if _order(version) <= _order(previous):
            raise ValueError("Candidate must be newer than the current version")
        edits: dict[str, bytes] = {}
        for path, (pattern, count) in _FILES.items():
            text = (repo / path).read_bytes().decode("utf-8")
            matches = list(re.finditer(pattern, text))
            if len(matches) != count:
                raise ValueError(f"{path}: expected {count} version references")
            for match in reversed(matches):
                group = next(i for i in range(1, len(match.groups()) + 1)
                             if match.group(i) is not None)
                if match.group(group) != previous:
                    raise ValueError(f"{path}: stale version pin")
                start, end = match.span(group)
                text = text[:start] + version + text[end:]
            edits[path] = text.encode("utf-8")

        path = "CHANGELOG.md"
        text = (repo / path).read_bytes().decode("utf-8")
        headers = list(re.finditer(r"(?m)^## \[Unreleased\]\s*$", text))
        sections = list(re.finditer(r"(?m)^## \[([^]]+)\]", text))
        if len(headers) != 1 or not sections or sections[0].group(1) != "Unreleased":
            raise ValueError("CHANGELOG.md: expected one leading Unreleased section")
        if any(m.group(1) == version for m in sections):
            raise ValueError("CHANGELOG.md: candidate already exists")
        if len(sections) < 2:
            raise ValueError("CHANGELOG.md: missing previous release section")
        insert = sections[1].start()
        section = (f"## [{version}](https://github.com/tombiddulph/servicebus-lite/"
                   f"releases/tag/v{version}) - DRAFT\n\n"
                   f"Human review required: summarize changes since {previous} in the "
                   f"[release notes](docs/release-notes/{version}.md).\n\n")
        edits[path] = (text[:insert] + section + text[insert:]).encode("utf-8")
        for suffix in (".md", ".github.md"):
            path = f"docs/release-notes/{version}{suffix}"
            if (repo / path).exists() or (repo / path).is_symlink():
                raise ValueError(f"{path}: release notes already exist")
            edits[path] = _notes(version, previous, suffix == ".github.md").encode("utf-8")
        return edits
    except (OSError, UnicodeError, release.CheckError) as error:
        raise ValueError(f"Cannot generate candidate: {error}") from error
