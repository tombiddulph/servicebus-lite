#!/usr/bin/env python3
"""Local private release rehearsal and artifact checks.

This tool never publishes, uploads, creates releases or modifies workflows,
secrets or repository visibility. It builds private artifacts into a staging
directory from the repository root Dockerfile with --pull=false, verifies them,
and stops for separate release-owner approvals.
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import io
import json
import os
import platform
import re
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile
import uuid
import zipfile
from pathlib import Path
from urllib.parse import urlsplit
import xml.etree.ElementTree as ET
from xml.sax.saxutils import escape as xml_escape

try:
    import managed as managed_mod
    import mcp_tool
except ImportError:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import managed as managed_mod
    import mcp_tool

ROOT = Path(__file__).resolve().parents[2]
TOOL_ID = "ServiceBusLite"
ASPIRE_ID = "ServiceBusLite.Aspire.Hosting"
TESTING_ID = "ServiceBusLite.Testing"
MCP_ID = mcp_tool.MCP_ID
TESTCONTAINERS_ID = "ServiceBusLite.Testcontainers"
PACKAGE_KEYS = ("tool", "aspire", "testing", "mcp", "testcontainers")
# Source label expected in the Dockerfile, packages and OCI image for this candidate.
# Approval record locations are deliberately not hard-coded; see load_approval_record_config.
REPO_URL = "https://github.com/tombiddulph/servicebus-lite"
ROADMAP_LINK = "../roadmap.md"
APPROVAL_RECORD_CONFIG_FORMAT = "servicebus-lite-approval-record-config/v1"
APPROVAL_RECORD_CONFIG_ENV = "SBL_APPROVAL_RECORD_CONFIG"

VERSION_RE = re.compile(
    r"^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)"
    r"(?:-[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?"
    r"(?:\+[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?$"
)
# Public promotion is narrower than the versions allowed for private builds.
PUBLIC_VERSION_RE = re.compile(r"0\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)(?:-preview\.[1-9][0-9]*)?")
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
COMMIT_RE = re.compile(r"^[0-9a-f]{40}$")
NOTICE_NAME_RE = re.compile(
    r"^(?:LICENSE|LICENCE|NOTICE|THIRD[-_ ]?PARTY[-_ ]?NOTICES?)(?:\.[^/]*)?$",
    re.IGNORECASE,
)
FORBIDDEN_PACKAGE_RE = re.compile(
    r"^\.env($|\.)|^(appsettings.*|config|secrets)\.json$|"
    r"\.(db|sqlite3?)(-.*)?$|\.(log|trx|pem|pfx|key|pdb|dbg|PackageAssets\.json)$",
    re.IGNORECASE,
)
SPDX_RE = re.compile(r"^[a-zA-Z0-9.+() -]+$")
EXPECTED_LICENSE_SPDX = "Apache-2.0"
OCI_LICENSE_LABEL = "org.opencontainers.image.licenses"
OCI_REVISION_LABEL = "org.opencontainers.image.revision"
PACKAGE_REQUIRED_ROOT_FILES = ("README.md", "LICENSE", "THIRD-PARTY-NOTICES.md")
NOTICE_CONTENT_FILES = ("LICENSE", "THIRD-PARTY-NOTICES.md")
IMAGE_NOTICE_CONTENT_FILES = (
    ("/app/LICENSE", "LICENSE"),
    ("/app/THIRD-PARTY-NOTICES.md", "THIRD-PARTY-NOTICES.md"),
)

# Actual repository project paths. The package IDs and project directory names
# differ for the .NET tool because the legacy combined ServiceBusLite project
# was removed when the broker, headless tool and Explorer host were split.
PROJECTS = {
    "tool": "src/ServiceBusLite.Tool/ServiceBusLite.Tool.csproj",
    "aspire": "src/ServiceBusLite.Aspire.Hosting/ServiceBusLite.Aspire.Hosting.csproj",
    "testing": "src/ServiceBusLite.Testing/ServiceBusLite.Testing.csproj",
    "mcp": mcp_tool.MCP_PROJECT,
    "testcontainers": "src/ServiceBusLite.Testcontainers/ServiceBusLite.Testcontainers.csproj",
}
NATIVE_PROJECT = "src/ServiceBusLite.Native/ServiceBusLite.Native.csproj"
EXPLORER_HOST_PROJECT = "src/ServiceBusLite.Explorer.Host/ServiceBusLite.Explorer.Host.csproj"
ASPIRE_AZURE_PROJECT = "src/ServiceBusLite.Aspire.Hosting.Azure/ServiceBusLite.Aspire.Hosting.Azure.csproj"
ASPIRE_INPROCESS_PROJECT = "src/ServiceBusLite.Aspire.Hosting.InProcess/ServiceBusLite.Aspire.Hosting.InProcess.csproj"
RELEASE_PROJECTS = (
    PROJECTS["tool"],
    PROJECTS["aspire"],
    PROJECTS["testing"],
    PROJECTS["mcp"],
    PROJECTS["testcontainers"],
    NATIVE_PROJECT,
    EXPLORER_HOST_PROJECT,
    ASPIRE_AZURE_PROJECT,
    ASPIRE_INPROCESS_PROJECT,
)

# Actual payloads produced by the native layout. The legacy managed broker,
# Explorer Razor assets and AMQPNetLite must never appear in the broker
# packages or OCI image.
TOOL_REQUIRED_FILES = (
    "tools/net11.0/any/ServiceBusLite.Tool.dll",
    "tools/net11.0/any/ServiceBusLite.Tool.runtimeconfig.json",
    "tools/net11.0/any/ServiceBusLite.Native.dll",
    "tools/net11.0/any/ServiceBusLite.Broker.dll",
    "tools/net11.0/any/ServiceBusLite.Management.dll",
    "tools/net11.0/any/DotnetToolSettings.xml",
)
TESTING_REQUIRED_FILES = (
    f"lib/net11.0/{TESTING_ID}.dll",
    "lib/net11.0/ServiceBusLite.Native.dll",
    "lib/net11.0/ServiceBusLite.Broker.dll",
    "lib/net11.0/ServiceBusLite.Management.dll",
)
ASPIRE_REQUIRED_FILES = (
    f"lib/net10.0/{ASPIRE_ID}.dll",
    f"lib/net11.0/{ASPIRE_ID}.dll",
)
TESTCONTAINERS_REQUIRED_FILES = tuple(
    f"lib/{framework}/{TESTCONTAINERS_ID}.{extension}"
    for framework in ("net10.0", "net11.0") for extension in ("dll", "xml")
)
IMAGE_APP_FILES = frozenset(
    {
        "app/ServiceBusLite.Native",
        "app/libe_sqlite3.so",
        "app/LICENSE",
        "app/THIRD-PARTY-NOTICES.md",
    }
)
IMAGE_FORBIDDEN_SUFFIXES = (
    ".dll",
    ".pdb",
    ".dbg",
    ".dmp",
    ".exe",
    ".runtimeconfig.json",
    ".deps.json",
)
IMAGE_FORBIDDEN_PATHS = frozenset(
    {
        "bin/sh",
        "usr/bin/sh",
        "bin/bash",
        "usr/bin/bash",
        "usr/bin/apt",
        "usr/bin/apt-get",
        "usr/bin/dpkg",
        "usr/bin/dotnet",
        "usr/share/dotnet",
    }
)
EXPLORER_HOST_REQUIRED_FILES = (
    "ServiceBusLite.Explorer.Host.dll",
    "ServiceBusLite.Explorer.Host.runtimeconfig.json",
    "ServiceBusLite.Explorer.Host.deps.json",
    "ServiceBusLite.Explorer.dll",
    "ServiceBusLite.Management.dll",
    "wwwroot/_framework/blazor.web.js",
    "wwwroot/_framework/blazor.server.js",
    "wwwroot/_content/ServiceBusLite.Explorer/json-editor.js",
)

ARTIFACTS = {
    "tool": {
        "id": TOOL_ID,
        "kind": "dotnet-tool",
        "destination": "nuget-tool",
        "filename": f"{TOOL_ID}.{{version}}.nupkg",
    },
    "aspire": {
        "id": ASPIRE_ID,
        "kind": "aspire-nuget-package",
        "destination": "nuget-aspire",
        "filename": f"{ASPIRE_ID}.{{version}}.nupkg",
    },
    "testing": {
        "id": TESTING_ID,
        "kind": "testing-nuget-package",
        "destination": "nuget-testing",
        "filename": f"{TESTING_ID}.{{version}}.nupkg",
    },
    "mcp": {
        "id": MCP_ID,
        "kind": "dotnet-tool",
        "destination": "nuget-mcp",
        "filename": f"{MCP_ID}.{{version}}.nupkg",
    },
    "testcontainers": {
        "id": TESTCONTAINERS_ID,
        "kind": "testcontainers-nuget-package",
        "destination": "nuget-testcontainers",
        "filename": f"{TESTCONTAINERS_ID}.{{version}}.nupkg",
    },
    "oci": {
        "id": "servicebus-lite",
        "kind": "oci-image",
        "destination": "oci-image",
        "filename": "servicebus-lite-{version}.oci.tar",
    },
}
DESTINATIONS = {v["destination"]: k for k, v in ARTIFACTS.items()}
STAGING_TOP = (
    "artifacts",
    "inventories",
    "notices",
    "provenance.json",
    "release-notes.md",
    "checksums.sha256",
    "evidence",
    "approvals",
)
WORKFLOW_PUBLISH_PATTERNS = [
    r"dotnet\s+nuget\s+push",
    r"\bnuget\s+push\b",
    r"\bdocker\s+push\b",
    r"\bpodman\s+push\b",
    r"\boras\s+push\b",
    r"\bcrane\s+push\b",
    r"buildx\b[^\n]*--push",
    r"\btwine\s+upload\b",
    r"\bnpm\s+publish\b",
    r"\bgh\s+release\b",
    r"softprops/action-gh-release",
    r"actions/create-release",
    r"upload-release-asset",
    r"\bdocker\s+login\b",
    r"\bghcr\.io\b",
]


NETWORK_PREFIX: list[str] = []
NETWORK_ISOLATION = "not configured"


def configure_network_isolation() -> None:
    """Prevent local build tools from contacting registries when the OS permits it."""
    global NETWORK_PREFIX, NETWORK_ISOLATION
    if NETWORK_PREFIX or NETWORK_ISOLATION != "not configured":
        return
    if shutil.which("unshare"):
        probe = subprocess.run(
            ["unshare", "-n", "true"],
            text=True,
            capture_output=True,
            check=False,
        )
        if probe.returncode == 0:
            NETWORK_PREFIX = ["unshare", "-n"]
            NETWORK_ISOLATION = "Linux network namespace (unshare -n)"
            return
    NETWORK_ISOLATION = "offline package sources only; network namespace unavailable"


class CheckError(Exception):
    pass


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def diagnostic(code: str, message: str) -> str:
    return f"[{code}] {message}"


def has_diagnostic(diagnostics: list[str], code: str) -> bool:
    return any(d.startswith(f"[{code}]") for d in diagnostics)


def run(command: list[str], cwd: Path, env: dict[str, str] | None = None) -> str:
    actual_command = [*NETWORK_PREFIX, *command]
    process = subprocess.run(
        actual_command,
        cwd=str(cwd),
        env=env,
        text=True,
        capture_output=True,
        check=False,
    )
    if process.returncode != 0:
        detail = (process.stderr or process.stdout or "").strip()
        if len(detail) > 2000:
            detail = detail[-2000:]
        raise CheckError(f"{' '.join(command[:3])} exited {process.returncode}: {detail}")
    return process.stdout.strip()


def git(repo: Path, *args: str) -> str:
    return run(["git", *args], repo)


def repo_state(repo: Path) -> tuple[str, str, bool]:
    commit = git(repo, "rev-parse", "HEAD")
    tree = git(repo, "rev-parse", "HEAD^{tree}")
    clean = git(repo, "status", "--porcelain", "--untracked-files=all") == ""
    return commit, tree, clean


def _parse_xml(path: Path) -> ET.Element:
    try:
        return ET.parse(path).getroot()
    except (OSError, ET.ParseError) as error:
        raise CheckError(f"{path} could not be read as XML: {error}") from error


def parse_csproj_version(path: Path) -> str:
    root = _parse_xml(path)
    values = [
        e.text.strip()
        for e in root.iter()
        if e.tag.rsplit("}", 1)[-1] == "PackageVersion" and e.text and e.text.strip()
    ]
    if len(values) != 1:
        raise CheckError(f"{path} must declare exactly one PackageVersion")
    return values[0]


def parse_directory_build_version(path: Path) -> str:
    root = _parse_xml(path)
    values = [
        (e.text or "").strip()
        for e in root.iter()
        if e.tag.rsplit("}", 1)[-1] == "Version" and (e.text or "").strip()
    ]
    if len(values) != 1:
        raise CheckError(f"{path} must declare exactly one Version")
    return values[0]


def read_dockerfile(repo: Path) -> tuple[str, str]:
    text = (repo / "Dockerfile").read_text(encoding="utf-8")
    version = re.search(r'org\.opencontainers\.image\.version="([^"]+)"', text)
    source = re.search(r'org\.opencontainers\.image\.source="([^"]+)"', text)
    if not version or not source:
        raise CheckError("Dockerfile is missing the OCI version or source label")
    return version.group(1), source.group(1)


def read_versions(repo: Path) -> tuple[str, ...]:
    version = parse_directory_build_version(repo / "Directory.Build.props")
    if not VERSION_RE.fullmatch(version):
        raise CheckError(f"Invalid version in Directory.Build.props: {version!r}")
    for project in RELEASE_PROJECTS:
        root = _parse_xml(repo / project)
        for node in root.iter():
            tag = node.tag.rsplit("}", 1)[-1]
            if tag in ("Version", "PackageVersion"):
                raise CheckError(
                    f"{project} must not declare {tag}; release versions are declared centrally in Directory.Build.props"
                )
    for source, constant in (
        ("ServiceBusLite.Aspire.Hosting/ServiceBusLiteResourceBuilderExtensions.cs", "DefaultImageTag"),
        ("ServiceBusLite.Aspire.Hosting/ServiceBusLiteToolResourceBuilderExtensions.cs", "Version"),
        ("ServiceBusLite.Aspire.Hosting.Azure/AzureServiceBusLiteExtensions.cs", "DefaultTag"),
        ("ServiceBusLite.Testcontainers/ServiceBusLiteBuilder.cs", "DefaultImageTag"),
    ):
        text = (repo / "src" / source).read_text(encoding="utf-8")
        visibility = "public" if source.startswith("ServiceBusLite.Testcontainers/") else "private"
        if re.findall(rf'(?m)^\s*{visibility} const string {constant} = "([^"]+)";', text) != [version]:
            raise CheckError(f"{source}: {constant} must match the tool version")
    versions = [version for _ in PACKAGE_KEYS]
    return (*versions, read_dockerfile(repo)[0])


def format_version(artifact: str, version: str) -> str:
    return ARTIFACTS[artifact]["filename"].format(version=version)


def source_inputs(repo: Path) -> dict[str, str]:
    paths = [
        "Directory.Build.props",
        "Directory.Build.targets",
        "Directory.Packages.props",
        PROJECTS["tool"],
        PROJECTS["aspire"],
        PROJECTS["testing"],
        PROJECTS["mcp"],
        PROJECTS["testcontainers"],
        NATIVE_PROJECT,
        EXPLORER_HOST_PROJECT,
        "docs/testing.md",
        "src/ServiceBusLite.Tool/README.md",
        "src/ServiceBusLite.Aspire.Hosting/README.md",
        mcp_tool.MCP_README,
        "src/ServiceBusLite.Testcontainers/README.md",
        "src/ServiceBusLite.Testcontainers/ServiceBusLiteBuilder.cs",
        "tools/release/mcp_tool.py",
        "src/ServiceBusLite.Native/Program.cs",
        "src/ServiceBusLite.Explorer.Host/Program.cs",
        "src/ServiceBusLite.Explorer/ServiceBusLite.Explorer.csproj",
        "src/ServiceBusLite.Explorer/wwwroot/json-editor.js",
        "tools/json-editor/package-lock.json",
        "tools/release/generate_notices.py",
        "tools/release/licenses/dotnet-extensions-LICENSE.txt",
        "tools/release/licenses/modelcontextprotocol-csharp-sdk-LICENSE.txt",
        "tools/release/licenses/wcwidth-LICENSE.txt",
        "tools/release/licenses/xenoatom-ansi-LICENSE.txt",
        "tools/release/licenses/xenoatom-terminal-LICENSE.txt",
        ".dockerignore",
        "Dockerfile",
        "global.json",
        "CHANGELOG.md",
        "LICENSE",
        "THIRD-PARTY-NOTICES.md",
    ]
    result = {}
    for rel in paths:
        path = repo / rel
        if not path.is_file():
            raise CheckError(f"Required source input is missing: {rel}")
        result[rel] = sha256_file(path)
    return result


def parse_nuspec(path: Path) -> tuple[dict, list[str]]:
    with zipfile.ZipFile(path) as archive:
        names = archive.namelist()
        nuspec_names = [n for n in names if "/" not in n and n.endswith(".nuspec")]
        if len(nuspec_names) != 1:
            raise CheckError(f"{path.name} must contain exactly one root nuspec")
        data = archive.read(nuspec_names[0])
    root = ET.fromstring(data)
    ns = root.tag.split("}")[0] + "}" if root.tag.startswith("{") else ""
    metadata = root.find(f"{ns}metadata")
    if metadata is None:
        raise CheckError(f"{path.name} nuspec has no metadata")

    def child(name: str):
        return metadata.find(f"{ns}{name}")

    license_el = child("license")
    license_value = None
    if license_el is not None:
        license_value = {"type": license_el.attrib.get("type", ""), "value": (license_el.text or "").strip()}
    repo_el = child("repository")
    repository = dict(repo_el.attrib) if repo_el is not None else {}
    package_types = []
    ptypes = child("packageTypes")
    if ptypes is not None:
        package_types = [t.attrib.get("name", "") for t in ptypes]
    symbols = []
    if metadata.find(f"{ns}readme") is not None:
        symbols.append("readme")
    info = {
        "id": (child("id").text or "").strip() if child("id") is not None else "",
        "version": (child("version").text or "").strip() if child("version") is not None else "",
        "authors": (child("authors").text or "").strip() if child("authors") is not None else "",
        "description": (child("description").text or "").strip() if child("description") is not None else "",
        "license": license_value,
        "licenseUrl": (child("licenseUrl").text or "").strip() if child("licenseUrl") is not None else None,
        "repository": repository,
        "packageTypes": package_types,
        "symbols": symbols,
        "projectUrl": (child("projectUrl").text or "").strip() if child("projectUrl") is not None else None,
        "readme": (child("readme").text or "").strip() if child("readme") is not None else None,
    }
    return info, names


def normalize_archive_path(name: str) -> str:
    """Normalize a zip/tar entry path to a canonical root-relative POSIX path."""
    text = name.replace("\\", "/")
    while text.startswith("/"):
        text = text[1:]
    parts: list[str] = []
    for part in text.split("/"):
        if part in ("", "."):
            continue
        if part == "..":
            return ""
        parts.append(part)
    return "/".join(parts)


def package_license_diagnostics(filename: str, meta: dict) -> list[str]:
    license_info = meta.get("license")
    if (
        not isinstance(license_info, dict)
        or license_info.get("type") != "expression"
        or license_info.get("value") != EXPECTED_LICENSE_SPDX
    ):
        return [
            diagnostic(
                "license-mismatch",
                f"{filename} license metadata must be an SPDX expression exactly {EXPECTED_LICENSE_SPDX!r}, got {license_info!r}",
            )
        ]
    return []


def package_repository_diagnostics(filename: str, meta: dict, expected_commit: str) -> list[str]:
    diagnostics: list[str] = []
    if meta.get("readme") != "README.md":
        diagnostics.append(diagnostic("package-incomplete", f"{filename} must declare README.md"))
    repository = meta.get("repository") or {}
    if repository.get("type") != "git":
        diagnostics.append(
            diagnostic(
                "provenance-mismatch",
                f"{filename} repository type {repository.get('type')!r} != 'git'",
            )
        )
    if repository.get("url") != REPO_URL:
        diagnostics.append(
            diagnostic(
                "provenance-mismatch",
                f"{filename} repository url {repository.get('url')!r} != {REPO_URL!r}",
            )
        )
    repo_commit = repository.get("commit")
    if repo_commit != expected_commit:
        diagnostics.append(
            diagnostic(
                "commit-mismatch",
                f"{filename} repository commit {repo_commit!r} != {expected_commit}",
            )
        )
    return diagnostics


def package_root_file_diagnostics(path: Path, repo: Path) -> list[str]:
    diagnostics: list[str] = []
    with zipfile.ZipFile(path) as archive:
        matches: dict[str, list[zipfile.ZipInfo]] = {name: [] for name in PACKAGE_REQUIRED_ROOT_FILES}
        for info in archive.infolist():
            if info.is_dir():
                continue
            normalized = normalize_archive_path(info.filename)
            if normalized in matches:
                matches[normalized].append(info)
        for required in PACKAGE_REQUIRED_ROOT_FILES:
            infos = matches[required]
            if not infos:
                diagnostics.append(
                    diagnostic("package-incomplete", f"{path.name} missing root {required}")
                )
                continue
            if len(infos) > 1:
                diagnostics.append(
                    diagnostic("package-invalid", f"{path.name} has duplicate root {required}")
                )
                continue
            data = archive.read(infos[0])
            if required == "README.md":
                try:
                    populated = bool(data.decode("utf-8").strip())
                except UnicodeDecodeError:
                    populated = False
                if not populated:
                    diagnostics.append(
                        diagnostic("package-incomplete", f"{path.name} root README.md is not populated")
                    )
                continue
            repo_path = repo / required
            if not repo_path.is_file():
                diagnostics.append(
                    diagnostic(
                        "notice-mismatch",
                        f"repository {required} is missing; cannot verify {path.name} root {required}",
                    )
                )
                continue
            if data != repo_path.read_bytes():
                diagnostics.append(
                    diagnostic(
                        "notice-mismatch",
                        f"{path.name} root {required} content does not match repository {required}",
                    )
                )
    return diagnostics


def image_notice_content_diagnostics(image: dict, repo: Path) -> list[str]:
    diagnostics: list[str] = []
    notice_files = image.get("appNoticeFiles", {})
    for image_path, repo_name in IMAGE_NOTICE_CONTENT_FILES:
        normalized = normalize_archive_path(image_path)
        recorded = notice_files.get(normalized)
        if not isinstance(recorded, dict):
            diagnostics.append(
                diagnostic("missing-notice", f"OCI image final filesystem is missing {image_path}")
            )
            continue
        repo_path = repo / repo_name
        if not repo_path.is_file():
            diagnostics.append(
                diagnostic(
                    "notice-mismatch",
                    f"repository {repo_name} is missing; cannot verify OCI {image_path}",
                )
            )
            continue
        expected = repo_path.read_bytes()
        if recorded.get("sha256") != sha256_bytes(expected) or recorded.get("size") != len(expected):
            diagnostics.append(
                diagnostic(
                    "notice-mismatch",
                    f"OCI {image_path} content does not match repository {repo_name}",
                )
            )
    return diagnostics


def package_entries(path: Path) -> list[dict]:
    entries = []
    with zipfile.ZipFile(path) as archive:
        for info in archive.infolist():
            if info.is_dir():
                continue
            data = archive.read(info.filename)
            entries.append(
                {
                    "path": info.filename.replace("\\", "/"),
                    "size": len(data),
                    "sha256": sha256_bytes(data),
                }
            )
    entries.sort(key=lambda item: item["path"])
    return entries


def dependency_inventory(assets_path: Path) -> list[dict]:
    if not assets_path.exists():
        raise CheckError(f"Missing restore assets file {assets_path}")
    data = json.loads(assets_path.read_text(encoding="utf-8"))
    packages_path = Path(data["project"]["restore"]["packagesPath"])
    dependencies = []
    for name, library in data["libraries"].items():
        if library.get("type") != "package":
            continue
        dep_id, dep_version = name.split("/", 1)
        package_dir = packages_path / library["path"]
        nuspec = package_dir / f"{dep_id.lower()}.nuspec"
        if not nuspec.exists():
            raise CheckError(f"Missing cached nuspec for {name}")
        # Nuspecs in the package cache are not zip containers.
        root = ET.parse(nuspec).getroot()
        ns = root.tag.split("}")[0] + "}" if root.tag.startswith("{") else ""
        metadata = root.find(f"{ns}metadata")
        license_el = metadata.find(f"{ns}license") if metadata is not None else None
        license_url_el = metadata.find(f"{ns}licenseUrl") if metadata is not None else None
        entry = {
            "id": dep_id,
            "version": dep_version,
            "licenseType": None,
            "license": "undeclared",
            "licenseUrl": (license_url_el.text or "").strip() if license_url_el is not None else None,
            "resolvedLicenseFile": None,
            "licenseTextSha256": None,
            "licenseText": None,
            "resolved": False,
        }
        if license_el is not None:
            kind = license_el.attrib.get("type", "")
            value = (license_el.text or "").strip()
            entry["licenseType"] = kind
            if kind == "expression":
                if SPDX_RE.match(value):
                    entry["license"] = value
                    entry["resolved"] = True
                else:
                    entry["license"] = "review-required"
            elif kind == "file":
                entry["license"] = value
                candidates = [
                    p
                    for p in package_dir.rglob("*")
                    if p.is_file() and p.name.lower() == Path(value).name.lower()
                ]
                if candidates:
                    license_file = sorted(candidates)[0]
                    raw = license_file.read_bytes()
                    text = raw.decode("utf-8", errors="replace")
                    entry["resolvedLicenseFile"] = value
                    entry["licenseText"] = text[:20000]
                    entry["licenseTextSha256"] = sha256_bytes(raw)
                    entry["resolved"] = True
        elif entry["licenseUrl"]:
            entry["license"] = "license-url-only-review-required"
            # This transitive MSAL dependency predates NuGet's licence metadata.
            # Accept only its reviewed, bundled MIT text; never fetch a licence URL.
            if (name == "System.Security.Cryptography.ProtectedData/4.5.0"
                    and entry["licenseUrl"] == "https://github.com/dotnet/corefx/blob/master/LICENSE.TXT"):
                path = package_dir / "LICENSE.TXT"
                if path.is_file() and not path.is_symlink():
                    raw = path.read_bytes()
                    digest = sha256_bytes(raw)
                    if digest == "d7a68596ab69b06f51ca278a6545148e4269a9381c26d597c13df5d88e08cf5b":
                        entry.update(licenseType="file", license="MIT", resolvedLicenseFile=path.name,
                                     licenseText=raw.decode(), licenseTextSha256=digest, resolved=True)
        dependencies.append(entry)
    dependencies.sort(key=lambda item: (item["id"].lower(), item["version"]))
    return dependencies


def package_payload_diagnostics(path: Path, artifact: str, names: list[str] | None = None) -> list[str]:
    """Validate the actual package payload for the native broker split."""
    diagnostics: list[str] = []
    if names is None:
        with zipfile.ZipFile(path) as archive:
            names = archive.namelist()
    required = {
        "tool": TOOL_REQUIRED_FILES,
        "aspire": ASPIRE_REQUIRED_FILES,
        "testing": TESTING_REQUIRED_FILES,
        "mcp": mcp_tool.REQUIRED_MCP_FILES,
        "testcontainers": TESTCONTAINERS_REQUIRED_FILES,
    }[artifact]
    for name in required:
        if name not in names:
            diagnostics.append(diagnostic("package-incomplete", f"{path.name} missing {name}"))
    if artifact == "tool" and "tools/net11.0/any/DotnetToolSettings.xml" in names:
        with zipfile.ZipFile(path) as archive:
            settings = archive.read("tools/net11.0/any/DotnetToolSettings.xml").decode("utf-8", errors="replace")
        if "servicebus-lite" not in settings:
            diagnostics.append(
                diagnostic("package-incomplete", f"{path.name} DotnetToolSettings.xml does not declare servicebus-lite")
            )

    legacy: list[str] = []
    explorer: list[str] = []
    for name in names:
        normalized = normalize_archive_path(name)
        lower = normalized.lower()
        base = Path(normalized).name.lower()
        if base in ("servicebuslite.dll", "amqp.net.dll") or "amqpnetlite" in lower:
            legacy.append(normalized)
        if (
            "servicebuslite.explorer" in lower
            or "/wwwroot/" in f"/{lower}"
            or lower.startswith("wwwroot/")
            or "json-editor.js" in lower
            or "staticwebassets" in lower
        ):
            explorer.append(normalized)
    if legacy:
        diagnostics.append(
            diagnostic(
                "legacy-package-payload",
                f"{path.name} contains legacy broker or AMQPNetLite payload: {', '.join(sorted(set(legacy))[:5])}",
            )
        )
    if explorer:
        diagnostics.append(
            diagnostic(
                "unexpected-package-payload",
                f"{path.name} contains Explorer or web payload outside the separate host: {', '.join(sorted(set(explorer))[:5])}",
            )
        )
    return diagnostics


def mcp_package_diagnostics(path: Path, repo: Path, version: str) -> list[str]:
    try:
        mcp_tool.verify_mcp_package(path, repo, version)
    except (mcp_tool.McpPackageError, OSError, zipfile.BadZipFile, ET.ParseError) as error:
        return [diagnostic("package-invalid", str(error))]
    return []


def testcontainers_package_diagnostics(path: Path, repo: Path) -> list[str]:
    """Check the dependency-only package contract and source README."""
    problems = []
    with zipfile.ZipFile(path) as archive:
        names = archive.namelist()
        nuspec = next(name for name in names if "/" not in name and name.endswith(".nuspec"))
        root = ET.fromstring(archive.read(nuspec))
        ns = root.tag.split("}")[0] + "}" if root.tag.startswith("{") else ""
        deps = root.find(f"{ns}metadata/{ns}dependencies")
        groups = list(deps) if deps is not None else []
        if (len(groups) != 2 or {g.get("targetFramework") for g in groups} != {"net10.0", "net11.0"}
                or any(g.tag != f"{ns}group" or len(g) != 1
                       or g[0].tag != f"{ns}dependency" or g[0].get("id") != "Testcontainers"
                       for g in groups)):
            problems.append(diagnostic("package-invalid", f"{path.name} must declare only Testcontainers in net10.0 and net11.0 dependency groups"))
        readme = repo / "src/ServiceBusLite.Testcontainers/README.md"
        if "README.md" not in names or not readme.is_file() or archive.read("README.md") != readme.read_bytes():
            problems.append(diagnostic("package-invalid", f"{path.name} README.md does not match repository source"))
    return problems


def inspect_package(
    path: Path,
    artifact: str,
    expected_version: str,
    assets_path: Path,
    expected_commit: str,
    repo: Path | None = None,
) -> tuple[dict, list[str]]:
    diagnostics: list[str] = []
    repo = Path(repo) if repo is not None else ROOT
    meta, names = parse_nuspec(path)
    entries = package_entries(path)
    expected_id = ARTIFACTS[artifact]["id"]
    if meta["id"] != expected_id:
        diagnostics.append(diagnostic("version-mismatch", f"{path.name} id {meta['id']} != {expected_id}"))
    if meta["version"] != expected_version:
        diagnostics.append(diagnostic("version-mismatch", f"{path.name} version {meta['version']} != {expected_version}"))
    diagnostics.extend(package_license_diagnostics(path.name, meta))
    diagnostics.extend(package_repository_diagnostics(path.name, meta, expected_commit))
    diagnostics.extend(package_root_file_diagnostics(path, repo))
    if artifact == "tool" and "DotnetTool" not in meta["packageTypes"]:
        diagnostics.append(diagnostic("package-incomplete", f"{path.name} is not a DotnetTool package"))
    diagnostics.extend(package_payload_diagnostics(path, artifact, names))
    if artifact == "mcp":
        diagnostics.extend(mcp_package_diagnostics(path, repo, expected_version))
    if artifact == "testcontainers":
        diagnostics.extend(testcontainers_package_diagnostics(path, repo))

    notice_paths = sorted(e["path"] for e in entries if NOTICE_NAME_RE.match(Path(e["path"]).name))
    forbidden = sorted(e["path"] for e in entries if FORBIDDEN_PACKAGE_RE.search(Path(e["path"]).name))
    if forbidden:
        diagnostics.append(diagnostic("sensitive-package-data", f"{path.name} contains forbidden entries: {', '.join(forbidden[:5])}"))
    deps = dependency_inventory(assets_path)
    prerelease = [f"{d['id']}/{d['version']}" for d in deps if "-" in d["version"]]
    if prerelease:
        diagnostics.append(diagnostic("prerelease-dependency", f"{path.name} depends on prerelease packages: {', '.join(prerelease)}"))

    inventory = {
        "format": "servicebus-lite-artifact-inventory/v1",
        "artifact": {
            "id": expected_id,
            "kind": ARTIFACTS[artifact]["kind"],
            "destination": ARTIFACTS[artifact]["destination"],
            "version": expected_version,
            "filename": path.name,
            "size": path.stat().st_size,
            "sha256": sha256_file(path),
        },
        "package": {
            "metadata": meta,
            "entries": entries,
            "noticePaths": notice_paths,
            "forbiddenPaths": forbidden,
        },
        "dependencies": deps,
    }
    return inventory, diagnostics


def inspect_explorer_host_publish(
    directory: Path, repo: Path | None = None
) -> tuple[dict, list[str]]:
    """Verify the separate managed Explorer host publish output and offline assets."""
    diagnostics: list[str] = []
    repo = Path(repo) if repo is not None else ROOT
    entries: list[dict] = []
    by_name: dict[str, Path] = {}
    for item in sorted(directory.rglob("*")):
        if item.is_dir():
            continue
        rel = item.relative_to(directory).as_posix()
        if item.is_symlink() or not item.is_file():
            diagnostics.append(diagnostic("explorer-host-invalid", f"Explorer host output contains non-regular entry: {rel}"))
            continue
        by_name[rel] = item
        entries.append(
            {
                "path": rel,
                "size": item.stat().st_size,
                "sha256": sha256_file(item),
            }
        )
    for required in EXPLORER_HOST_REQUIRED_FILES:
        if required not in by_name:
            diagnostics.append(diagnostic("explorer-host-incomplete", f"Explorer host publish output missing {required}"))
        elif by_name[required].stat().st_size == 0:
            diagnostics.append(diagnostic("explorer-host-incomplete", f"Explorer host publish output has empty {required}"))
    for rel, path in by_name.items():
        base = Path(rel).name
        lower = rel.lower()
        if FORBIDDEN_PACKAGE_RE.search(base):
            diagnostics.append(diagnostic("explorer-host-invalid", f"Explorer host output contains forbidden entry {rel}"))
        if (
            base.lower() in (
                "servicebuslite.dll",
                "servicebuslite.native.dll",
                "servicebuslite.broker.dll",
                "servicebuslite.tool.dll",
                "servicebuslite.tool",
                "microsoft.azure.amqp.dll",
                "amqp.net.dll",
            )
            or "amqpnetlite" in lower
        ):
            diagnostics.append(
                diagnostic(
                    "explorer-host-boundary",
                    f"Explorer host output must not contain broker or transport payload {rel}",
                )
            )
    source_bundle = repo / "src" / "ServiceBusLite.Explorer" / "wwwroot" / "json-editor.js"
    published_bundle = by_name.get("wwwroot/_content/ServiceBusLite.Explorer/json-editor.js")
    if published_bundle is not None:
        if not source_bundle.is_file():
            diagnostics.append(
                diagnostic(
                    "explorer-host-invalid",
                    "repository json-editor.js is missing; cannot verify offline Explorer assets",
                )
            )
        elif published_bundle.read_bytes() != source_bundle.read_bytes():
            diagnostics.append(
                diagnostic(
                    "explorer-host-invalid",
                    "published json-editor.js does not match the checked-in offline bundle",
                )
            )
    inventory = {
        "format": "servicebus-lite-explorer-host-inventory/v1",
        "entries": entries,
    }
    return inventory, diagnostics


def notice_file_names(entries: list[str]) -> list[str]:
    return sorted(p for p in entries if NOTICE_NAME_RE.match(Path(p).name))


def inspect_image_tar(path: Path, *, manifest_desc: dict | None = None) -> dict:
    archive_entries = []

    def read_member(archive: tarfile.TarFile, name: str) -> bytes:
        member = archive.getmember(name)
        stream = archive.extractfile(member)
        if stream is None:
            raise CheckError(f"Unable to read {name} from {path.name}")
        return stream.read()

    with tarfile.open(path, mode="r:*") as outer:
        regular = [m for m in outer.getmembers() if m.isfile()]
        for member in regular:
            stream = outer.extractfile(member)
            digest = hashlib.sha256()
            size = 0
            if stream is not None:
                for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                    digest.update(chunk)
                    size += len(chunk)
            archive_entries.append({"path": member.name, "size": size, "sha256": digest.hexdigest()})
        names = {m.name for m in regular}

        config_meta = None
        layers: list[str] = []
        image_format = "unknown"
        if "manifest.json" in names and manifest_desc is None:
            image_format = "docker-save"
            manifest = json.loads(read_member(outer, "manifest.json"))
            if len(manifest) != 1:
                raise CheckError("Expected one image in the single-platform rehearsal")
            item = manifest[0]
            config_meta = json.loads(read_member(outer, item["Config"]))
            layers = [str(x) for x in item.get("Layers", [])]
        elif "index.json" in names:
            image_format = "oci-layout"
            index = json.loads(read_member(outer, "index.json"))
            if manifest_desc is None:
                descriptors = index.get("manifests", [])
                if len(descriptors) != 1 or "manifest" not in descriptors[0].get("mediaType", ""):
                    raise CheckError("Expected one image manifest in the single-platform rehearsal")
                manifest_desc = descriptors[0]
            manifest_blob = "blobs/sha256/" + manifest_desc["digest"].split(":", 1)[1]
            manifest = json.loads(read_member(outer, manifest_blob))
            config_desc = manifest["config"]
            config_blob = "blobs/sha256/" + config_desc["digest"].split(":", 1)[1]
            config_meta = json.loads(read_member(outer, config_blob))
            layers = []
            for layer in manifest.get("layers", []):
                if isinstance(layer, dict) and "digest" in layer:
                    layers.append("blobs/sha256/" + layer["digest"].split(":", 1)[1])
        if config_meta is None:
            raise CheckError("Unsupported OCI archive format")

        layer_inventory = []
        final_entries: dict[str, dict] = {}
        for layer_name in layers:
            if layer_name not in names:
                layer_inventory.append({"path": layer_name, "missing": True})
                continue
            raw = read_member(outer, layer_name)
            layer_digest = sha256_bytes(raw)
            entries_count = 0
            app_files = []
            notice_paths = set()
            layer_entries: list[tuple[str, str, dict | None]] = []
            whiteouts: list[tuple[str, str]] = []
            try:
                with tarfile.open(fileobj=io.BytesIO(raw), mode="r:*") as inner:
                    for m in inner.getmembers():
                        clean = normalize_archive_path(m.name)
                        if not clean:
                            continue
                        base = clean.rsplit("/", 1)[-1]
                        parent = clean.rsplit("/", 1)[0] if "/" in clean else ""
                        if base == ".wh..wh..opq":
                            whiteouts.append(("opaque", parent))
                            continue
                        if base.startswith(".wh."):
                            target = f"{parent}/{base[4:]}" if parent else base[4:]
                            whiteouts.append(("whiteout", target))
                            continue
                        metadata = {
                            "mode": m.mode,
                            "uid": m.uid,
                            "gid": m.gid,
                        }
                        if m.isdir():
                            layer_entries.append((clean, "dir", {"type": "directory", **metadata}))
                            continue
                        if m.issym():
                            layer_entries.append(
                                (clean, "symlink", {"type": "symlink", "linkname": m.linkname, **metadata})
                            )
                            continue
                        if not m.isfile():
                            layer_entries.append((clean, "non-file", {"type": "non-file", **metadata}))
                            continue
                        entries_count += 1
                        if NOTICE_NAME_RE.match(Path(clean).name):
                            notice_paths.add(clean)
                        app_entry = None
                        if clean == "app" or clean.startswith("app/"):
                            stream = inner.extractfile(m)
                            digest = hashlib.sha256()
                            size = 0
                            prefix = b""
                            if stream is not None:
                                for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                                    if len(prefix) < 20:
                                        prefix += chunk[: 20 - len(prefix)]
                                    digest.update(chunk)
                                    size += len(chunk)
                            app_entry = {
                                "path": clean,
                                "size": size,
                                "sha256": digest.hexdigest(),
                                **metadata,
                            }
                            if len(prefix) >= 20:
                                elf_type = int.from_bytes(prefix[16:18], "little")
                                elf_machine = int.from_bytes(prefix[18:20], "little")
                                app_entry["elf"] = {
                                    "class": prefix[4],
                                    "endian": prefix[5],
                                    "type": elf_type,
                                    "machine": elf_machine,
                                }
                            app_files.append(app_entry)
                        layer_entries.append(
                            (
                                clean,
                                "file",
                                {
                                    "type": "file",
                                    "size": app_entry["size"] if app_entry else m.size,
                                    **metadata,
                                    **({"sha256": app_entry["sha256"]} if app_entry else {}),
                                    **({"elf": app_entry["elf"]} if app_entry and "elf" in app_entry else {}),
                                },
                            )
                        )
            except tarfile.TarError as error:
                raise CheckError(f"Unable to read layer {layer_name} from {path.name}: {error}")
            # OCI whiteouts in an upper layer hide matching paths from lower layers.
            for whiteout_kind, target in whiteouts:
                if whiteout_kind == "opaque":
                    prefix = f"{target}/" if target else ""
                    for key in [k for k in final_entries if k.startswith(prefix)]:
                        del final_entries[key]
                else:
                    for key in [
                        k
                        for k in final_entries
                        if k == target or k.startswith(f"{target}/")
                    ]:
                        del final_entries[key]
            for clean, _entry_kind, metadata in layer_entries:
                if metadata is None:
                    continue
                if metadata["type"] == "directory":
                    final_entries[clean] = dict(metadata)
                else:
                    for key in [k for k in final_entries if k.startswith(f"{clean}/")]:
                        del final_entries[key]
                    final_entries[clean] = dict(metadata)
            layer_inventory.append(
                {
                    "path": layer_name,
                    "sha256": layer_digest,
                    "entries": entries_count,
                    "noticePaths": sorted(notice_paths),
                    "appFiles": sorted(app_files, key=lambda x: x["path"]),
                }
            )

        app_entries = {
            key: dict(entry)
            for key, entry in sorted(final_entries.items())
            if key == "app" or key.startswith("app/")
        }
        app_notice_files = {
            key: {"size": entry["size"], "sha256": entry["sha256"]}
            for key, entry in sorted(app_entries.items())
            if entry.get("type") == "file"
            and key.startswith("app/")
            and NOTICE_NAME_RE.match(Path(key).name)
        }
        app_notice_paths = sorted(app_notice_files)
        forbidden_image_paths = sorted(
            key
            for key in final_entries
            if key in IMAGE_FORBIDDEN_PATHS
            or key.startswith("usr/share/dotnet/")
            or any(key.lower().endswith(suffix) for suffix in IMAGE_FORBIDDEN_SUFFIXES)
        )

    config = config_meta.get("config") or {}
    labels = config.get("Labels") or {}
    return {
        "format": image_format,
        "os": config_meta.get("os"),
        "architecture": config_meta.get("architecture"),
        "configDigest": config_meta.get("rootfs", {}).get("diff_ids"),
        "labels": labels,
        "user": config.get("User"),
        "entrypoint": config.get("Entrypoint"),
        "workingDir": config.get("WorkingDir"),
        "exposedPorts": sorted((config.get("ExposedPorts") or {}).keys()),
        "archiveEntries": archive_entries,
        "layers": layer_inventory,
        "appEntries": app_entries,
        "appNoticePaths": app_notice_paths,
        "appNoticeFiles": app_notice_files,
        "appFileHashes": {
            k: v["sha256"]
            for k, v in final_entries.items()
            if v["type"] == "file" and "sha256" in v and k.startswith("app/")
        },
        "dataEntry": final_entries.get("data"),
        "forbiddenImagePaths": forbidden_image_paths,
    }


def image_layout_diagnostics(image: dict) -> list[str]:
    """Validate the native AOT container layout and fail closed on managed payloads."""
    diagnostics: list[str] = []
    if image.get("os") != "linux":
        diagnostics.append(diagnostic("image-layout", f"OCI image OS must be linux, got {image.get('os')!r}"))
    if image.get("user") not in ("1654", "1654:1654"):
        diagnostics.append(diagnostic("image-layout", f"OCI image must run as UID 1654, got {image.get('user')!r}"))
    entrypoint = image.get("entrypoint")
    if entrypoint != ["/app/ServiceBusLite.Native"]:
        diagnostics.append(
            diagnostic(
                "image-layout",
                f"OCI entrypoint must be ['/app/ServiceBusLite.Native'], got {entrypoint!r}",
            )
        )
    working_dir = image.get("workingDir") or ""
    if isinstance(working_dir, str) and working_dir not in ("", "/"):
        working_dir = working_dir.rstrip("/")
    if working_dir not in ("", "/app"):
        diagnostics.append(diagnostic("image-layout", f"OCI WorkingDir must be /app, got {image.get('workingDir')!r}"))
    ports = set(image.get("exposedPorts") or [])
    if ports != {"5672/tcp", "5300/tcp"}:
        diagnostics.append(
            diagnostic("image-layout", f"OCI exposed ports must be 5672/tcp and 5300/tcp, got {sorted(ports)!r}")
        )
    app_entries = image.get("appEntries", {})
    regular = {
        key
        for key, entry in app_entries.items()
        if key.startswith("app/") and entry.get("type") == "file"
    }
    non_directory = {
        key
        for key, entry in app_entries.items()
        if key.startswith("app/") and entry.get("type") != "directory"
    }
    missing = sorted(IMAGE_APP_FILES - regular)
    unexpected = sorted(non_directory - IMAGE_APP_FILES)
    if missing or unexpected:
        diagnostics.append(
            diagnostic(
                "image-layout",
                f"OCI /app payload must contain exactly the native runtime and notices (missing={missing}, unexpected={unexpected})",
            )
        )
    for required in ("app/ServiceBusLite.Native", "app/libe_sqlite3.so"):
        entry = app_entries.get(required)
        if not isinstance(entry, dict) or entry.get("type") != "file":
            continue
        if int(entry.get("size", 0)) <= 0:
            diagnostics.append(diagnostic("image-layout", f"OCI {required} must be a non-empty regular file"))
    data = image.get("dataEntry")
    if data is not None and (not isinstance(data, dict) or data.get("type") != "directory"):
        diagnostics.append(diagnostic("image-layout", "OCI /data entry must be a directory"))
    forbidden = image.get("forbiddenImagePaths") or []
    if forbidden:
        diagnostics.append(
            diagnostic(
                "forbidden-image-payload",
                f"OCI image contains managed, debug, shell or .NET runtime payloads: {', '.join(forbidden[:8])}",
            )
        )
    return diagnostics


def image_configuration_diagnostics(image: dict, expected_version: str, repo: Path) -> list[str]:
    diagnostics: list[str] = []
    labels = image.get("labels", {})
    if labels.get("org.opencontainers.image.version") != expected_version:
        diagnostics.append(
            diagnostic(
                "version-mismatch",
                f"OCI label org.opencontainers.image.version={labels.get('org.opencontainers.image.version')!r} != {expected_version}",
            )
        )
    if labels.get("org.opencontainers.image.source") != REPO_URL:
        diagnostics.append(diagnostic("provenance-mismatch", "OCI source label does not match the repository URL"))
    if labels.get(OCI_LICENSE_LABEL) != EXPECTED_LICENSE_SPDX:
        diagnostics.append(
            diagnostic(
                "license-mismatch",
                f"OCI label {OCI_LICENSE_LABEL}={labels.get(OCI_LICENSE_LABEL)!r} != {EXPECTED_LICENSE_SPDX!r}",
            )
        )
    diagnostics.extend(image_layout_diagnostics(image))
    diagnostics.extend(image_notice_content_diagnostics(image, repo))
    return diagnostics


def inspect_image(path: Path, expected_version: str, repo: Path | None = None,
                  *, manifest_desc: dict | None = None) -> tuple[dict, list[str]]:
    repo = Path(repo) if repo is not None else ROOT
    image = inspect_image_tar(path, manifest_desc=manifest_desc)
    diagnostics = image_configuration_diagnostics(image, expected_version, repo)
    inventory = {
        "format": "servicebus-lite-artifact-inventory/v1",
        "artifact": {
            "id": ARTIFACTS["oci"]["id"],
            "kind": ARTIFACTS["oci"]["kind"],
            "destination": ARTIFACTS["oci"]["destination"],
            "version": expected_version,
            "filename": path.name,
            "size": path.stat().st_size,
            "sha256": sha256_file(path),
        },
        "image": image,
    }
    return inventory, diagnostics


def write_notice_files(staging: Path, inventories: dict[str, dict]) -> None:
    notices_dir = staging / "notices"
    notices_dir.mkdir(parents=True, exist_ok=True)
    report = {"format": "servicebus-lite-notice-report/v1", "artifacts": {}}
    for key, inventory in inventories.items():
        artifact = inventory["artifact"]
        filename = f"{artifact['id']}.NOTICE.txt"
        lines = [
            f"{artifact['id']} {artifact['version']} ({artifact['kind']})",
            f"Artifact SHA-256: {artifact['sha256']}",
            "PRIVATE REHEARSAL NOTICE INVENTORY — NOT A DISTRIBUTION LICENSE DECISION",
            "Distribution rights and required notices require release-owner review.",
            "This file is generated in private staging and is not a published notice.",
            "",
        ]
        license_counts: dict[str, int] = {}
        unresolved: list[str] = []
        deps = inventory.get("dependencies", [])
        if "dependencies" in inventory:
            lines.append(f"Third-party dependencies ({len(deps)}):")
            for dep in deps:
                label = dep["license"]
                license_counts[label] = license_counts.get(label, 0) + 1
                if not dep.get("resolved"):
                    unresolved.append(f"{dep['id']}/{dep['version']}")
                lines.append(f"- {dep['id']} {dep['version']} — {label}")
            lines.append("")
            for dep in deps:
                if dep.get("licenseText"):
                    lines.append(f"--- {dep['id']} {dep['version']}: {dep['license']} ({dep['resolvedLicenseFile']}) ---")
                    lines.append(dep["licenseText"].rstrip())
                    lines.append("")
        else:
            image = inventory.get("image", {})
            lines.extend(
                [
                    "OCI image rehearsal inventory",
                    f"Image format: {image.get('format')}",
                    f"OS/architecture: {image.get('os')}/{image.get('architecture')}",
                    f"Labels: {json.dumps(image.get('labels', {}), sort_keys=True)}",
                    f"Notice paths in image layers: {', '.join(image.get('appNoticePaths', [])) or 'none'}",
                    "Base image terms and runtime notices require release-owner review.",
                    "The OCI archive is built from the repository root Dockerfile with --pull=false using cached base images; it fails closed if those images are unavailable.",
                    "",
                ]
            )
        package = inventory.get("package", {})
        metadata = package.get("metadata")
        declared_license = None
        notice_paths = package.get("noticePaths", [])
        if metadata:
            declared_license = metadata.get("license") or metadata.get("licenseUrl")
            license_info = metadata.get("license")
            license_ready = (
                isinstance(license_info, dict)
                and license_info.get("type") == "expression"
                and license_info.get("value") == EXPECTED_LICENSE_SPDX
            )
            entry_paths = {
                normalize_archive_path(str(entry.get("path", "")))
                for entry in package.get("entries", [])
            }
            root_files_ready = set(PACKAGE_REQUIRED_ROOT_FILES) <= entry_paths
            distribution_ready = license_ready and root_files_ready
        else:
            image = inventory.get("image", {})
            image_notice_files = image.get("appNoticeFiles", {})
            image_ready = (
                image.get("labels", {}).get(OCI_LICENSE_LABEL) == EXPECTED_LICENSE_SPDX
                and all(
                    isinstance(image_notice_files.get(normalize_archive_path(path)), dict)
                    for path, _repo_name in IMAGE_NOTICE_CONTENT_FILES
                )
            )
            distribution_ready = image_ready
        if metadata:
            lines.extend(
                [
                    f"Package license metadata: {declared_license or 'undeclared'}",
                    f"Package notice/license entries: {', '.join(notice_paths) or 'none'}",
                    "",
                ]
            )
        notice_path = notices_dir / filename
        notice_path.write_text("\n".join(lines).rstrip() + "\n", encoding="utf-8")
        report["artifacts"][key] = {
            "artifact": artifact["id"],
            "filename": artifact["filename"],
            "noticeFile": f"notices/{filename}",
            "noticeSha256": sha256_file(notice_path),
            "dependencyCount": len(deps),
            "licenseCounts": dict(sorted(license_counts.items())),
            "unresolved": unresolved,
            "declaredLicense": declared_license,
            "packageNoticePaths": notice_paths,
            "imageAppNoticePaths": inventory.get("image", {}).get("appNoticePaths", []),
            "distributionNoticeReady": distribution_ready,
            "distributionNoticeReason": None
            if distribution_ready
            else ("missing declared package license or notice file" if metadata else "missing OCI image notice/license file"),
        }
    (notices_dir / "notice-report.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def notice_file_covers(staging: Path, key: str, inventory: dict) -> list[str]:
    diagnostics: list[str] = []
    artifact = inventory["artifact"]
    path = staging / "notices" / f"{artifact['id']}.NOTICE.txt"
    if not path.exists() or path.stat().st_size == 0:
        return [diagnostic("missing-notice", f"missing staged notice file notices/{path.name}")]
    text = path.read_text(encoding="utf-8")
    for dep in inventory.get("dependencies", []):
        if f"{dep['id']} {dep['version']}" not in text:
            diagnostics.append(diagnostic("missing-notice", f"{path.name} omits {dep['id']} {dep['version']}"))
        if dep["license"] not in text:
            diagnostics.append(diagnostic("missing-notice", f"{path.name} omits license label {dep['license']}"))
        if not dep.get("resolved"):
            diagnostics.append(diagnostic("missing-notice", f"{path.name} has unresolved license for {dep['id']} {dep['version']}"))
    if artifact["sha256"] not in text:
        diagnostics.append(diagnostic("missing-notice", f"{path.name} does not identify artifact SHA-256"))
    return diagnostics


def write_release_notes(
    staging: Path,
    repo: Path,
    version: str,
    commit: str,
    artifacts: dict,
    inventories: dict[str, dict],
    notice_report: dict,
) -> None:
    draft = repo / "docs" / "release-notes" / f"{version}.md"
    if not draft.exists():
        raise CheckError(f"Missing release notes draft {draft}")
    body = draft.read_text(encoding="utf-8").strip()
    lines = [
        f"# Service Bus Lite {version} — private rehearsal release notes",
        "",
        "> **PRIVATE REHEARSAL DRAFT — NOT APPROVED — NOT PUBLISHED.**",
        "> No GitHub release, registry upload or public distribution is authorized by this file.",
        "> Each destination requires its own release-owner approval recorded in the configured trusted private approval record.",
        "",
        body,
        "",
        "## Private rehearsal artifact manifest",
        "",
        f"- Candidate commit: `{commit}`",
        f"- Generated (UTC): {dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat()}",
        "- Local private build: no registry pull (`--pull=false`), upload, release creation or publication occurred; dependency restore is allowed.",
        "",
        "| Artifact | Destination | Version | File | Bytes | SHA-256 |",
        "| --- | --- | --- | --- | --- | --- |",
    ]
    for key in ARTIFACTS:
        art = artifacts[key]
        lines.append(
            f"| {art['id']} | {art['destination']} | {art['version']} | `{art['filename']}` | {art['size']} | `{art['sha256']}` |"
        )
    lines.extend(
        [
            "",
            "Checksums: `checksums.sha256`. Inventories: `inventories/*.inventory.json`. "
            "Notices: `notices/*.NOTICE.txt` and `notices/notice-report.json`. "
            "Provenance: `provenance.json`.",
            "",
            "### Approval and promotion status",
            "",
            "- Approval status: **not approved**. No approval records were created.",
            "- Distribution notice status:",
        ]
    )
    for key in ARTIFACTS:
        item = notice_report["artifacts"][key]
        status = "ready" if item["distributionNoticeReady"] else f"blocked ({item['distributionNoticeReason']})"
        lines.append(f"  - {item['artifact']}: {status}")
    lines.extend(
        [
            "- Manual promotion is separate for the broker tool, Aspire, Testing, MCP and Testcontainers NuGet packages "
            "and the OCI image, and only after `gate` passes with separate owner approvals.",
            "- PR and ordinary push workflows cannot publish release assets. Pages deployment is separate.",
            "",
            "### Private rehearsal limitations",
            "",
            "- The OCI archive is built from the repository root Dockerfile with `--pull=false` using "
            "cached base images and a unique local tag; if a required base image is unavailable the "
            "build fails closed rather than substituting a different image. The rehearsal saves and "
            "inspects the image archive but does not run the container smoke suite.",
            "- This rehearsal does not run the full Test or Integration workflows, manual accessibility "
            "checks, license/notice decisions or owner approvals.",
            "- Dependency restore is permitted during the Dockerfile build; no registry pull, upload, "
            "release creation or publication occurs. The artifact checks and negative cases establish "
            "local candidate coherence, checksums, inventories, generated notice coverage and provenance.",
            "",
        ]
    )
    (staging / "release-notes.md").write_text("\n".join(lines), encoding="utf-8")


def write_checksums(staging: Path) -> None:
    files = []
    for directory in ("artifacts", "inventories", "notices"):
        base = staging / directory
        if base.exists():
            files.extend(p for p in base.rglob("*") if p.is_file())
    for name in ("provenance.json", "release-notes.md"):
        path = staging / name
        if path.exists():
            files.append(path)
    lines = []
    for path in sorted(files, key=lambda p: p.relative_to(staging).as_posix()):
        rel = path.relative_to(staging).as_posix()
        lines.append(f"{sha256_file(path)}  {rel}")
    (staging / "checksums.sha256").write_text("\n".join(lines) + "\n", encoding="utf-8")


def offline_env(staging: Path) -> dict[str, str]:
    env = os.environ.copy()
    env.update(
        {
            "DOTNET_NOLOGO": "1",
            "DOTNET_CLI_TELEMETRY_OPTOUT": "1",
            "DOTNET_SKIP_FIRST_TIME_EXPERIENCE": "1",
            "NUGET_PACKAGES": str(staging / "packages"),
            "NUGET_HTTP_CACHE_PATH": str(staging / "http-cache"),
            "DOTNET_CLI_HOME": str(staging / "dotnet-home"),
            "XDG_CACHE_HOME": str(staging / "xdg-cache"),
            "DOTNET_GENERATE_ASPNET_CERTIFICATE": "false",
            "NUGET_CERT_REVOCATION_MODE": "offline",
            "DOTNET_CLI_WORKLOAD_UPDATE_NOTIFY_DISABLE": "1",
        }
    )
    return env


def validate_new_staging_path(staging: Path, repo: Path) -> Path:
    """Reject existing paths, symlinks and repository ancestors/descendants."""
    repo = repo.resolve()
    raw = Path(os.path.abspath(str(staging)))
    if raw == repo or raw in repo.parents or repo in raw.parents:
        raise CheckError(
            f"unsafe-staging: staging path must be outside the repository and not an ancestor of it: {raw}"
        )
    if os.path.lexists(raw):
        reason = "symlink" if raw.is_symlink() else "existing path"
        raise CheckError(f"unsafe-staging: refusing {reason} at staging destination: {raw}")
    anchor = Path(raw.anchor)
    current = anchor
    for part in raw.parts[1:]:
        current = current / part
        if current == raw:
            break
        if current.is_symlink():
            raise CheckError(f"unsafe-staging: staging path contains symlink component: {current}")
        if not current.exists():
            raise CheckError(f"unsafe-staging: staging parent does not exist: {current}")
        if not current.is_dir():
            raise CheckError(f"unsafe-staging: staging parent is not a directory: {current}")
    parent = raw.parent
    if not parent.exists() or not parent.is_dir() or parent.is_symlink():
        raise CheckError(f"unsafe-staging: staging parent must be an existing non-symlink directory: {parent}")
    if raw.name in ("", ".", ".."):
        raise CheckError(f"unsafe-staging: invalid staging path: {raw}")
    return raw


def create_new_staging_dir(staging: Path, repo: Path) -> Path:
    staging = validate_new_staging_path(staging, repo)
    try:
        os.mkdir(staging, 0o700)
    except FileExistsError:
        raise CheckError(f"unsafe-staging: staging destination already exists: {staging}")
    except OSError as error:
        raise CheckError(f"unsafe-staging: cannot create staging directory {staging}: {error}")
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(staging, flags)
        try:
            os.fchmod(fd, 0o700)
        finally:
            os.close(fd)
        info = os.stat(staging, follow_symlinks=False)
    except OSError as error:
        raise CheckError(f"unsafe-staging: cannot secure staging directory {staging}: {error}")
    if not stat.S_ISDIR(info.st_mode) or stat.S_ISLNK(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o700:
        raise CheckError(f"unsafe-staging: staging directory must be a real 0700 directory: {staging}")
    return staging


def prepare(
    staging: Path,
    repo: Path,
    expected_commit: str | None = None,
    managed: Path | None = None,
    multi: Path | None = None,
) -> None:
    repo = repo.resolve()
    staging = validate_new_staging_path(staging, repo)
    configure_network_isolation()
    commit, tree, clean = repo_state(repo)
    if not clean:
        raise CheckError("Repository working tree must be clean before building private artifacts")
    if expected_commit is not None and commit != expected_commit:
        raise CheckError(f"HEAD {commit} does not match requested commit {expected_commit}")
    versions = read_versions(repo)
    for name, value in zip(ARTIFACTS, versions, strict=True):
        if not VERSION_RE.match(value):
            raise CheckError(f"Invalid {name} version {value!r}")
    if len(set(versions)) != 1:
        raise CheckError(f"Package versions must match across one commit: {dict(zip(ARTIFACTS, versions))}")
    version = versions[0]
    if read_dockerfile(repo)[1] != REPO_URL:
        raise CheckError("Dockerfile org.opencontainers.image.source does not match the repository URL")
    if managed is not None:
        try:
            managed_mod.validate_managed_dir(managed, version)
        except managed_mod.ManagedError as error:
            raise CheckError(f"invalid-managed: {error}") from error

    staging = create_new_staging_dir(staging, repo)
    (staging / "artifacts").mkdir(mode=0o700)
    (staging / "inventories").mkdir(mode=0o700)
    (staging / "notices").mkdir(mode=0o700)

    source = Path(os.environ.get("SBL_OFFLINE_NUGET_SOURCE", str(Path.home() / ".nuget" / "packages"))).resolve()
    if not source.is_dir():
        raise CheckError(f"Offline NuGet source directory not found: {source}")
    env = offline_env(staging)
    dotnet = shutil.which("dotnet")
    if not dotnet:
        raise CheckError("dotnet SDK not found on PATH")
    sdk_version = run([dotnet, "--version"], repo, env)
    nuget_config = staging / "NuGet.Config"
    nuget_config.write_text(
        "<configuration>\n"
        "  <packageSources>\n"
        "    <clear />\n"
        f'    <add key="offline" value="{xml_escape(str(source))}" />\n'
        "  </packageSources>\n"
        "</configuration>\n",
        encoding="utf-8",
    )

    def restore(project: str, artifacts: Path, *extra: str) -> None:
        if extra:
            run(
                [
                    dotnet,
                    "restore",
                    project,
                    "--configfile",
                    str(nuget_config),
                    "--no-http-cache",
                    "--artifacts-path",
                    str(artifacts),
                    "--disable-build-servers",
                    "-p:NuGetAudit=false",
                    "-v:minimal",
                    *extra,
                ],
                repo,
                env,
            )
            return
        managed_mod.restore_project(
            dotnet,
            repo,
            project,
            artifacts_path=artifacts,
            nuget_config=nuget_config,
            env=env,
            run_fn=run,
        )

    build_tool = staging / "build-tool"
    restore(PROJECTS["tool"], build_tool)
    build_notices = staging / "build-notices"
    restore(NATIVE_PROJECT, build_notices)
    notice_assets = build_notices / "obj" / Path(NATIVE_PROJECT).stem / "project.assets.json"
    build_aspire = staging / "build-aspire"
    restore(PROJECTS["aspire"], build_aspire)
    build_testing = staging / "build-testing"
    restore(PROJECTS["testing"], build_testing)
    build_mcp = staging / "build-mcp"
    restore(PROJECTS["mcp"], build_mcp)

    build_testcontainers = staging / "build-testcontainers"
    restore(PROJECTS["testcontainers"], build_testcontainers)

    # Restore the separate managed Explorer host assets for notice and boundary checks.
    build_explorer = staging / "build-explorer-host"
    explorer_publish = staging / "publish-explorer-host"
    restore(EXPLORER_HOST_PROJECT, build_explorer)
    if managed is not None:
        try:
            managed_mod.copy_managed_into_staging(managed, staging, version)
        except managed_mod.ManagedError as error:
            raise CheckError(f"invalid-managed: {error}") from error
    else:
        for key, build in (("tool", build_tool), ("aspire", build_aspire), ("testing", build_testing), ("mcp", build_mcp), ("testcontainers", build_testcontainers)):
            managed_mod.pack_project(
                dotnet,
                repo,
                key,
                staging / "artifacts",
                artifacts_path=build,
                env=env,
                run_fn=run,
            )
        managed_mod.publish_explorer_host(
            dotnet,
            repo,
            explorer_publish,
            artifacts_path=build_explorer,
            env=env,
            run_fn=run,
        )
    explorer_inventory, explorer_diagnostics = inspect_explorer_host_publish(explorer_publish, repo)
    if explorer_diagnostics:
        raise CheckError("; ".join(explorer_diagnostics))
    explorer_assets = build_explorer / "obj" / Path(EXPLORER_HOST_PROJECT).stem / "project.assets.json"
    mcp_assets = build_mcp / "obj" / Path(PROJECTS["mcp"]).stem / "project.assets.json"
    tool_assets = build_tool / "obj" / Path(PROJECTS["tool"]).stem / "project.assets.json"
    run(
        [sys.executable, "tools/release/generate_notices.py", "--check", "--assets", str(notice_assets),
         "--explorer-assets", str(explorer_assets), "--explorer-publish", str(explorer_publish),
         "--mcp-assets", str(mcp_assets), "--tool-assets", str(tool_assets),
         "--explorer-version", version,
         "--packages", json.loads(notice_assets.read_text(encoding="utf-8"))["project"]["restore"]["packagesPath"]],
        repo, env,
    )

    oci_tar = staging / "artifacts" / format_version("oci", version)
    if multi is not None:
        import multiarch

        source = multi / f"servicebus-lite-{version}.multi.oci.tar"
        report = multiarch.verify(source, commit, version, repo=repo)
        if json.loads((multi / "multiarch.json").read_text()) != report:
            raise CheckError("Archive differs from recorded multi-platform build")
        multiarch.rehearsal_image(source, oci_tar)
    else:
        # Keep the independent root Dockerfile check for offline rehearsals.
        docker = shutil.which("docker")
        if not docker:
            raise CheckError("docker CLI not found for OCI archive creation")
        image_tag = f"servicebus-lite-private-rehearsal:{version}-{uuid.uuid4().hex[:12]}"
        run([docker, "build", "--pull=false", "--quiet", "--label", f"{OCI_REVISION_LABEL}={commit}",
             "-t", image_tag, "."], repo, env)
        try:
            run([docker, "save", "--output", str(oci_tar), image_tag], repo, env)
        finally:
            try:
                run([docker, "image", "rm", image_tag], repo, env)
            except CheckError:
                pass

    inventories: dict[str, dict] = {}
    all_diagnostics: list[str] = []
    for key in PACKAGE_KEYS:
        version_expected = version
        path = staging / "artifacts" / format_version(key, version)
        assets = staging / f"build-{key}"
        inv, diags = inspect_package(
            path,
            key,
            version_expected,
            assets / "obj" / Path(PROJECTS[key]).stem / "project.assets.json",
            commit,
            repo,
        )
        inventories[key] = inv
        all_diagnostics.extend(diags)
    oci_inv, oci_diags = inspect_image(
        staging / "artifacts" / format_version("oci", version), version, repo
    )
    inventories["oci"] = oci_inv
    if oci_inv["image"]["labels"].get(OCI_REVISION_LABEL) != commit:
        all_diagnostics.append(diagnostic("commit-mismatch", "OCI image revision differs from candidate"))
    all_diagnostics.extend(oci_diags)
    if all_diagnostics:
        raise CheckError("; ".join(all_diagnostics))

    for key, inv in inventories.items():
        (staging / "inventories" / f"{ARTIFACTS[key]['id']}.inventory.json").write_text(
            json.dumps(inv, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
    write_notice_files(staging, inventories)
    notice_report = json.loads((staging / "notices" / "notice-report.json").read_text(encoding="utf-8"))

    artifacts = {}
    for key in ARTIFACTS:
        inv = inventories[key]
        artifacts[key] = dict(inv["artifact"])
        artifacts[key]["inventory"] = f"inventories/{ARTIFACTS[key]['id']}.inventory.json"
        artifacts[key]["notice"] = f"notices/{ARTIFACTS[key]['id']}.NOTICE.txt"

    inputs = source_inputs(repo)
    inputs[f"docs/release-notes/{version}.md"] = sha256_file(repo / "docs" / "release-notes" / f"{version}.md")
    provenance = {
        "format": "servicebus-lite-private-rehearsal-provenance/v1",
        "candidate": {
            "commit": commit,
            "tree": tree,
            "clean": clean,
            "repository": REPO_URL,
            "version": version,
            "workflowSafety": "checked separately; release publication requires manual dispatch",
        },
        "build": {
            "offlineNuGetSource": True,
            "publishingNetworkUsed": False,
            "baseImagePull": False,
            "dependencyRestoreAllowed": True,
            "networkIsolation": NETWORK_ISOLATION,
            "sdk": sdk_version,
            "os": platform.system().lower(),
            "architecture": platform.machine(),
            "offlineNuGetSourcePath": "<local package cache>",
            "inputs": dict(sorted(inputs.items())),
            "ociSource": ("verified linux/amd64 manifest from the candidate multi-platform OCI archive"
                          if multi is not None else
                          "repository root Dockerfile via docker build --pull=false on cached base images; fails closed if unavailable"),
            "ociLayout": "native AOT /app/ServiceBusLite.Native and libe_sqlite3.so with LICENSE and THIRD-PARTY-NOTICES.md in chiseled runtime-deps",
            "explorerHost": {
                "project": EXPLORER_HOST_PROJECT,
                "publishEntries": len(explorer_inventory["entries"]),
                "requiredOfflineAssets": list(EXPLORER_HOST_REQUIRED_FILES),
                "containsBrokerPayload": False,
            },
        },
        "publicationAuthorized": False,
        "approvalStatus": "not-approved; no approval records created",
        "artifacts": artifacts,
        "notices": notice_report["artifacts"],
    }
    if managed is not None:
        provenance["build"]["managedArtifacts"] = "prebuilt"
    (staging / "provenance.json").write_text(json.dumps(provenance, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    write_release_notes(staging, repo, version, commit, artifacts, inventories, notice_report)
    write_checksums(staging)
    print(f"Prepared private staging artifacts at {staging}")


def read_checksums(staging: Path) -> tuple[dict[str, str], list[str]]:
    diagnostics: list[str] = []
    path = staging / "checksums.sha256"
    if not path.exists():
        return {}, [diagnostic("checksum-missing", "checksums.sha256 is missing")]
    checksums: dict[str, str] = {}
    for line_no, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        match = re.match(r"^([0-9a-f]{64})  (.+)$", line)
        if not match:
            diagnostics.append(diagnostic("checksum-mismatch", f"invalid checksums.sha256 line {line_no}"))
            continue
        digest, rel = match.groups()
        if rel.startswith("/") or ".." in Path(rel).parts:
            diagnostics.append(diagnostic("checksum-mismatch", f"unsafe checksum path {rel}"))
            continue
        if rel in checksums:
            diagnostics.append(diagnostic("checksum-mismatch", f"duplicate checksum entry {rel}"))
        checksums[rel] = digest
    return checksums, diagnostics


def required_checksum_files(staging: Path) -> set[str]:
    files = set()
    for directory in ("artifacts", "inventories", "notices"):
        base = staging / directory
        if base.exists():
            for p in base.rglob("*"):
                if p.is_file():
                    files.add(p.relative_to(staging).as_posix())
    for name in ("provenance.json", "release-notes.md"):
        if (staging / name).exists():
            files.add(name)
    return files


def verify_staging(staging: Path, repo: Path, expected_commit: str | None = None) -> list[str]:
    diagnostics: list[str] = []
    staging = staging.resolve()
    repo = repo.resolve()
    provenance_path = staging / "provenance.json"
    if not provenance_path.exists():
        return [diagnostic("provenance-missing", "provenance.json is missing")]
    try:
        provenance = json.loads(provenance_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        return [diagnostic("provenance-invalid", f"cannot read provenance.json: {error}")]
    if provenance.get("publicationAuthorized") is not False:
        diagnostics.append(diagnostic("approval-invalid", "provenance must state publicationAuthorized=false"))

    current_commit, _tree, clean = repo_state(repo)
    candidate = provenance.get("candidate", {})
    commit = candidate.get("commit")
    if not COMMIT_RE.match(str(commit)):
        diagnostics.append(diagnostic("commit-mismatch", "provenance candidate commit is invalid"))
    if commit != current_commit:
        diagnostics.append(diagnostic("commit-mismatch", f"staged commit {commit} != repository HEAD {current_commit}"))
    if expected_commit is not None and commit != expected_commit:
        diagnostics.append(diagnostic("commit-mismatch", f"staged commit {commit} != requested {expected_commit}"))
    if not clean:
        diagnostics.append(diagnostic("dirty-tree", "repository working tree is not clean"))
    if candidate.get("clean") is not True:
        diagnostics.append(diagnostic("dirty-tree", "provenance must record a clean source tree"))

    try:
        versions = read_versions(repo)
    except CheckError as error:
        diagnostics.append(diagnostic("version-mismatch", str(error)))
        versions = ()
    version = candidate.get("version")
    if not isinstance(version, str) or not VERSION_RE.match(version):
        diagnostics.append(diagnostic("version-mismatch", f"invalid provenance version {version!r}"))
    if any(value != version for value in versions):
        diagnostics.append(
            diagnostic(
                "version-mismatch",
                f"version mismatch: provenance={version}, inputs={dict(zip(ARTIFACTS, versions))}",
            )
        )
    if read_dockerfile(repo)[1] != REPO_URL:
        diagnostics.append(diagnostic("provenance-mismatch", "Dockerfile source label does not match the repository URL"))

    build = provenance.get("build", {})
    for rel, expected_hash in build.get("inputs", {}).items():
        if rel.startswith("docs/release-notes/"):
            rel = f"docs/release-notes/{version}.md"
        path = repo / rel
        if not path.exists():
            diagnostics.append(diagnostic("provenance-mismatch", f"missing recorded input {rel}"))
        elif sha256_file(path) != expected_hash:
            diagnostics.append(diagnostic("provenance-mismatch", f"input changed since staging: {rel}"))

    checksums, checksum_diags = read_checksums(staging)
    diagnostics.extend(checksum_diags)
    required = required_checksum_files(staging)
    for rel in sorted(required - set(checksums)):
        diagnostics.append(diagnostic("checksum-missing", f"file not listed in checksums.sha256: {rel}"))
    for rel in sorted(set(checksums) - required):
        diagnostics.append(diagnostic("checksum-mismatch", f"checksums.sha256 lists unexpected file: {rel}"))
    for rel, expected_digest in checksums.items():
        path = staging / rel
        if not path.exists():
            diagnostics.append(diagnostic("checksum-missing", f"listed file missing: {rel}"))
            continue
        actual = sha256_file(path)
        if actual != expected_digest:
            diagnostics.append(diagnostic("checksum-mismatch", f"SHA-256 mismatch for {rel}"))

    artifacts = provenance.get("artifacts", {})
    if set(artifacts) != set(ARTIFACTS):
        diagnostics.append(diagnostic("provenance-invalid", "provenance must list exactly tool, aspire, testing, mcp, testcontainers and oci artifacts"))
    inventories: dict[str, dict] = {}
    for key, spec in ARTIFACTS.items():
        art = artifacts.get(key)
        if not isinstance(art, dict):
            diagnostics.append(diagnostic("provenance-invalid", f"missing provenance artifact {key}"))
            continue
        expected_filename = format_version(key, version or "")
        if art.get("filename") != expected_filename or art.get("version") != version:
            diagnostics.append(diagnostic("version-mismatch", f"{key} provenance filename/version mismatch"))
        if art.get("id") != spec["id"] or art.get("destination") != spec["destination"]:
            diagnostics.append(diagnostic("provenance-invalid", f"{key} provenance identity mismatch"))
        path = staging / "artifacts" / str(art.get("filename"))
        if not path.exists():
            diagnostics.append(diagnostic("artifact-missing", f"missing artifact {path.name}"))
            continue
        actual_sha = sha256_file(path)
        actual_size = path.stat().st_size
        if art.get("sha256") != actual_sha or checksums.get(f"artifacts/{path.name}") != actual_sha:
            diagnostics.append(diagnostic("checksum-mismatch", f"artifact provenance/checksum mismatch for {path.name}"))
        if art.get("size") != actual_size:
            diagnostics.append(diagnostic("checksum-mismatch", f"artifact size mismatch for {path.name}"))
        if art.get("version") != version or art.get("id") != spec["id"]:
            diagnostics.append(diagnostic("version-mismatch", f"artifact metadata mismatch for {path.name}"))

        inv_path = staging / "inventories" / f"{spec['id']}.inventory.json"
        if not inv_path.exists():
            diagnostics.append(diagnostic("inventory-missing", f"missing inventory {inv_path.name}"))
            continue
        try:
            inventory = json.loads(inv_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as error:
            diagnostics.append(diagnostic("inventory-invalid", f"cannot read {inv_path.name}: {error}"))
            continue
        inventories[key] = inventory
        inv_art = inventory.get("artifact", {})
        if inv_art.get("filename") != path.name or inv_art.get("version") != version or inv_art.get("sha256") != actual_sha:
            diagnostics.append(diagnostic("inventory-mismatch", f"{inv_path.name} artifact identity/hash mismatch"))
        if key in PACKAGE_KEYS:
            inv_entries = inventory.get("package", {}).get("entries", [])
            try:
                actual_entries = package_entries(path)
                meta, names = parse_nuspec(path)
            except (zipfile.BadZipFile, CheckError, KeyError, ET.ParseError) as error:
                diagnostics.append(diagnostic("package-invalid", f"{path.name}: {error}"))
                continue
            if inv_entries != actual_entries:
                diagnostics.append(diagnostic("inventory-mismatch", f"{path.name} entries differ from inventory"))
            if inventory.get("package", {}).get("metadata") != meta:
                diagnostics.append(diagnostic("inventory-mismatch", f"{path.name} metadata differs from inventory"))
            if meta["id"] != spec["id"] or meta["version"] != version:
                diagnostics.append(diagnostic("version-mismatch", f"{path.name} metadata id/version mismatch"))
            diagnostics.extend(package_license_diagnostics(path.name, meta))
            diagnostics.extend(package_repository_diagnostics(path.name, meta, commit))
            diagnostics.extend(package_root_file_diagnostics(path, repo))
            diagnostics.extend(package_payload_diagnostics(path, key, names))
            if key == "mcp":
                diagnostics.extend(mcp_package_diagnostics(path, repo, str(version or "")))
            if key == "testcontainers":
                diagnostics.extend(testcontainers_package_diagnostics(path, repo))
            if key == "tool" and "DotnetTool" not in meta["packageTypes"]:
                diagnostics.append(diagnostic("package-incomplete", f"{path.name} is not a DotnetTool package"))
            if any(d.get("resolved") is not True for d in inventory.get("dependencies", [])):
                diagnostics.append(diagnostic("missing-notice", f"{inv_path.name} has unresolved dependency licenses"))
            if any("-" in d.get("version", "") for d in inventory.get("dependencies", [])):
                diagnostics.append(diagnostic("prerelease-dependency", f"{path.name} has a prerelease dependency"))
        else:
            try:
                image = inspect_image_tar(path)
            except (CheckError, tarfile.TarError, KeyError, json.JSONDecodeError) as error:
                diagnostics.append(diagnostic("image-invalid", f"{path.name}: {error}"))
                continue
            inv_image = inventory.get("image", {})
            if image.get("labels", {}).get(OCI_REVISION_LABEL) != commit:
                diagnostics.append(diagnostic("commit-mismatch", "OCI image revision differs from candidate"))
            diagnostics.extend(image_configuration_diagnostics(image, str(version or ""), repo))
            if image.get("archiveEntries") != inv_image.get("archiveEntries"):
                diagnostics.append(diagnostic("inventory-mismatch", f"{path.name} archive entries differ from inventory"))
            if image.get("labels") != inv_image.get("labels"):
                diagnostics.append(diagnostic("inventory-mismatch", f"{path.name} image labels differ from inventory"))
            if image.get("appEntries") != inv_image.get("appEntries"):
                diagnostics.append(diagnostic("inventory-mismatch", f"{path.name} image app entries differ from inventory"))
            if image.get("appNoticePaths") != inv_image.get("appNoticePaths"):
                diagnostics.append(diagnostic("inventory-mismatch", f"{path.name} image notice paths differ from inventory"))
            if image.get("appNoticeFiles") != inv_image.get("appNoticeFiles"):
                diagnostics.append(diagnostic("inventory-mismatch", f"{path.name} image notice files differ from inventory"))
            if image.get("dataEntry") != inv_image.get("dataEntry"):
                diagnostics.append(diagnostic("inventory-mismatch", f"{path.name} image data directory differs from inventory"))
            if image.get("forbiddenImagePaths") != inv_image.get("forbiddenImagePaths"):
                diagnostics.append(diagnostic("inventory-mismatch", f"{path.name} image forbidden paths differ from inventory"))
        diagnostics.extend(notice_file_covers(staging, key, inventory))

    notice_report_path = staging / "notices" / "notice-report.json"
    if not notice_report_path.exists():
        diagnostics.append(diagnostic("missing-notice", "notice-report.json is missing"))
    else:
        try:
            report = json.loads(notice_report_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as error:
            diagnostics.append(diagnostic("missing-notice", f"cannot read notice-report.json: {error}"))
        else:
            reported = report.get("artifacts", {})
            if set(reported) != set(ARTIFACTS):
                diagnostics.append(diagnostic("missing-notice", "notice-report must cover tool, aspire, testing, mcp, testcontainers and oci"))
            for key, inventory in inventories.items():
                item = reported.get(key, {})
                artifact = inventory["artifact"]
                expected_notice = staging / "notices" / f"{artifact['id']}.NOTICE.txt"
                if not expected_notice.exists():
                    diagnostics.append(diagnostic("missing-notice", f"missing notice file for {key}"))
                elif item.get("noticeSha256") != sha256_file(expected_notice):
                    diagnostics.append(diagnostic("missing-notice", f"notice report hash mismatch for {key}"))
                if item.get("artifact") != artifact["id"] or item.get("filename") != artifact["filename"]:
                    diagnostics.append(diagnostic("missing-notice", f"notice report identity mismatch for {key}"))
                if item.get("dependencyCount") != len(inventory.get("dependencies", [])):
                    diagnostics.append(diagnostic("missing-notice", f"notice report dependency count mismatch for {key}"))
                if item.get("unresolved"):
                    diagnostics.append(diagnostic("missing-notice", f"notice report has unresolved entries for {key}"))

    notes_path = staging / "release-notes.md"
    if not notes_path.exists():
        diagnostics.append(diagnostic("release-notes-invalid", "release-notes.md is missing"))
    else:
        notes = notes_path.read_text(encoding="utf-8")
        required_text = [
            version or "<missing-version>",
            "NOT APPROVED",
            "NOT PUBLISHED",
            "Rollback",
            "Upgrade",
            "Known compatibility differences",
            ROADMAP_LINK,
            "checksums.sha256",
            "provenance.json",
        ]
        for key, art in artifacts.items():
            if isinstance(art, dict):
                if str(art.get("sha256")) not in notes:
                    diagnostics.append(diagnostic("release-notes-invalid", f"release notes omit {key} SHA-256"))
        for text in required_text:
            if text not in notes:
                diagnostics.append(diagnostic("release-notes-invalid", f"release notes missing required text: {text}"))

    diagnostics.extend(check_workflows(repo))
    return diagnostics


# Registry access is manual. The separate Pages deployment is restricted to main.
# Review action updates and other changes before refreshing these UTF-8 hashes.
PROTECTED_WORKFLOW_SHA256 = {
    "artifact-retention.yml": "a3505043934bfc478444e5226d01c125b7beba6156e89d33590e5b1813229ebd",
    "docs.yml": "78d99d4fbceb2002aac411031c471025d3fa5a39879a5e4986d767592bd36966",
    "explorer-image.yml": "567737609b5566e2787ac3781563cd0e0b01d1d59bec1e27bfb4bbb647e7ad3c",
    "integration.yml": "72472f4d9d404fc07334210086b3e8714a36b32772e7dfd2f97ddc852ede1749",
    "native-aot.yml": "9ae5d3f67ae13633d2356fa91f4fdd895e647c0764ac7bd96d4261d3d1a1950d",
    "nuget.yml": "c657dd9711e804af1733e30c7f5dccf162a6230012ae58a037d4b472979a8931",
    "preview.yml": "28e608ff89ca0928f08d5674520f15da01ace88b7814309b96c0f5d2a5293061",
    "registries.yml": "fc3c94ca63d920c5010aaa6a7fddca5f36e024ca8505e4ece55be19c36035e28",
}


def check_workflows(repo: Path) -> list[str]:
    diagnostics: list[str] = []
    workflow_dir = repo / ".github" / "workflows"
    if not workflow_dir.is_dir():
        return [diagnostic("workflow-missing", ".github/workflows is missing")]
    files = sorted(list(workflow_dir.glob("*.yml")) + list(workflow_dir.glob("*.yaml")))
    if not files:
        return [diagnostic("workflow-missing", "no workflow files found")]
    for path in files:
        raw = path.read_text(encoding="utf-8")
        if path.name in PROTECTED_WORKFLOW_SHA256:
            if hashlib.sha256(raw.encode("utf-8")).hexdigest() == PROTECTED_WORKFLOW_SHA256[path.name]:
                continue
            diagnostics.append(diagnostic("workflow-unreviewed", f"Review changes to {path.name}"))
        lines = [line for line in raw.splitlines() if not line.lstrip().startswith("#")]
        text = "\n".join(lines)
        lower = text.lower()
        for pattern in WORKFLOW_PUBLISH_PATTERNS:
            if re.search(pattern, lower):
                diagnostics.append(diagnostic("workflow-publish", f"{path.name} contains a publication/registry command matching {pattern!r}"))
        for trigger in ("pull_request_target", "release", "workflow_run"):
            if re.search(rf"(?m)^\s*{trigger}\s*:", lower):
                diagnostics.append(diagnostic("workflow-trigger", f"{path.name} uses unsafe trigger {trigger}"))
        if "secrets." in lower or re.search(r"(?m)^\s*secrets\s*:", lower):
            diagnostics.append(diagnostic("workflow-secrets", f"{path.name} references secrets"))
        if re.search(r"(?m)^\s*id-token\s*:\s*write\b", lower):
            diagnostics.append(diagnostic("workflow-permission", f"{path.name} requests id-token: write"))
        # Inspect permissions blocks and inline permissions maps.
        for match in re.finditer(r"(?m)^(?P<indent>[ \t]*)permissions\s*:[ \t]*(?P<inline>.*)$", text):
            indent = match.group("indent")
            inline = match.group("inline").strip()
            if inline:
                entries = [inline]
            else:
                entries = []
                start = match.end()
                for tail in text[start:].splitlines():
                    if not tail.strip():
                        continue
                    if len(tail) - len(tail.lstrip()) <= len(indent):
                        break
                    entries.append(tail.strip())
            for entry in entries:
                if entry == "{}":
                    continue
                pair = re.match(r"^([A-Za-z-]+)\s*:\s*([A-Za-z-]+)$", entry)
                if not pair:
                    diagnostics.append(diagnostic("workflow-permission", f"{path.name} has unparsed permission entry {entry!r}"))
                    continue
                permission, level = pair.groups()
                # The two Native AOT jobs read metrics and commit statuses respectively.
                jobs = re.findall(r"(?m)^  ([\w-]+):", text[:match.start()])
                extra_read = (path.name == "native-aot.yml" and indent == "    " and jobs
                              and (jobs[-1], permission) in {("native-aot", "actions"), ("macos-route", "statuses")})
                if level != "read" or (permission != "contents" and not extra_read):
                    diagnostics.append(
                        diagnostic(
                            "workflow-permission",
                            f"{path.name} grants unexpected permission {permission}: {level}",
                        )
                    )
    return diagnostics


def validate_approval_record_url(value: object) -> bool:
    if not isinstance(value, str) or not value or value != value.strip():
        return False
    if any(ch.isspace() or ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value):
        return False
    if "\\" in value:
        return False
    try:
        parts = urlsplit(value)
        hostname = parts.hostname
        parts.port
    except ValueError:
        return False
    if parts.scheme != "https" or not parts.netloc or not hostname:
        return False
    if parts.username is not None or parts.password is not None:
        return False
    return True


def approval_record_url_problem(record_url: object, expected_url: str | None) -> str | None:
    if not validate_approval_record_url(record_url):
        return "record_url must be an exact HTTPS URL"
    if expected_url is None:
        return "record_url cannot be validated without trusted approval record configuration"
    if record_url != expected_url:
        return "record_url must exactly match the configured trusted approval record URL"
    return None


def resolve_approval_record_config_path(path: str | Path | None) -> Path | None:
    raw = path if path is not None else os.environ.get(APPROVAL_RECORD_CONFIG_ENV)
    if raw is None or not str(raw).strip():
        return None
    return Path(raw)


def unique_json_fields(pairs: list[tuple[str, object]]) -> dict:
    fields = {}
    for key, value in pairs:
        if key in fields:
            raise ValueError("duplicate JSON field")
        fields[key] = value
    return fields


def load_approval_record_config(
    path: Path | None, *, excluded_roots: tuple[Path, ...] = ()
) -> tuple[dict[str, str], list[str]]:
    """Load exact trusted approval record URLs; missing or invalid config fails closed."""
    if path is None:
        return {}, [
            diagnostic(
                "missing-approval-record-config",
                f"no trusted approval record configuration supplied; pass --approval-record-config or set {APPROVAL_RECORD_CONFIG_ENV}",
            )
        ]
    path = Path(path)
    try:
        resolved = path.resolve(strict=True)
        if not resolved.is_file() or any(resolved.is_relative_to(root) for root in excluded_roots):
            return {}, [diagnostic("invalid-approval-record-config", "use a regular file outside the repository and staging")]
        raw = resolved.read_text(encoding="utf-8")
    except FileNotFoundError:
        return {}, [
            diagnostic(
                "missing-approval-record-config",
                f"trusted approval record configuration not found: {path}",
            )
        ]
    except (OSError, UnicodeError, RuntimeError) as error:
        return {}, [diagnostic("invalid-approval-record-config", f"cannot read {path}: {error}")]
    try:
        data = json.loads(raw, object_pairs_hook=unique_json_fields)
    except ValueError as error:
        return {}, [diagnostic("invalid-approval-record-config", f"{path} is not valid JSON: {error}")]
    diagnostics: list[str] = []
    if not isinstance(data, dict):
        return {}, [diagnostic("invalid-approval-record-config", f"{path} must contain a JSON object")]
    extra_keys = sorted(set(data) - {"format", "records"})
    if extra_keys:
        diagnostics.append(diagnostic("invalid-approval-record-config", f"{path} has unexpected keys: {', '.join(extra_keys)}"))
    if data.get("format") != APPROVAL_RECORD_CONFIG_FORMAT:
        diagnostics.append(diagnostic("invalid-approval-record-config", f"{path} has wrong format"))
    records = data.get("records")
    if not isinstance(records, dict):
        diagnostics.append(diagnostic("invalid-approval-record-config", f"{path} records must be an object"))
        return {}, diagnostics
    missing = sorted(set(DESTINATIONS) - set(records))
    unknown = sorted(set(records) - set(DESTINATIONS))
    if missing:
        diagnostics.append(diagnostic("invalid-approval-record-config", f"{path} missing destinations: {', '.join(missing)}"))
    if unknown:
        diagnostics.append(diagnostic("invalid-approval-record-config", f"{path} has unknown destinations: {', '.join(unknown)}"))
    trusted: dict[str, str] = {}
    for destination in DESTINATIONS:
        if destination not in records:
            continue
        value = records[destination]
        if not validate_approval_record_url(value):
            diagnostics.append(
                diagnostic(
                    "invalid-approval-record-config",
                    f"{path} has invalid trusted URL for {destination}; expected an exact HTTPS URL without credentials or whitespace",
                )
            )
            continue
        trusted[destination] = value
    if diagnostics:
        return {}, diagnostics
    return trusted, []


def gate_staging(
    staging: Path,
    repo: Path,
    approvals_dir: Path | None = None,
    test_evidence_path: Path | None = None,
    approval_record_config_path: Path | None = None,
) -> list[str]:
    diagnostics = verify_staging(staging, repo)
    staging = staging.resolve()
    repo = repo.resolve()
    trusted_records, config_diagnostics = load_approval_record_config(
        approval_record_config_path, excluded_roots=(repo, staging)
    )
    diagnostics.extend(config_diagnostics)
    provenance = json.loads((staging / "provenance.json").read_text(encoding="utf-8"))
    candidate_commit = provenance["candidate"]["commit"]
    version = provenance["candidate"]["version"]
    artifacts = provenance["artifacts"]
    approvals_path = approvals_dir or (staging / "approvals")
    approval_files = sorted(approvals_path.glob("*.json")) if approvals_path.is_dir() else []
    approvals_by_destination: dict[str, list[dict]] = {d: [] for d in DESTINATIONS}
    for approval_file in approval_files:
        try:
            data = json.loads(approval_file.read_text(encoding="utf-8"), object_pairs_hook=unique_json_fields)
        except (OSError, ValueError) as error:
            diagnostics.append(diagnostic("invalid-approval", f"{approval_file.name}: {error}"))
            continue
        destination = data.get("destination") if isinstance(data, dict) else None
        if not isinstance(destination, str) or destination not in DESTINATIONS:
            diagnostics.append(diagnostic("invalid-approval", f"{approval_file.name} has unknown destination {destination!r}"))
            continue
        approvals_by_destination[destination].append(data)
    for destination, key in DESTINATIONS.items():
        items = approvals_by_destination[destination]
        if not items:
            diagnostics.append(diagnostic("missing-approval", f"missing separate release-owner approval for {destination}"))
            continue
        if len(items) > 1:
            diagnostics.append(diagnostic("duplicate-approval", f"multiple approvals for {destination}"))
        art = artifacts[key]
        for data in items:
            source = data.get("_file", approval_paths_label(approvals_path, destination))
            required = ["owner", "approved_at", "record_url"]
            for field in required:
                if not isinstance(data.get(field), str) or not data[field].strip():
                    diagnostics.append(diagnostic("invalid-approval", f"{source} missing {field}"))
            if data.get("format") != "servicebus-lite-release-approval/v1":
                diagnostics.append(diagnostic("invalid-approval", f"{source} has wrong format"))
            if data.get("decision") != "approved":
                diagnostics.append(diagnostic("invalid-approval", f"{source} decision is not approved"))
            record_problem = approval_record_url_problem(
                data.get("record_url"),
                trusted_records.get(destination),
            )
            if record_problem:
                diagnostics.append(diagnostic("invalid-approval", f"{source} {record_problem}"))
            if data.get("destination") != destination:
                diagnostics.append(diagnostic("approval-mismatch", f"{source} destination mismatch"))
            if data.get("version") != version:
                diagnostics.append(diagnostic("approval-mismatch", f"{source} version mismatch"))
            if data.get("commit") != candidate_commit:
                diagnostics.append(diagnostic("approval-mismatch", f"{source} commit mismatch"))
            if data.get("artifact") != art["filename"] or data.get("artifact_sha256") != art["sha256"]:
                diagnostics.append(diagnostic("approval-mismatch", f"{source} artifact filename/SHA-256 mismatch"))
            if not re.match(r"^\d{4}-\d{2}-\d{2}", str(data.get("approved_at", ""))):
                diagnostics.append(diagnostic("invalid-approval", f"{source} approved_at must start with an ISO date"))

    evidence_path = test_evidence_path or (staging / "evidence" / "tests.json")
    if not evidence_path.exists():
        diagnostics.append(diagnostic("missing-tests", "no test evidence supplied; candidate tests are not recorded"))
    else:
        try:
            evidence = json.loads(evidence_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as error:
            diagnostics.append(diagnostic("invalid-tests", f"cannot read test evidence: {error}"))
        else:
            if evidence.get("format") != "servicebus-lite-test-evidence/v1":
                diagnostics.append(diagnostic("invalid-tests", "test evidence has wrong format"))
            if evidence.get("commit") != candidate_commit:
                diagnostics.append(diagnostic("test-evidence-mismatch", "test evidence commit does not match candidate"))
            if evidence.get("status") != "passed" or evidence.get("exit_code") != 0 or evidence.get("failed") != 0 or not isinstance(evidence.get("passed"), int) or evidence.get("passed", 0) <= 0:
                diagnostics.append(
                    diagnostic(
                        "failing-tests",
                        f"test evidence status={evidence.get('status')!r}, exit_code={evidence.get('exit_code')!r}, passed={evidence.get('passed')!r}, failed={evidence.get('failed')!r}",
                    )
                )
            for field in ("command", "recorded_at"):
                if not str(evidence.get(field, "")).strip():
                    diagnostics.append(diagnostic("invalid-tests", f"test evidence missing {field}"))

    report_path = staging / "notices" / "notice-report.json"
    if report_path.exists():
        try:
            report = json.loads(report_path.read_text(encoding="utf-8"))
            for key in ARTIFACTS:
                item = report.get("artifacts", {}).get(key, {})
                if item.get("distributionNoticeReady") is not True:
                    diagnostics.append(
                        diagnostic(
                            "missing-notices",
                            f"{key}: {item.get('distributionNoticeReason') or 'distribution notice/license review not complete'}",
                        )
                    )
        except (OSError, json.JSONDecodeError):
            pass
    return diagnostics


def approval_paths_label(base: Path, destination: str) -> str:
    return f"{base.name}/{destination}*.json"


def copy_staging_for_mutation(staging: Path, target: Path) -> None:
    target.mkdir(parents=True)
    for name in STAGING_TOP:
        source = staging / name
        if not source.exists():
            continue
        destination = target / name
        if source.is_dir():
            copy_function = os.link if name == "artifacts" else shutil.copy2
            shutil.copytree(source, destination, copy_function=copy_function)
        else:
            shutil.copy2(source, destination)


def overwrite_file(path: Path, content: bytes | str) -> None:
    if path.exists():
        path.unlink()
    if isinstance(content, str):
        path.write_text(content, encoding="utf-8")
    else:
        path.write_bytes(content)


def update_checksum(staging: Path, rel: str) -> None:
    path = staging / "checksums.sha256"
    lines = path.read_text(encoding="utf-8").splitlines()
    digest = sha256_file(staging / rel)
    replaced = False
    new_lines = []
    for line in lines:
        if line.endswith(f"  {rel}"):
            new_lines.append(f"{digest}  {rel}")
            replaced = True
        else:
            new_lines.append(line)
    if not replaced:
        new_lines.append(f"{digest}  {rel}")
    overwrite_file(
        path,
        "\n".join(sorted(new_lines, key=lambda l: l.split("  ", 1)[1])) + "\n",
    )


def run_negative_cases(staging: Path, repo: Path) -> list[dict]:
    staging = staging.resolve()
    repo = repo.resolve()
    checksum, _ = read_checksums(staging)
    provenance = json.loads((staging / "provenance.json").read_text(encoding="utf-8"))
    commit = provenance["candidate"]["commit"]
    version = provenance["candidate"]["version"]
    results = []

    def record(name: str, expected_code: str, diagnostics: list[str], extra_ok: bool = True) -> None:
        passed = has_diagnostic(diagnostics, expected_code) and extra_ok
        results.append(
            {
                "case": name,
                "expected": expected_code,
                "passed": passed,
                "diagnostics": diagnostics[:8],
            }
        )

    def rejected_prepare(path: Path) -> list[str]:
        try:
            prepare(path, repo)
        except CheckError as error:
            return [diagnostic("unsafe-staging", str(error))]
        return [diagnostic("unexpected-success", f"prepare unexpectedly accepted {path}")]

    with tempfile.TemporaryDirectory(prefix="sbl-negative-", dir=str(staging.parent)) as temp:
        root = Path(temp)
        baseline_diags = verify_staging(staging, repo)
        results.append(
            {
                "case": "baseline-verify",
                "expected": "no-diagnostics",
                "passed": len(baseline_diags) == 0,
                "diagnostics": baseline_diags[:8],
            }
        )
        staging_mode = stat.S_IMODE(staging.stat().st_mode)
        mode_diags = (
            []
            if staging_mode == 0o700
            else [diagnostic("unsafe-staging", f"staging mode is {staging_mode:o}, expected 700")]
        )
        results.append(
            {
                "case": "staging-mode-0700",
                "expected": "real-directory-mode-0700",
                "passed": not staging.is_symlink() and staging.is_dir() and staging_mode == 0o700,
                "diagnostics": mode_diags,
            }
        )

        sentinel = root / "existing-sentinel"
        sentinel.mkdir(mode=0o700)
        sentinel_marker = sentinel / "keep.txt"
        sentinel_marker.write_text("keep\n", encoding="utf-8")
        diags = rejected_prepare(sentinel)
        preserved = (
            sentinel.is_dir()
            and not sentinel.is_symlink()
            and sentinel_marker.is_file()
            and sentinel_marker.read_text(encoding="utf-8") == "keep\n"
        )
        record("existing-staging-sentinel-rejected", "unsafe-staging", diags, extra_ok=preserved)
        if not preserved:
            results[-1]["diagnostics"].append(diagnostic("sentinel-deleted", f"existing sentinel was modified: {sentinel}"))

        sentinel_target = root / "symlink-sentinel-target"
        sentinel_target.mkdir(mode=0o700)
        target_marker = sentinel_target / "keep.txt"
        target_marker.write_text("keep\n", encoding="utf-8")
        symlink_staging = root / "symlink-staging"
        symlink_staging.symlink_to(sentinel_target, target_is_directory=True)
        diags = rejected_prepare(symlink_staging)
        preserved = (
            symlink_staging.is_symlink()
            and sentinel_target.is_dir()
            and target_marker.is_file()
            and target_marker.read_text(encoding="utf-8") == "keep\n"
        )
        record("symlink-staging-sentinel-rejected", "unsafe-staging", diags, extra_ok=preserved)
        if not preserved:
            results[-1]["diagnostics"].append(diagnostic("sentinel-deleted", f"symlink sentinel was modified: {symlink_staging}"))

        real_parent = root / "real-parent"
        real_parent.mkdir(mode=0o700)
        symlink_parent = root / "symlink-parent"
        symlink_parent.symlink_to(real_parent, target_is_directory=True)
        nested_staging = symlink_parent / "new-staging"
        diags = rejected_prepare(nested_staging)
        preserved = not os.path.lexists(nested_staging) and not any(real_parent.iterdir())
        record("symlink-parent-staging-rejected", "unsafe-staging", diags, extra_ok=preserved)
        if not preserved:
            results[-1]["diagnostics"].append(diagnostic("unsafe-staging", f"path was created through symlink parent: {nested_staging}"))

        ancestor_diags = []
        try:
            validate_new_staging_path(repo.parent, repo)
            ancestor_diags.append(diagnostic("unexpected-success", "accepted repository ancestor"))
        except CheckError as error:
            ancestor_diags.append(diagnostic("unsafe-staging", str(error)))
        inside_path = repo / ".sbl-new-staging-inside-repo"
        try:
            validate_new_staging_path(inside_path, repo)
            ancestor_diags.append(diagnostic("unexpected-success", "accepted path inside repository"))
        except CheckError as error:
            ancestor_diags.append(diagnostic("unsafe-staging", str(error)))
        record(
            "repo-location-staging-rejected",
            "unsafe-staging",
            ancestor_diags,
            extra_ok=not os.path.lexists(inside_path),
        )

        trusted_urls = {
            destination: f"https://tracker.example.invalid/private-records/{destination}"
            for destination in DESTINATIONS
        }
        trusted_config_path = root / "trusted-approval-records.json"
        overwrite_file(
            trusted_config_path,
            json.dumps(
                {
                    "format": APPROVAL_RECORD_CONFIG_FORMAT,
                    "records": trusted_urls,
                },
                indent=2,
                sort_keys=True,
            )
            + "\n",
        )

        def write_synthetic_approvals(mutant: Path, record_urls: dict[str, object]) -> None:
            approvals_dir = mutant / "approvals"
            approvals_dir.mkdir(exist_ok=True)
            for destination, key in DESTINATIONS.items():
                art = provenance["artifacts"][key]
                overwrite_file(
                    approvals_dir / f"{destination}.json",
                    json.dumps(
                        {
                            "format": "servicebus-lite-release-approval/v1",
                            "destination": destination,
                            "artifact": art["filename"],
                            "version": version,
                            "commit": commit,
                            "artifact_sha256": art["sha256"],
                            "owner": "synthetic-test-fixture-not-a-real-approval",
                            "decision": "approved",
                            "record_url": record_urls[destination],
                            "approved_at": "2026-01-01T00:00:00Z",
                        },
                        indent=2,
                        sort_keys=True,
                    )
                    + "\n",
                )

        mutant = root / "mismatched-version"
        copy_staging_for_mutation(staging, mutant)
        provenance_path = mutant / "provenance.json"
        changed = json.loads(provenance_path.read_text(encoding="utf-8"))
        changed["artifacts"]["tool"]["version"] = "9.9.9"
        overwrite_file(provenance_path, json.dumps(changed, indent=2, sort_keys=True) + "\n")
        update_checksum(mutant, "provenance.json")
        record("mismatched-version", "version-mismatch", verify_staging(mutant, repo))

        mutant = root / "checksum-mismatch"
        copy_staging_for_mutation(staging, mutant)
        artifact_path = mutant / "artifacts" / format_version("tool", version)
        overwrite_file(artifact_path, artifact_path.read_bytes() + b"\0")
        record("checksum-mismatch", "checksum-mismatch", verify_staging(mutant, repo))

        mutant = root / "commit-mismatch"
        copy_staging_for_mutation(staging, mutant)
        provenance_path = mutant / "provenance.json"
        changed = json.loads(provenance_path.read_text(encoding="utf-8"))
        changed["candidate"]["commit"] = "0" * 40
        overwrite_file(provenance_path, json.dumps(changed, indent=2, sort_keys=True) + "\n")
        update_checksum(mutant, "provenance.json")
        record("commit-mismatch", "commit-mismatch", verify_staging(mutant, repo))

        mutant = root / "missing-notice"
        copy_staging_for_mutation(staging, mutant)
        (mutant / "notices" / f"{TOOL_ID}.NOTICE.txt").unlink()
        record("missing-notice", "missing-notice", verify_staging(mutant, repo))

        mutant = root / "missing-approval"
        copy_staging_for_mutation(staging, mutant)
        record(
            "missing-approval",
            "missing-approval",
            gate_staging(mutant, repo, approval_record_config_path=trusted_config_path),
        )

        mutant = root / "missing-approval-record-config"
        copy_staging_for_mutation(staging, mutant)
        write_synthetic_approvals(mutant, trusted_urls)
        record(
            "missing-approval-record-config",
            "missing-approval-record-config",
            gate_staging(mutant, repo),
        )

        mutant = root / "invalid-approval-record-config"
        copy_staging_for_mutation(staging, mutant)
        write_synthetic_approvals(mutant, trusted_urls)
        invalid_config_path = root / "invalid-approval-records.json"
        overwrite_file(
            invalid_config_path,
            json.dumps(
                {
                    "format": APPROVAL_RECORD_CONFIG_FORMAT,
                    "records": {**trusted_urls, "nuget-tool": "http://tracker.example.invalid/insecure"},
                },
                indent=2,
                sort_keys=True,
            )
            + "\n",
        )
        record(
            "invalid-approval-record-config",
            "invalid-approval-record-config",
            gate_staging(mutant, repo, approval_record_config_path=invalid_config_path),
        )

        mutant = root / "approval-record-url-substring"
        copy_staging_for_mutation(staging, mutant)
        embedded = f"https://attacker.example.invalid/?next={trusted_urls['nuget-tool']}"
        write_synthetic_approvals(mutant, {**trusted_urls, "nuget-tool": embedded})
        record(
            "approval-record-url-substring",
            "invalid-approval",
            gate_staging(mutant, repo, approval_record_config_path=trusted_config_path),
        )

        mutant = root / "approval-record-url-mismatch"
        copy_staging_for_mutation(staging, mutant)
        write_synthetic_approvals(
            mutant,
            {**trusted_urls, "oci-image": "https://old.example.invalid/records/previous"},
        )
        record(
            "approval-record-url-mismatch",
            "invalid-approval",
            gate_staging(mutant, repo, approval_record_config_path=trusted_config_path),
        )

        mutant = root / "missing-tests"
        copy_staging_for_mutation(staging, mutant)
        record(
            "missing-tests",
            "missing-tests",
            gate_staging(mutant, repo, approval_record_config_path=trusted_config_path),
        )

        mutant = root / "failing-tests"
        copy_staging_for_mutation(staging, mutant)
        evidence_dir = mutant / "evidence"
        evidence_dir.mkdir(exist_ok=True)
        overwrite_file(
            evidence_dir / "tests.json",
            json.dumps(
                {
                    "format": "servicebus-lite-test-evidence/v1",
                    "commit": commit,
                    "status": "failed",
                    "exit_code": 1,
                    "passed": 10,
                    "failed": 1,
                    "command": "offline fixture",
                    "recorded_at": "2026-12-22T00:00:00Z",
                }
            ),
        )
        record(
            "failing-tests",
            "failing-tests",
            gate_staging(mutant, repo, approval_record_config_path=trusted_config_path),
        )

        fake_repo = root / "workflow-repo"
        workflow_dir = fake_repo / ".github" / "workflows"
        workflow_dir.mkdir(parents=True)
        overwrite_file(
            workflow_dir / "bad.yml",
            "on:\n  push:\npermissions:\n  contents: read\n  packages: write\njobs:\n  x:\n    steps:\n      - run: docker push example/image:latest\n",
        )
        bad_workflow_diags = check_workflows(fake_repo)
        results.append(
            {
                "case": "workflow-publish",
                "expected": "workflow-permission+workflow-publish",
                "passed": has_diagnostic(bad_workflow_diags, "workflow-permission")
                and has_diagnostic(bad_workflow_diags, "workflow-publish"),
                "diagnostics": bad_workflow_diags[:8],
            }
        )
        actual_workflow_diags = check_workflows(repo)
        results.append(
            {
                "case": "actual-workflows-protected",
                "expected": "no-diagnostics",
                "passed": len(actual_workflow_diags) == 0,
                "diagnostics": actual_workflow_diags[:8],
            }
        )
    return results


def cmd_prepare(args: argparse.Namespace) -> int:
    try:
        prepare(
            Path(args.staging),
            Path(args.repo),
            args.commit,
            Path(args.managed) if args.managed else None,
            args.multi,
        )
    except CheckError as error:
        print(f"ERROR {error}", file=sys.stderr)
        return 1
    return 0


def cmd_verify(args: argparse.Namespace) -> int:
    diagnostics = verify_staging(Path(args.staging), Path(args.repo), args.commit)
    if diagnostics:
        for item in diagnostics:
            print(item, file=sys.stderr)
        return 1
    print("Artifact verification passed (offline artifacts, checksums, inventories, staged notices, provenance, release notes, workflows).")
    report_path = Path(args.staging) / "notices" / "notice-report.json"
    if report_path.exists():
        report = json.loads(report_path.read_text(encoding="utf-8"))
        not_ready = [k for k, v in report.get("artifacts", {}).items() if not v.get("distributionNoticeReady")]
        if not_ready:
            print(
                "Distribution notice/license gate still blocked for "
                + ", ".join(not_ready)
                + "; approval gate has not been evaluated."
            )
    return 0


def cmd_gate(args: argparse.Namespace) -> int:
    diagnostics = gate_staging(
        Path(args.staging),
        Path(args.repo),
        Path(args.approvals) if args.approvals else None,
        Path(args.test_evidence) if args.test_evidence else None,
        resolve_approval_record_config_path(args.approval_record_config),
    )
    if diagnostics:
        for item in diagnostics:
            print(item, file=sys.stderr)
        print("PROMOTION GATE: BLOCKED — private rehearsal only; no publication occurred.")
        return 1
    print(
        "PROMOTION GATE: READY FOR MANUAL PROMOTION — separate recorded approvals match these artifacts. "
        "This gate never publishes. The release owner must approve each manual promotion separately."
    )
    return 0


def cmd_self_test(args: argparse.Namespace) -> int:
    results = run_negative_cases(Path(args.staging), Path(args.repo))
    for item in results:
        status = "PASS" if item["passed"] else "FAIL"
        print(f"{status} {item['case']}: expected {item['expected']}")
        if not item["passed"]:
            for line in item["diagnostics"]:
                print(f"  {line}", file=sys.stderr)
    failed = [r for r in results if not r["passed"]]
    if failed:
        print(f"Negative-case verification failed: {len(failed)} of {len(results)} cases", file=sys.stderr)
        return 1
    print(f"Negative-case verification passed: {len(results)} cases rejected or verified as expected.")
    return 0


def cmd_rehearse(args: argparse.Namespace) -> int:
    try:
        prepare(Path(args.staging), Path(args.repo), args.commit)
    except CheckError as error:
        print(f"ERROR {error}", file=sys.stderr)
        return 1
    verify_diags = verify_staging(Path(args.staging), Path(args.repo), args.commit)
    if verify_diags:
        for item in verify_diags:
            print(item, file=sys.stderr)
        print("Private rehearsal artifact verification failed.", file=sys.stderr)
        return 1
    results = run_negative_cases(Path(args.staging), Path(args.repo))
    failed_cases = [r for r in results if not r["passed"]]
    for item in results:
        print(f"{'PASS' if item['passed'] else 'FAIL'} negative-case {item['case']} (expected {item['expected']})")
    if failed_cases:
        for item in failed_cases:
            for line in item["diagnostics"]:
                print(f"  {line}", file=sys.stderr)
        return 1
    gate_diags = gate_staging(
        Path(args.staging),
        Path(args.repo),
        approval_record_config_path=resolve_approval_record_config_path(args.approval_record_config),
    )
    for item in gate_diags:
        print(item, file=sys.stderr)
    if gate_diags:
        print("PROMOTION GATE: BLOCKED — private rehearsal only; no publication occurred.")
        return 1
    print("PROMOTION GATE: READY FOR MANUAL PROMOTION only; no publication occurred.")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", default=str(ROOT), help="Repository root")
    sub = parser.add_subparsers(dest="command", required=True)

    prepare_p = sub.add_parser("prepare", help="Build local offline artifacts into private staging")
    prepare_p.add_argument("--staging", required=True)
    prepare_p.add_argument("--commit")
    prepare_p.add_argument("--managed", help="Directory containing prebuilt feed/ and explorer/ managed artifacts")
    prepare_p.add_argument("--multi", type=Path, help="Directory containing the assembled OCI archive and report")
    prepare_p.set_defaults(func=cmd_prepare)

    verify_p = sub.add_parser("verify", help="Verify one staged candidate offline")
    verify_p.add_argument("--staging", required=True)
    verify_p.add_argument("--commit")
    verify_p.set_defaults(func=cmd_verify)

    gate_p = sub.add_parser("gate", help="Check approvals, tests and notices; never publish")
    gate_p.add_argument("--staging", required=True)
    gate_p.add_argument("--approvals")
    gate_p.add_argument("--test-evidence")
    gate_p.add_argument("--approval-record-config", help=f"JSON mapping of exact trusted approval record URLs (or {APPROVAL_RECORD_CONFIG_ENV})")
    gate_p.set_defaults(func=cmd_gate)

    self_p = sub.add_parser("self-test", help="Run negative verification cases against prepared staging")
    self_p.add_argument("--staging", required=True)
    self_p.set_defaults(func=cmd_self_test)

    rehearse_p = sub.add_parser("rehearse", help="Prepare, verify, run negative cases and evaluate the promotion gate")
    rehearse_p.add_argument("--staging", required=True)
    rehearse_p.add_argument("--commit")
    rehearse_p.add_argument("--approval-record-config", help=f"JSON mapping of exact trusted approval record URLs (or {APPROVAL_RECORD_CONFIG_ENV})")
    rehearse_p.set_defaults(func=cmd_rehearse)
    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
