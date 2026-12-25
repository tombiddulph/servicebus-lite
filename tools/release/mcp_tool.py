#!/usr/bin/env python3
"""Pack and verify the optional ServiceBusLite.Mcp .NET tool package.

This script is local-only and never publishes. It provides the manual release
check for the optional MCP package, which stays outside the existing managed
release feed and registry publication workflow.
"""

from __future__ import annotations

import argparse
import hashlib
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import zipfile
import xml.etree.ElementTree as ET
from typing import Callable

ROOT = Path(__file__).resolve().parents[2]
MCP_ID = "ServiceBusLite.Mcp"
MCP_PROJECT = "src/ServiceBusLite.Mcp/ServiceBusLite.Mcp.csproj"
MCP_README = "src/ServiceBusLite.Mcp/README.md"
MCP_COMMAND = "servicebus-lite-mcp"
BROKER_ID = "ServiceBusLite"
BROKER_PROJECT = "src/ServiceBusLite.Tool/ServiceBusLite.Tool.csproj"
REPO_URL = "https://github.com/tombiddulph/servicebus-lite"
VERSION_RE = re.compile(
    r"^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)"
    r"(?:-[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?"
    r"(?:\+[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?$"
)
ROOT_FILES = ("README.md", "LICENSE", "THIRD-PARTY-NOTICES.md")
REQUIRED_MCP_FILES = (
    "tools/net11.0/any/ServiceBusLite.Mcp.dll",
    "tools/net11.0/any/ServiceBusLite.Mcp.runtimeconfig.json",
    "tools/net11.0/any/ServiceBusLite.Mcp.deps.json",
    "tools/net11.0/any/ServiceBusLite.Management.dll",
    "tools/net11.0/any/ModelContextProtocol.dll",
    "tools/net11.0/any/ModelContextProtocol.Core.dll",
    "tools/net11.0/any/Microsoft.Extensions.Hosting.dll",
    "tools/net11.0/any/Microsoft.Extensions.AI.Abstractions.dll",
    "tools/net11.0/any/DotnetToolSettings.xml",
)
MCP_FORBIDDEN_MARKERS = (
    "ServiceBusLite.Native",
    "ServiceBusLite.Broker",
    "ServiceBusLite.Tool",
    "ServiceBusLite.Explorer",
    "Microsoft.Azure.Amqp",
    "Amqp.Net.dll",
    "AMQPNetLite",
    "Microsoft.Data.Sqlite",
    "SQLitePCLRaw",
    "OpenTelemetry",
    "wwwroot",
    "json-editor.js",
)
BROKER_FORBIDDEN_MARKERS = (
    "ServiceBusLite.Mcp",
    "ModelContextProtocol",
    "Microsoft.Extensions.AI",
    "Microsoft.Extensions.Hosting",
)
FORBIDDEN_DATA_RE = re.compile(
    r"^\.env($|\.)|^(appsettings.*|config|secrets)\.json$|"
    r"\.(db|sqlite3?)(-.*)?$|\.(log|trx|pem|pfx|key|pdb|dbg|PackageAssets\.json)$",
    re.IGNORECASE,
)

Runner = Callable[[list[str], Path, dict[str, str] | None], str]


class McpPackageError(Exception):
    """Raised when packing or verifying the optional MCP tool package fails."""


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _default_run(command: list[str], cwd: Path, env: dict[str, str] | None = None) -> str:
    process = subprocess.run(
        command,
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
        raise McpPackageError(f"{' '.join(command[:3])} exited {process.returncode}: {detail}")
    return process.stdout.strip()


def read_version(repo: Path, expected: str | None = None) -> str:
    props = repo / "Directory.Build.props"
    try:
        root = ET.parse(props).getroot()
    except (OSError, ET.ParseError) as error:
        raise McpPackageError(f"Cannot read {props}: {error}") from error
    versions = [
        (node.text or "").strip()
        for node in root.iter()
        if node.tag.rsplit("}", 1)[-1] == "Version" and (node.text or "").strip()
    ]
    if len(versions) != 1 or not VERSION_RE.fullmatch(versions[0]):
        raise McpPackageError(f"{props} must declare exactly one valid Version")
    version = versions[0]
    if expected is not None and version != expected:
        raise McpPackageError(f"Managed version {version!r} does not match expected {expected!r}")

    project = repo / MCP_PROJECT
    try:
        project_root = ET.parse(project).getroot()
    except (OSError, ET.ParseError) as error:
        raise McpPackageError(f"Cannot read {project}: {error}") from error
    for node in project_root.iter():
        if node.tag.rsplit("}", 1)[-1] in ("Version", "PackageVersion"):
            raise McpPackageError(
                f"{MCP_PROJECT} must not declare Version or PackageVersion; versions are central"
            )
    return version


def pack_mcp(
    repo: Path,
    feed_dir: Path,
    work_dir: Path,
    *,
    version: str | None = None,
    nuget_config: Path | None = None,
    dotnet: str | None = None,
    env: dict[str, str] | None = None,
    run_fn: Runner | None = None,
) -> Path:
    repo = repo.resolve()
    resolved_version = read_version(repo, version)
    feed = Path(os.path.abspath(str(feed_dir)))
    work = Path(os.path.abspath(str(work_dir)))
    dotnet_bin = dotnet or shutil.which("dotnet")
    if not dotnet_bin:
        raise McpPackageError("dotnet SDK not found on PATH")
    feed.mkdir(parents=True, exist_ok=True)
    work.mkdir(parents=True, exist_ok=True)
    runner = run_fn or _default_run

    restore = [dotnet_bin, "restore", MCP_PROJECT]
    if nuget_config is not None:
        restore.extend(["--configfile", str(nuget_config), "--no-http-cache"])
    restore.extend(["--artifacts-path", str(work), "--disable-build-servers"])
    if nuget_config is not None:
        restore.append("-p:NuGetAudit=false")
    restore.append("-v:minimal")
    runner(restore, repo, env)

    runner(
        [
            dotnet_bin,
            "pack",
            MCP_PROJECT,
            "--no-restore",
            "-c",
            "Release",
            "-warnaserror",
            "--artifacts-path",
            str(work),
            "--disable-build-servers",
            "-o",
            str(feed),
            "-p:DebugType=None",
            "-p:ContinuousIntegrationBuild=true",
        ],
        repo,
        env,
    )
    package = feed / f"{MCP_ID}.{resolved_version}.nupkg"
    if package.is_symlink() or not package.is_file():
        raise McpPackageError(f"Pack did not produce {package}")
    return package


def _normalize_entry(name: str) -> str:
    text = name.replace("\\", "/")
    while text.startswith("/"):
        text = text[1:]
    parts = [part for part in text.split("/") if part not in ("", ".")]
    if any(part == ".." for part in parts):
        raise McpPackageError(f"Unsafe archive entry path: {name!r}")
    return "/".join(parts)


def _read_entries(package: Path) -> tuple[dict[str, bytes], str]:
    entries: dict[str, bytes] = {}
    with zipfile.ZipFile(package) as archive:
        for info in archive.infolist():
            if info.is_dir():
                continue
            name = _normalize_entry(info.filename)
            if name in entries:
                raise McpPackageError(f"{package.name} has duplicate entry {name}")
            entries[name] = archive.read(info)
    nuspecs = [name for name in entries if "/" not in name and name.endswith(".nuspec")]
    if len(nuspecs) != 1:
        raise McpPackageError(f"{package.name} must contain exactly one root nuspec")
    return entries, nuspecs[0]


def _parse_metadata(entries: dict[str, bytes], nuspec_name: str, package: Path) -> dict[str, object]:
    try:
        root = ET.fromstring(entries[nuspec_name])
    except ET.ParseError as error:
        raise McpPackageError(f"Cannot parse {package.name} nuspec: {error}") from error
    ns = root.tag.split("}")[0] + "}" if root.tag.startswith("{") else ""
    metadata = root.find(f"{ns}metadata")
    if metadata is None:
        raise McpPackageError(f"{package.name} nuspec has no metadata")

    def child(name: str) -> str:
        element = metadata.find(f"{ns}{name}")
        return (element.text or "").strip() if element is not None else ""

    license_element = metadata.find(f"{ns}license")
    license_type = license_element.attrib.get("type", "") if license_element is not None else ""
    license_value = (license_element.text or "").strip() if license_element is not None else ""
    repository_element = metadata.find(f"{ns}repository")
    repository = dict(repository_element.attrib) if repository_element is not None else {}
    package_types = [
        item.attrib.get("name", "")
        for item in metadata.iter()
        if item.tag.rsplit("}", 1)[-1] == "packageType"
    ]
    return {
        "id": child("id"),
        "version": child("version"),
        "authors": child("authors"),
        "description": child("description"),
        "licenseType": license_type,
        "license": license_value,
        "readme": child("readme"),
        "packageTypes": package_types,
        "repository": repository,
    }


def _verify_root_files(
    entries: dict[str, bytes], repo: Path, package: Path, readme_source: str
) -> None:
    expected_sources = {
        "README.md": repo / readme_source,
        "LICENSE": repo / "LICENSE",
        "THIRD-PARTY-NOTICES.md": repo / "THIRD-PARTY-NOTICES.md",
    }
    for root_name, source in expected_sources.items():
        data = entries.get(root_name)
        if data is None:
            raise McpPackageError(f"{package.name} is missing root {root_name}")
        if source.is_symlink() or not source.is_file():
            raise McpPackageError(f"Repository source {source} is missing")
        if data != source.read_bytes():
            raise McpPackageError(f"{package.name} root {root_name} does not match {source}")


def _check_forbidden_data(entries: dict[str, bytes], package: Path) -> None:
    for name in entries:
        base = name.rsplit("/", 1)[-1]
        if FORBIDDEN_DATA_RE.search(base) or name.lower().endswith(".pdb"):
            raise McpPackageError(f"{package.name} contains forbidden data entry {name}")


def verify_mcp_package(package: Path, repo: Path, version: str | None = None) -> dict[str, object]:
    package = package.resolve()
    repo = repo.resolve()
    if package.is_symlink() or not package.is_file():
        raise McpPackageError(f"Missing package: {package}")
    resolved_version = read_version(repo, version)
    entries, nuspec_name = _read_entries(package)
    metadata = _parse_metadata(entries, nuspec_name, package)
    if metadata["id"] != MCP_ID:
        raise McpPackageError(f"{package.name} id {metadata['id']!r} != {MCP_ID!r}")
    if metadata["version"] != resolved_version:
        raise McpPackageError(
            f"{package.name} version {metadata['version']!r} != {resolved_version!r}"
        )
    if metadata["licenseType"] != "expression" or metadata["license"] != "Apache-2.0":
        raise McpPackageError(
            f"{package.name} must declare Apache-2.0, got "
            f"{metadata['licenseType']}/{metadata['license']!r}"
        )
    if metadata["readme"] != "README.md":
        raise McpPackageError(f"{package.name} must declare README.md")
    if "DotnetTool" not in metadata["packageTypes"]:
        raise McpPackageError(f"{package.name} is not a DotnetTool package")
    repository = metadata["repository"]
    if not isinstance(repository, dict) or repository.get("type") != "git" or repository.get("url") != REPO_URL:
        raise McpPackageError(f"{package.name} repository metadata must identify {REPO_URL}")

    _verify_root_files(entries, repo, package, MCP_README)
    _check_forbidden_data(entries, package)
    missing = sorted(set(REQUIRED_MCP_FILES) - set(entries))
    if missing:
        raise McpPackageError(f"{package.name} is missing required entries: {missing}")
    lower_names = [name.lower() for name in entries]
    for marker in MCP_FORBIDDEN_MARKERS:
        if any(marker.lower() in name for name in lower_names):
            raise McpPackageError(f"{package.name} contains broker/Explorer payload marker {marker}")
    for name, data in entries.items():
        if not data:
            raise McpPackageError(f"{package.name} contains empty entry {name}")

    settings_name = "tools/net11.0/any/DotnetToolSettings.xml"
    try:
        settings_root = ET.fromstring(entries[settings_name])
    except ET.ParseError as error:
        raise McpPackageError(f"Cannot parse {settings_name}: {error}") from error
    commands = [
        node.attrib
        for node in settings_root.iter()
        if node.tag.rsplit("}", 1)[-1] == "Command"
    ]
    expected_command = {
        "Name": MCP_COMMAND,
        "EntryPoint": "ServiceBusLite.Mcp.dll",
        "Runner": "dotnet",
    }
    if commands != [expected_command]:
        raise McpPackageError(
            f"{package.name} tool command settings mismatch: {commands!r} != {[expected_command]!r}"
        )

    return {
        "id": metadata["id"],
        "version": metadata["version"],
        "command": MCP_COMMAND,
        "entries": len(entries),
        "sha256": sha256_bytes(package.read_bytes()),
    }


def verify_broker_package_independent(package: Path, repo: Path, version: str | None = None) -> None:
    package = package.resolve()
    repo = repo.resolve()
    if package.is_symlink() or not package.is_file():
        raise McpPackageError(f"Missing package: {package}")
    resolved_version = read_version(repo, version)
    entries, nuspec_name = _read_entries(package)
    metadata = _parse_metadata(entries, nuspec_name, package)
    if metadata["id"] != BROKER_ID or metadata["version"] != resolved_version:
        raise McpPackageError(f"{package.name} must be {BROKER_ID} {resolved_version}")
    _verify_root_files(entries, repo, package, "src/ServiceBusLite.Tool/README.md")
    _check_forbidden_data(entries, package)
    lower_names = [name.lower() for name in entries]
    for marker in BROKER_FORBIDDEN_MARKERS:
        if any(marker.lower() in name for name in lower_names):
            raise McpPackageError(f"{package.name} contains MCP payload marker {marker}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    pack_p = sub.add_parser("pack", help="Pack the optional MCP tool package into a local feed")
    pack_p.add_argument("--repo", default=str(ROOT))
    pack_p.add_argument("--feed", required=True, help="Local feed directory for the .nupkg")
    pack_p.add_argument("--work", required=True, help="Directory for restore/build intermediates")
    pack_p.add_argument("--version", help="Expected version matching Directory.Build.props")
    pack_p.add_argument("--nuget-config", help="Optional offline NuGet.Config")

    verify_p = sub.add_parser("verify", help="Verify package metadata, payload and notices")
    verify_p.add_argument("--repo", default=str(ROOT))
    verify_p.add_argument("--package", required=True, help="Path to ServiceBusLite.Mcp.<version>.nupkg")
    verify_p.add_argument("--version", help="Expected version matching Directory.Build.props")
    verify_p.add_argument(
        "--broker-package",
        help="Optional existing ServiceBusLite broker primary package to verify remains independent",
    )

    args = parser.parse_args(argv)
    try:
        if args.command == "pack":
            package = pack_mcp(
                Path(args.repo),
                Path(args.feed),
                Path(args.work),
                version=args.version,
                nuget_config=Path(args.nuget_config) if args.nuget_config else None,
            )
            print(f"Packed optional MCP tool package at {package}")
        else:
            result = verify_mcp_package(Path(args.package), Path(args.repo), args.version)
            if args.broker_package:
                verify_broker_package_independent(
                    Path(args.broker_package), Path(args.repo), args.version
                )
            print(
                f"Verified optional MCP tool package {result['id']} {result['version']} "
                f"(command={result['command']}, entries={result['entries']}, sha256={result['sha256']})"
            )
    except McpPackageError as error:
        print(f"ERROR {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
