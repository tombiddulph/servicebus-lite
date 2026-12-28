#!/usr/bin/env python3
"""Build and validate the shared managed NuGet packages and Explorer publish tree.

The artifact layout is rooted at:
  feed/ServiceBusLite.<version>.nupkg
  feed/ServiceBusLite.Aspire.Hosting.<version>.nupkg
  feed/ServiceBusLite.Testing.<version>.nupkg
  feed/ServiceBusLite.Mcp.<version>.nupkg
  feed/ServiceBusLite.Testcontainers.<version>.nupkg
  explorer/<raw ServiceBusLite.Explorer.Host publish tree>

Used by both the Test workflow on main pushes and private_rehearsal.py so
package/publish flags and artifact validation cannot drift.
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
from typing import Callable
import xml.etree.ElementTree as ET
import zipfile
import mcp_tool

TOOL_ID = "ServiceBusLite"
ASPIRE_ID = "ServiceBusLite.Aspire.Hosting"
TESTING_ID = "ServiceBusLite.Testing"
MCP_ID = "ServiceBusLite.Mcp"
TESTCONTAINERS_ID = "ServiceBusLite.Testcontainers"
PACKAGE_KEYS = ("tool", "aspire", "testing", "mcp", "testcontainers")
PACKAGE_IDS = {
    "tool": TOOL_ID,
    "aspire": ASPIRE_ID,
    "testing": TESTING_ID,
    "mcp": MCP_ID,
    "testcontainers": TESTCONTAINERS_ID,
}
PROJECTS = {
    "tool": "src/ServiceBusLite.Tool/ServiceBusLite.Tool.csproj",
    "aspire": "src/ServiceBusLite.Aspire.Hosting/ServiceBusLite.Aspire.Hosting.csproj",
    "testing": "src/ServiceBusLite.Testing/ServiceBusLite.Testing.csproj",
    "mcp": "src/ServiceBusLite.Mcp/ServiceBusLite.Mcp.csproj",
    "testcontainers": "src/ServiceBusLite.Testcontainers/ServiceBusLite.Testcontainers.csproj",
}
NATIVE_PROJECT = "src/ServiceBusLite.Native/ServiceBusLite.Native.csproj"
EXPLORER_HOST_PROJECT = "src/ServiceBusLite.Explorer.Host/ServiceBusLite.Explorer.Host.csproj"
FEED_SUBDIR = "feed"
EXPLORER_SUBDIR = "explorer"
ARTIFACT_SUBDIRS = (FEED_SUBDIR, EXPLORER_SUBDIR)

VERSION_RE = re.compile(
    r"^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)"
    r"(?:-[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?"
    r"(?:\+[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?$"
)

Runner = Callable[[list[str], Path, dict[str, str] | None], str]


class ManagedError(Exception):
    """Raised when managed artifact building or layout validation fails."""


def package_filenames(version: str) -> dict[str, str]:
    if not VERSION_RE.fullmatch(version):
        raise ManagedError(f"Invalid package version: {version!r}")
    return {key: f"{PACKAGE_IDS[key]}.{version}.nupkg" for key in PACKAGE_KEYS}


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
        raise ManagedError(f"{' '.join(command[:3])} exited {process.returncode}: {detail}")
    return process.stdout.strip()


def _parse_xml(path: Path) -> ET.Element:
    try:
        return ET.parse(path).getroot()
    except (OSError, ET.ParseError) as error:
        raise ManagedError(f"{path} could not be read as XML: {error}") from error


def _parse_single_property(path: Path, tag: str) -> str:
    root = _parse_xml(path)
    values = [
        node.text.strip()
        for node in root.iter()
        if node.tag.rsplit("}", 1)[-1] == tag and node.text and node.text.strip()
    ]
    if len(values) != 1:
        raise ManagedError(f"{path} must declare exactly one {tag}")
    return values[0]


def _reject_version_overrides(csproj: Path) -> None:
    root = _parse_xml(csproj)
    for node in root.iter():
        tag = node.tag.rsplit("}", 1)[-1]
        if tag in ("Version", "PackageVersion"):
            raise ManagedError(
                f"{csproj} must not declare {tag}; release versions are declared centrally in Directory.Build.props"
            )


def read_managed_version(repo: Path, expected_version: str | None = None) -> str:
    version = _parse_single_property(repo / "Directory.Build.props", "Version")
    release_projects = [
        *(PROJECTS[key] for key in PACKAGE_KEYS),
        EXPLORER_HOST_PROJECT,
        NATIVE_PROJECT,
    ]
    for project in release_projects:
        _reject_version_overrides(repo / project)
    if not VERSION_RE.fullmatch(version):
        raise ManagedError(f"Invalid managed version: {version!r}")
    if expected_version is not None and version != expected_version:
        raise ManagedError(f"Managed version {version!r} does not match expected {expected_version!r}")
    return version


def _safe_name(name: str) -> bool:
    return bool(name) and name not in (".", "..") and "/" not in name and "\\" not in name


def _lstat_dir(path: Path, label: str) -> None:
    try:
        info = os.lstat(path)
    except OSError as error:
        raise ManagedError(f"{label} is missing or inaccessible: {path} ({error})") from error
    if stat.S_ISLNK(info.st_mode):
        raise ManagedError(f"{label} must not be a symlink: {path}")
    if not stat.S_ISDIR(info.st_mode):
        raise ManagedError(f"{label} must be a regular directory: {path}")


def _lstat_file(path: Path, label: str) -> os.stat_result:
    try:
        info = os.lstat(path)
    except OSError as error:
        raise ManagedError(f"{label} is missing or inaccessible: {path} ({error})") from error
    if stat.S_ISLNK(info.st_mode):
        raise ManagedError(f"{label} must not be a symlink: {path}")
    if not stat.S_ISREG(info.st_mode):
        raise ManagedError(f"{label} must be a regular file: {path}")
    if info.st_size <= 0:
        raise ManagedError(f"{label} must not be empty: {path}")
    return info


def _copy_regular_file(source: Path, destination: Path, mode: int = 0o644) -> None:
    expected = _lstat_file(source, f"source file {source.name}")
    read_flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    write_flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
    copied = 0
    src_fd = os.open(source, read_flags)
    try:
        dst_fd = os.open(destination, write_flags, mode)
        try:
            with os.fdopen(src_fd, "rb", closefd=False) as src_stream, os.fdopen(
                dst_fd, "wb", closefd=False
            ) as dst_stream:
                while True:
                    chunk = src_stream.read(1024 * 1024)
                    if not chunk:
                        break
                    dst_stream.write(chunk)
                    copied += len(chunk)
            os.fchmod(dst_fd, mode)
        finally:
            os.close(dst_fd)
    finally:
        os.close(src_fd)
    if copied != expected.st_size:
        raise ManagedError(f"Short copy from {source} to {destination}: {copied} != {expected.st_size}")


def validate_managed_dir(managed_dir: Path, version: str) -> tuple[dict[str, Path], Path]:
    """Validate that managed_dir contains only exact feed/*.nupkg and regular explorer/* files."""
    expected_files = package_filenames(version)
    root = Path(os.path.abspath(str(managed_dir)))
    _lstat_dir(root, "managed directory")
    top_entries = set(os.listdir(root))
    if top_entries != set(ARTIFACT_SUBDIRS):
        raise ManagedError(
            f"managed directory must contain exactly {sorted(ARTIFACT_SUBDIRS)}, got {sorted(top_entries)}"
        )

    feed_dir = root / FEED_SUBDIR
    _lstat_dir(feed_dir, "managed feed directory")
    actual_feed = set(os.listdir(feed_dir))
    expected_feed = set(expected_files.values())
    if actual_feed != expected_feed:
        raise ManagedError(
            f"managed feed directory must contain exactly {sorted(expected_feed)}, got {sorted(actual_feed)}"
        )
    packages: dict[str, Path] = {}
    for key, filename in expected_files.items():
        path = feed_dir / filename
        _lstat_file(path, f"managed package {FEED_SUBDIR}/{filename}")
        packages[key] = path

    explorer_dir = root / EXPLORER_SUBDIR
    _lstat_dir(explorer_dir, "managed explorer directory")

    def on_walk_error(error: OSError) -> None:
        raise ManagedError(f"unable to inspect managed explorer directory: {error}") from error

    file_count = 0
    for dirpath, dirnames, filenames in os.walk(explorer_dir, topdown=True, followlinks=False, onerror=on_walk_error):
        current = Path(dirpath)
        for dname in dirnames:
            if not _safe_name(dname):
                raise ManagedError(f"unsafe directory name in managed explorer tree: {dname!r}")
            child = current / dname
            rel = child.relative_to(explorer_dir).as_posix()
            _lstat_dir(child, f"managed explorer directory {EXPLORER_SUBDIR}/{rel}")
        for fname in filenames:
            if not _safe_name(fname):
                raise ManagedError(f"unsafe file name in managed explorer tree: {fname!r}")
            child = current / fname
            rel = child.relative_to(explorer_dir).as_posix()
            _lstat_file(child, f"managed explorer file {EXPLORER_SUBDIR}/{rel}")
            file_count += 1
    if file_count == 0:
        raise ManagedError("managed explorer directory contains no files")
    return packages, explorer_dir


def copy_managed_into_staging(managed_dir: Path, staging: Path, version: str) -> tuple[dict[str, Path], Path]:
    """Copy validated prebuilt feed/*.nupkg and explorer/* into private staging without symlinks."""
    staging_root = Path(os.path.abspath(str(staging)))
    managed_root = Path(os.path.abspath(str(managed_dir)))
    if managed_root == staging_root or staging_root in managed_root.parents:
        raise ManagedError("managed directory must not be inside the staging directory")
    packages, explorer_src = validate_managed_dir(managed_root, version)

    artifacts_dir = staging_root / "artifacts"
    _lstat_dir(artifacts_dir, "staging artifacts directory")
    staged_packages: dict[str, Path] = {}
    for key, src_path in packages.items():
        dst_path = artifacts_dir / src_path.name
        _copy_regular_file(src_path, dst_path)
        staged_packages[key] = dst_path

    explorer_dst = staging_root / "publish-explorer-host"
    if os.path.lexists(explorer_dst):
        raise ManagedError(f"staging explorer destination already exists: {explorer_dst}")
    os.mkdir(explorer_dst, 0o700)
    for dirpath, dirnames, filenames in os.walk(explorer_src, topdown=True, followlinks=False):
        current = Path(dirpath)
        rel_dir = current.relative_to(explorer_src)
        target_dir = explorer_dst / rel_dir
        for dname in sorted(dirnames):
            os.mkdir(target_dir / dname, 0o700)
        for fname in sorted(filenames):
            _copy_regular_file(current / fname, target_dir / fname)
    return staged_packages, explorer_dst


def restore_project(
    dotnet: str,
    repo: Path,
    project: str,
    *,
    artifacts_path: Path,
    nuget_config: Path | None = None,
    env: dict[str, str] | None = None,
    run_fn: Runner | None = None,
) -> None:
    cmd = [dotnet, "restore", project]
    if nuget_config is not None:
        cmd.extend(["--configfile", str(nuget_config), "--no-http-cache"])
    cmd.extend(["--artifacts-path", str(artifacts_path), "--disable-build-servers"])
    if nuget_config is not None:
        cmd.append("-p:NuGetAudit=false")
    cmd.append("-v:minimal")
    (run_fn or _default_run)(cmd, repo, env)


def pack_project(
    dotnet: str,
    repo: Path,
    key: str,
    feed_dir: Path,
    *,
    artifacts_path: Path,
    env: dict[str, str] | None = None,
    run_fn: Runner | None = None,
) -> None:
    if key not in PROJECTS:
        raise ManagedError(f"Unknown package key: {key!r}")
    cmd = [
        dotnet,
        "pack",
        PROJECTS[key],
        "--no-restore",
        "-c",
        "Release",
        "-warnaserror",
        "--artifacts-path",
        str(artifacts_path),
        "--disable-build-servers",
        "-o",
        str(feed_dir),
        "-p:DebugType=None",
    ]
    if key in ("aspire", "testing"):
        cmd.append("-p:IncludeContentInPack=true")
    cmd.append("-p:ContinuousIntegrationBuild=true")
    (run_fn or _default_run)(cmd, repo, env)


def publish_explorer_host(
    dotnet: str,
    repo: Path,
    explorer_dir: Path,
    *,
    artifacts_path: Path,
    env: dict[str, str] | None = None,
    run_fn: Runner | None = None,
) -> None:
    cmd = [
        dotnet,
        "publish",
        EXPLORER_HOST_PROJECT,
        "--no-restore",
        "-c",
        "Release",
        "-warnaserror",
        "--artifacts-path",
        str(artifacts_path),
        "--disable-build-servers",
        "-o",
        str(explorer_dir),
        "-p:UseAppHost=false",
        "-p:IsTransformWebConfigDisabled=true",
        "-p:DebugType=None",
        "-p:ContinuousIntegrationBuild=true",
    ]
    (run_fn or _default_run)(cmd, repo, env)


def verify_testcontainers_payload(path: Path) -> None:
    required = {f"lib/{framework}/{TESTCONTAINERS_ID}.{extension}"
                for framework in ("net10.0", "net11.0") for extension in ("dll", "xml")}
    with zipfile.ZipFile(path) as archive:
        missing = required - set(archive.namelist())
    if missing:
        raise ManagedError(f"Testcontainers package missing payload: {sorted(missing)}")


def build_managed(
    repo: Path,
    output_dir: Path,
    work_dir: Path,
    *,
    version: str | None = None,
    nuget_config: Path | None = None,
    dotnet: str | None = None,
    env: dict[str, str] | None = None,
    run_fn: Runner | None = None,
) -> tuple[dict[str, Path], Path]:
    """Build all five release-quality NuGet packages and Explorer publish into output_dir."""
    repo = repo.resolve()
    resolved_version = read_managed_version(repo, version)
    output_root = Path(os.path.abspath(str(output_dir)))
    work_root = Path(os.path.abspath(str(work_dir)))
    if os.path.lexists(output_root):
        raise ManagedError(f"output directory already exists: {output_root}")
    if output_root == work_root or work_root in output_root.parents or output_root in work_root.parents:
        raise ManagedError("output directory and work directory must be disjoint")

    dotnet_bin = dotnet or shutil.which("dotnet")
    if not dotnet_bin:
        raise ManagedError("dotnet SDK not found on PATH")

    os.makedirs(output_root / FEED_SUBDIR, exist_ok=False)
    os.makedirs(output_root / EXPLORER_SUBDIR, exist_ok=False)
    work_root.mkdir(parents=True, exist_ok=True)

    feed_dir = output_root / FEED_SUBDIR
    explorer_dir = output_root / EXPLORER_SUBDIR
    for key in PACKAGE_KEYS:
        build_dir = work_root / f"build-{key}"
        restore_project(
            dotnet_bin,
            repo,
            PROJECTS[key],
            artifacts_path=build_dir,
            nuget_config=nuget_config,
            env=env,
            run_fn=run_fn,
        )
        pack_project(
            dotnet_bin,
            repo,
            key,
            feed_dir,
            artifacts_path=build_dir,
            env=env,
            run_fn=run_fn,
        )

    build_explorer = work_root / "build-explorer-host"
    restore_project(
        dotnet_bin,
        repo,
        EXPLORER_HOST_PROJECT,
        artifacts_path=build_explorer,
        nuget_config=nuget_config,
        env=env,
        run_fn=run_fn,
    )
    publish_explorer_host(
        dotnet_bin,
        repo,
        explorer_dir,
        artifacts_path=build_explorer,
        env=env,
        run_fn=run_fn,
    )
    packages, explorer = validate_managed_dir(output_root, resolved_version)
    try:
        verify_testcontainers_payload(packages["testcontainers"])
        mcp_tool.verify_mcp_package(packages["mcp"], repo, resolved_version)
        mcp_tool.verify_broker_package_independent(packages["tool"], repo, resolved_version)
    except (mcp_tool.McpPackageError, OSError, ValueError, zipfile.BadZipFile) as error:
        raise ManagedError(f"Managed package verification failed: {error}") from error
    return packages, explorer


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    build_p = sub.add_parser("build", help="Build feed/*.nupkg and explorer/* with release flags")
    build_p.add_argument("--repo", default=str(Path(__file__).resolve().parents[2]))
    build_p.add_argument("--output", required=True, help="New output directory for feed/ and explorer/")
    build_p.add_argument("--work", required=True, help="Disjoint directory for restore/build intermediates")
    build_p.add_argument("--version", help="Expected version matching all managed projects")
    build_p.add_argument("--nuget-config", help="Optional offline NuGet.Config")

    validate_p = sub.add_parser("validate", help="Validate feed/*.nupkg and explorer/* layout")
    validate_p.add_argument("--managed", required=True, help="Directory containing feed/ and explorer/")
    validate_p.add_argument("--version", required=True, help="Expected package version")

    args = parser.parse_args(argv)
    try:
        if args.command == "build":
            build_managed(
                Path(args.repo),
                Path(args.output),
                Path(args.work),
                version=args.version,
                nuget_config=Path(args.nuget_config) if args.nuget_config else None,
            )
            print(f"Built managed artifacts at {args.output}")
        else:
            packages, explorer_dir = validate_managed_dir(Path(args.managed), args.version)
            print(
                f"Validated managed artifacts: {', '.join(p.name for p in packages.values())} "
                f"and {explorer_dir.name}/"
            )
    except ManagedError as error:
        print(f"ERROR {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
