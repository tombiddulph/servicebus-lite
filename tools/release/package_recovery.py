#!/usr/bin/env python3
"""Verify remote NuGet/GitHub Packages state during explicit release recovery.

Compares remote package bytes against verified local assets before skipping an
already-published package, and only permits pushing on explicit absence. Any
mismatch, unexpected redirect, authentication failure, malformed metadata or
other ambiguous response fails closed.
"""

from __future__ import annotations

import argparse
import base64
from collections.abc import Mapping
import http.client
import io
import json
import os
from pathlib import Path
import re
import ssl
import stat
import sys
from urllib.error import HTTPError, URLError
from urllib.parse import SplitResult, urljoin, urlsplit
import urllib.request
import zipfile
import zlib

PACKAGES = (
    "ServiceBusLite",
    "ServiceBusLite.Aspire.Hosting",
    "ServiceBusLite.Testing",
    "ServiceBusLite.Mcp",
    "ServiceBusLite.Testcontainers",
)

REGISTRIES = {
    "nuget": {
        "service_index": "https://api.nuget.org/v3/index.json",
        "package_base": "https://api.nuget.org/v3-flatcontainer",
        "auth_host": None,
        "auth_path_prefix": None,
    },
    "github-packages": {
        "service_index": "https://nuget.pkg.github.com/tombiddulph/index.json",
        "package_base": "https://nuget.pkg.github.com/tombiddulph/download",
        "auth_host": "nuget.pkg.github.com",
        "auth_path_prefix": "/tombiddulph/",
    },
}

VERSION_RE = re.compile(
    r"^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)"
    r"(?:-[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?$"
)
DIGITS_RE = re.compile(r"^[0-9]+$")
URL_IN_TEXT_RE = re.compile(r"https?://[^\s\"'<>]+", re.IGNORECASE)
SIGNATURE_ENTRY = ".signature.p7s"
MAX_REDIRECTS = 5
TIMEOUT_SECONDS = 30
MAX_JSON_BYTES = 4 * 1024 * 1024
MAX_PACKAGE_BYTES = 256 * 1024 * 1024
REDIRECT_CODES = frozenset({301, 302, 303, 307, 308})
HTML_CONTENT_TYPES = frozenset({"text/html", "application/xhtml+xml"})


class RecoveryError(Exception):
    """Raised when package recovery cannot confirm exact match or explicit absence."""


def redact_url(url: str) -> str:
    """Return scheme, host, optional port and path only, stripping credentials and query."""
    if not isinstance(url, str) or not url:
        return "<invalid-url>"
    try:
        parts = urlsplit(url.strip())
        hostname = parts.hostname
        port = parts.port
    except ValueError:
        return "<invalid-url>"
    if not parts.scheme or not hostname:
        return "<invalid-url>"
    port_suffix = f":{port}" if port is not None else ""
    return f"{parts.scheme}://{hostname}{port_suffix}{parts.path}"


def sanitize_message(message: str, secrets: tuple[str, ...] = ()) -> str:
    """Scrub URL query/credentials and known secret tokens from diagnostic output."""
    text = URL_IN_TEXT_RE.sub(lambda m: redact_url(m.group(0)), message)
    for secret in secrets:
        if secret:
            text = text.replace(secret, "[REDACTED]")
    return text


def validate_version(version: str) -> None:
    if (
        not isinstance(version, str)
        or len(version) > 128
        or VERSION_RE.fullmatch(version) is None
    ):
        raise RecoveryError("Version must be an exact canonical semantic version without build metadata")


def validate_https_url(url: str, *, is_redirect: bool = False) -> SplitResult:
    if not isinstance(url, str) or not url or url != url.strip():
        raise RecoveryError("Registry URL must be a non-empty HTTPS URL")
    if "\\" in url or any(ch.isspace() or ord(ch) < 0x20 or ord(ch) == 0x7F for ch in url):
        raise RecoveryError("Registry URL contains whitespace, backslashes or control characters")
    try:
        parts = urlsplit(url)
        hostname = parts.hostname
        _ = parts.port
    except ValueError as error:
        raise RecoveryError("Malformed registry URL") from error
    if parts.scheme != "https" or not parts.netloc or not hostname:
        raise RecoveryError(f"Refusing non-HTTPS URL {redact_url(url)}")
    if parts.username is not None or parts.password is not None:
        raise RecoveryError(f"Refusing URL with embedded credentials: {redact_url(url)}")
    lower_host = hostname.lower()
    if is_redirect and (lower_host == "github.com" or lower_host.endswith(".github.com")):
        segments = [seg.lower() for seg in parts.path.split("/") if seg]
        if any(seg in ("login", "session") for seg in segments):
            raise RecoveryError(
                f"Registry redirected to authentication page {redact_url(url)}"
            )
    return parts


def build_auth_header(
    registry: str, env: Mapping[str, str]
) -> tuple[str | None, tuple[str, ...]]:
    if registry not in REGISTRIES:
        raise RecoveryError(f"Unsupported package registry: {registry!r}")
    raw_key = env.get("KEY", "")
    if registry == "nuget":
        return None, (raw_key,) if raw_key else ()
    actor = env.get("GITHUB_ACTOR", "")
    if (
        not actor
        or ":" in actor
        or any(ch.isspace() or ord(ch) < 0x20 or ord(ch) == 0x7F for ch in actor)
    ):
        raise RecoveryError("GITHUB_ACTOR must be a valid non-empty GitHub username")
    if (
        not raw_key
        or raw_key != raw_key.strip()
        or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in raw_key)
    ):
        raise RecoveryError("KEY must be a non-empty token without control characters")
    encoded = base64.b64encode(f"{actor}:{raw_key}".encode("utf-8")).decode("ascii")
    header = f"Basic {encoded}"
    return header, (raw_key, encoded, header)


def should_send_auth(registry: str, parts: SplitResult) -> bool:
    config = REGISTRIES[registry]
    auth_host = config["auth_host"]
    auth_prefix = config["auth_path_prefix"]
    if auth_host is None or auth_prefix is None:
        return False
    segments = parts.path.split("/")
    if any(seg in (".", "..") or "%2e" in seg.lower() for seg in segments):
        return False
    return (
        parts.scheme == "https"
        and (parts.hostname or "").lower() == auth_host
        and parts.port in (None, 443)
        and parts.path.startswith(auth_prefix)
    )


def build_https_opener(
    ssl_context: ssl.SSLContext | None = None,
) -> urllib.request.OpenerDirector:
    """Create an HTTPS-only opener with automatic redirect handling disabled."""
    context = ssl_context if ssl_context is not None else ssl.create_default_context()
    opener = urllib.request.OpenerDirector()
    opener.add_handler(urllib.request.ProxyHandler())
    opener.add_handler(urllib.request.UnknownHandler())
    opener.add_handler(urllib.request.HTTPSHandler(context=context))
    opener.add_handler(urllib.request.HTTPDefaultErrorHandler())
    opener.add_handler(urllib.request.HTTPErrorProcessor())
    return opener


def _header_values(headers: object, name: str) -> list[str]:
    if headers is None:
        return []
    get_all = getattr(headers, "get_all", None)
    if callable(get_all):
        values = get_all(name)
        return list(values) if values else []
    if isinstance(headers, Mapping):
        lower = name.lower()
        return [str(v) for k, v in headers.items() if str(k).lower() == lower]
    return []


def _check_response_headers(headers: object, url: str) -> None:
    for raw_type in _header_values(headers, "Content-Type"):
        media_type = raw_type.split(";", 1)[0].strip().lower()
        if media_type in HTML_CONTENT_TYPES:
            raise RecoveryError(f"Unexpected HTML response from {redact_url(url)}")
    for raw_encoding in _header_values(headers, "Content-Encoding"):
        encoding = raw_encoding.strip().lower()
        if encoding not in ("", "identity"):
            raise RecoveryError(
                f"Unexpected Content-Encoding {encoding!r} from {redact_url(url)}"
            )


def _parse_content_length(headers: object, url: str, max_bytes: int) -> int | None:
    values = [v.strip() for v in _header_values(headers, "Content-Length")]
    if not values:
        return None
    if len(set(values)) != 1 or DIGITS_RE.fullmatch(values[0]) is None:
        raise RecoveryError(f"Invalid Content-Length header from {redact_url(url)}")
    length = int(values[0])
    if length > max_bytes:
        raise RecoveryError(
            f"Response from {redact_url(url)} exceeds {max_bytes} byte limit"
        )
    return length


def _read_bounded(stream: io.BufferedIOBase, max_bytes: int, url: str) -> bytes:
    chunks: list[bytes] = []
    total = 0
    while True:
        chunk = stream.read(64 * 1024)
        if not chunk:
            break
        total += len(chunk)
        if total > max_bytes:
            raise RecoveryError(
                f"Response body from {redact_url(url)} exceeds {max_bytes} byte limit"
            )
        chunks.append(chunk)
    return b"".join(chunks)


def fetch_url(
    url: str,
    *,
    registry: str,
    auth_header: str | None,
    accept: str,
    max_bytes: int,
    allow_not_found: bool,
    max_redirects: int,
    opener: urllib.request.OpenerDirector,
    timeout: float = TIMEOUT_SECONDS,
) -> bytes | None:
    """Fetch an HTTPS resource hop-by-hop without leaking credentials across redirects."""
    visited: set[str] = set()
    current_url = url
    for hop in range(max_redirects + 1):
        parts = validate_https_url(current_url, is_redirect=(hop > 0))
        if current_url in visited:
            raise RecoveryError(f"Redirect loop detected at {redact_url(current_url)}")
        visited.add(current_url)

        request = urllib.request.Request(current_url, method="GET")
        request.add_unredirected_header("Accept", accept)
        request.add_unredirected_header("User-Agent", "servicebus-lite-package-recovery/1.0")
        if auth_header is not None and should_send_auth(registry, parts):
            request.add_unredirected_header("Authorization", auth_header)

        try:
            with opener.open(request, timeout=timeout) as response:
                status = getattr(response, "status", None)
                if status is None:
                    status = response.getcode()
                if status != 200:
                    raise RecoveryError(
                        f"Unexpected HTTP {status} from {redact_url(current_url)}"
                    )
                headers = getattr(response, "headers", None)
                if headers is None and hasattr(response, "info"):
                    headers = response.info()
                _check_response_headers(headers, current_url)
                expected_len = _parse_content_length(headers, current_url, max_bytes)
                data = _read_bounded(response, max_bytes, current_url)
                if expected_len is not None and len(data) != expected_len:
                    raise RecoveryError(
                        f"Truncated response from {redact_url(current_url)} "
                        f"(expected {expected_len} bytes, got {len(data)})"
                    )
                return data
        except HTTPError as error:
            try:
                code = error.code
                err_headers = error.headers
            finally:
                try:
                    error.close()
                except OSError:
                    pass
            if code in REDIRECT_CODES:
                if hop >= max_redirects:
                    raise RecoveryError(
                        f"Unexpected or excessive redirect (HTTP {code}) from {redact_url(current_url)}"
                    ) from None
                locations = _header_values(err_headers, "Location")
                if len(locations) != 1:
                    raise RecoveryError(
                        f"Ambiguous redirect (HTTP {code}) without a single Location header from {redact_url(current_url)}"
                    ) from None
                raw_location = locations[0]
                if (
                    not raw_location
                    or raw_location != raw_location.strip()
                    or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in raw_location)
                ):
                    raise RecoveryError(
                        f"Invalid redirect Location header from {redact_url(current_url)}"
                    ) from None
                next_url = urljoin(current_url, raw_location)
                validate_https_url(next_url, is_redirect=True)
                current_url = next_url
                continue
            if code == 404 and allow_not_found and hop == 0:
                return None
            if code == 404 and hop > 0:
                raise RecoveryError(
                    f"Ambiguous HTTP 404 after redirect to {redact_url(current_url)}"
                ) from None
            raise RecoveryError(
                f"HTTP {code} from {redact_url(current_url)}"
            ) from None
        except RecoveryError:
            raise
        except (
            URLError,
            TimeoutError,
            ssl.SSLError,
            http.client.HTTPException,
            OSError,
        ) as error:
            reason = getattr(error, "reason", error)
            raise RecoveryError(
                f"Request failed for {redact_url(current_url)}: {type(reason).__name__}"
            ) from error
    raise RecoveryError(f"Too many redirects from {redact_url(url)}")


def _read_zip_entries(data: bytes, label: str) -> dict[str, tuple[bool, bytes]]:
    if not data:
        raise RecoveryError(f"{label} is empty")
    if not data.startswith(b"PK\x03\x04"):
        raise RecoveryError(f"{label} does not start with a ZIP local file header")
    try:
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            infos = archive.infolist()
            if not infos:
                raise RecoveryError(f"{label} contains no ZIP entries")
            entries: dict[str, tuple[bool, bytes]] = {}
            for info in infos:
                if info.filename in entries:
                    raise RecoveryError(
                        f"{label} contains duplicate ZIP entry {info.filename!r}"
                    )
                payload = b"" if info.is_dir() else archive.read(info)
                entries[info.filename] = (info.is_dir(), payload)
            return entries
    except RecoveryError:
        raise
    except (
        zipfile.BadZipFile,
        zipfile.LargeZipFile,
        RuntimeError,
        zlib.error,
        EOFError,
        ValueError,
        OSError,
    ) as error:
        raise RecoveryError(f"{label} is not a valid NuGet ZIP archive: {error}") from error


def read_local_package(path: Path) -> tuple[bytes, dict[str, tuple[bool, bytes]]]:
    try:
        info = os.lstat(path)
    except OSError as error:
        raise RecoveryError(f"Cannot access local package {path.name}: {error}") from error
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode) or info.st_size <= 0:
        raise RecoveryError(
            f"Local package must be a non-empty regular non-symlink file: {path.name}"
        )
    try:
        data = path.read_bytes()
    except OSError as error:
        raise RecoveryError(f"Cannot read local package {path.name}: {error}") from error
    entries = _read_zip_entries(data, f"Local package {path.name}")
    if SIGNATURE_ENTRY in entries:
        raise RecoveryError(
            f"Local package {path.name} unexpectedly contains {SIGNATURE_ENTRY}"
        )
    return data, entries


def compare_package_bytes(
    registry: str,
    package_id: str,
    version: str,
    local_bytes: bytes,
    local_entries: dict[str, tuple[bool, bytes]],
    remote_bytes: bytes,
) -> None:
    if registry == "github-packages":
        if remote_bytes != local_bytes:
            raise RecoveryError(
                f"Existing GitHub Packages bytes for {package_id} {version} differ from local package"
            )
        return
    if registry != "nuget":
        raise RecoveryError(f"Unsupported package registry: {registry!r}")

    remote_entries = _read_zip_entries(
        remote_bytes, f"Remote NuGet package {package_id} {version}"
    )
    signature = remote_entries.pop(SIGNATURE_ENTRY, None)
    if signature is not None:
        is_dir, sig_bytes = signature
        if is_dir or not sig_bytes:
            raise RecoveryError(
                f"Remote NuGet package {package_id} {version} has invalid {SIGNATURE_ENTRY}"
            )
    if set(remote_entries) != set(local_entries):
        raise RecoveryError(
            f"Existing NuGet package {package_id} {version} entry set differs from local package"
        )
    for name, expected in local_entries.items():
        if remote_entries[name] != expected:
            raise RecoveryError(
                f"Existing NuGet package {package_id} {version} differs in entry {name!r}"
            )


def verify_service_index(
    registry: str,
    *,
    auth_header: str | None,
    opener: urllib.request.OpenerDirector,
    timeout: float = TIMEOUT_SECONDS,
) -> str:
    config = REGISTRIES[registry]
    index_url = config["service_index"]
    expected_base = config["package_base"]
    raw = fetch_url(
        index_url,
        registry=registry,
        auth_header=auth_header,
        accept="application/json, */*",
        max_bytes=MAX_JSON_BYTES,
        allow_not_found=False,
        max_redirects=0,
        opener=opener,
        timeout=timeout,
    )
    if raw is None:
        raise RecoveryError(f"Service index {redact_url(index_url)} was not found")
    try:
        doc = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise RecoveryError(
            f"Service index {redact_url(index_url)} returned invalid JSON"
        ) from error
    if not isinstance(doc, dict):
        raise RecoveryError(f"Service index {redact_url(index_url)} must be a JSON object")
    schema_version = doc.get("version")
    resources = doc.get("resources")
    if (
        not isinstance(schema_version, str)
        or not schema_version.startswith("3.")
        or not isinstance(resources, list)
        or not resources
        or not all(isinstance(item, dict) for item in resources)
    ):
        raise RecoveryError(
            f"Service index {redact_url(index_url)} is missing valid NuGet v3 resources"
        )
    bases: set[str] = set()
    for item in resources:
        if item.get("@type") != "PackageBaseAddress/3.0.0":
            continue
        raw_id = item.get("@id")
        if not isinstance(raw_id, str):
            raise RecoveryError(
                f"Service index {redact_url(index_url)} has non-string PackageBaseAddress @id"
            )
        validate_https_url(raw_id)
        bases.add(raw_id.rstrip("/"))
    if expected_base not in bases:
        raise RecoveryError(
            f"Service index {redact_url(index_url)} does not advertise expected PackageBaseAddress {expected_base}"
        )
    return expected_base


def _version_listed_in_index(
    package_base: str,
    lower_id: str,
    lower_version: str,
    *,
    registry: str,
    auth_header: str | None,
    opener: urllib.request.OpenerDirector,
    timeout: float = TIMEOUT_SECONDS,
) -> bool:
    versions_url = f"{package_base}/{lower_id}/index.json"
    raw = fetch_url(
        versions_url,
        registry=registry,
        auth_header=auth_header,
        accept="application/json, */*",
        max_bytes=MAX_JSON_BYTES,
        allow_not_found=True,
        max_redirects=MAX_REDIRECTS,
        opener=opener,
        timeout=timeout,
    )
    if raw is None:
        return False
    try:
        doc = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise RecoveryError(
            f"Package version index {redact_url(versions_url)} returned invalid JSON"
        ) from error
    if not isinstance(doc, dict):
        raise RecoveryError(
            f"Package version index {redact_url(versions_url)} must be a JSON object"
        )
    versions = doc.get("versions")
    if not isinstance(versions, list) or any(
        not isinstance(item, str) or not item or item != item.strip()
        for item in versions
    ):
        raise RecoveryError(
            f"Package version index {redact_url(versions_url)} has invalid versions list"
        )
    return lower_version in {item.lower() for item in versions}


def check_package(
    registry: str,
    package_id: str,
    version: str,
    local_path: Path,
    *,
    package_base: str | None = None,
    auth_header: str | None = None,
    env: Mapping[str, str] | None = None,
    opener: urllib.request.OpenerDirector | None = None,
    timeout: float = TIMEOUT_SECONDS,
) -> bool:
    """Return True if remote matches local bytes, False on explicit absence, else raise RecoveryError."""
    if registry not in REGISTRIES:
        raise RecoveryError(f"Unsupported package registry: {registry!r}")
    if package_id not in PACKAGES:
        raise RecoveryError(f"Unsupported package ID: {package_id!r}")
    validate_version(version)
    local_bytes, local_entries = read_local_package(local_path)

    active_opener = opener if opener is not None else build_https_opener()
    if auth_header is None and env is not None:
        auth_header, _ = build_auth_header(registry, env)
    elif auth_header is None and registry == "github-packages":
        auth_header, _ = build_auth_header(registry, os.environ)

    base = (
        package_base
        if package_base is not None
        else verify_service_index(
            registry, auth_header=auth_header, opener=active_opener, timeout=timeout
        )
    )

    lower_id = package_id.lower()
    lower_version = version.lower()
    listed = _version_listed_in_index(
        base,
        lower_id,
        lower_version,
        registry=registry,
        auth_header=auth_header,
        opener=active_opener,
        timeout=timeout,
    )
    nupkg_url = f"{base}/{lower_id}/{lower_version}/{lower_id}.{lower_version}.nupkg"
    remote_bytes = fetch_url(
        nupkg_url,
        registry=registry,
        auth_header=auth_header,
        accept="*/*",
        max_bytes=MAX_PACKAGE_BYTES,
        allow_not_found=True,
        max_redirects=MAX_REDIRECTS,
        opener=active_opener,
        timeout=timeout,
    )
    if remote_bytes is None:
        if listed:
            raise RecoveryError(
                f"Ambiguous state for {package_id} {version}: listed in version index "
                f"but {redact_url(nupkg_url)} returned 404"
            )
        return False

    compare_package_bytes(
        registry, package_id, version, local_bytes, local_entries, remote_bytes
    )
    return True


def plan_recovery(
    registry: str,
    version: str,
    assets_dir: Path,
    *,
    env: Mapping[str, str] | None = None,
    opener: urllib.request.OpenerDirector | None = None,
    timeout: float = TIMEOUT_SECONDS,
) -> list[tuple[str, str]]:
    """Inspect all packages upfront and return ('skip'|'push', package_id) pairs."""
    if registry not in REGISTRIES:
        raise RecoveryError(f"Unsupported package registry: {registry!r}")
    validate_version(version)
    active_env = env if env is not None else os.environ
    auth_header, _ = build_auth_header(registry, active_env)

    try:
        dir_info = os.lstat(assets_dir)
    except OSError as error:
        raise RecoveryError(f"Cannot access assets directory: {error}") from error
    if stat.S_ISLNK(dir_info.st_mode) or not stat.S_ISDIR(dir_info.st_mode):
        raise RecoveryError("Assets path must be a non-symlink directory")

    local_packages: dict[str, tuple[bytes, dict[str, tuple[bool, bytes]]]] = {}
    for package_id in PACKAGES:
        local_path = assets_dir / f"{package_id}.{version}.nupkg"
        local_packages[package_id] = read_local_package(local_path)

    active_opener = opener if opener is not None else build_https_opener()
    package_base = verify_service_index(
        registry, auth_header=auth_header, opener=active_opener, timeout=timeout
    )

    decisions: list[tuple[str, str]] = []
    lower_version = version.lower()
    for package_id in PACKAGES:
        lower_id = package_id.lower()
        listed = _version_listed_in_index(
            package_base,
            lower_id,
            lower_version,
            registry=registry,
            auth_header=auth_header,
            opener=active_opener,
            timeout=timeout,
        )
        nupkg_url = (
            f"{package_base}/{lower_id}/{lower_version}/{lower_id}.{lower_version}.nupkg"
        )
        remote_bytes = fetch_url(
            nupkg_url,
            registry=registry,
            auth_header=auth_header,
            accept="*/*",
            max_bytes=MAX_PACKAGE_BYTES,
            allow_not_found=True,
            max_redirects=MAX_REDIRECTS,
            opener=active_opener,
            timeout=timeout,
        )
        if remote_bytes is None:
            if listed:
                raise RecoveryError(
                    f"Ambiguous state for {package_id} {version}: listed in version index "
                    f"but {redact_url(nupkg_url)} returned 404"
                )
            decisions.append(("push", package_id))
            continue

        local_bytes, local_entries = local_packages[package_id]
        compare_package_bytes(
            registry, package_id, version, local_bytes, local_entries, remote_bytes
        )
        decisions.append(("skip", package_id))
    return decisions


def main(argv: list[str] | None = None, *, env: Mapping[str, str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("registry")
    parser.add_argument("version")
    parser.add_argument("assets_dir", type=Path)
    args = parser.parse_args(argv)
    active_env = env if env is not None else os.environ

    secrets: tuple[str, ...] = ()
    raw_key = active_env.get("KEY", "")
    actor = active_env.get("GITHUB_ACTOR", "")
    if raw_key:
        encoded = base64.b64encode(f"{actor}:{raw_key}".encode("utf-8")).decode("ascii")
        secrets = (raw_key, encoded, f"Basic {encoded}")

    try:
        decisions = plan_recovery(
            args.registry, args.version, args.assets_dir, env=active_env
        )
    except RecoveryError as error:
        print(f"error: {sanitize_message(str(error), secrets)}", file=sys.stderr)
        return 1
    except Exception as error:  # pragma: no cover - defensive fail-closed guard
        print(
            f"error: unexpected recovery failure ({type(error).__name__}): "
            f"{sanitize_message(str(error), secrets)}",
            file=sys.stderr,
        )
        return 1

    for action, package_id in decisions:
        print(f"{action} {package_id}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
