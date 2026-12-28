import base64
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import os
from pathlib import Path
import shutil
import ssl
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch
from urllib.error import HTTPError, URLError
import warnings
import zipfile

import package_recovery as recovery


VERSION = "1.0.0-preview.1"
ACTOR = "owner"
KEY = "ghs_secret_recovery_token_12345"
BASIC_AUTH = "Basic " + base64.b64encode(f"{ACTOR}:{KEY}".encode("utf-8")).decode("ascii")


def make_nupkg(
    package_id: str,
    version: str = VERSION,
    *,
    payload: bytes = b"approved-binary",
    signed: bool = False,
    signature_bytes: bytes = b"nuget-repository-signature",
    extra_entries: tuple[tuple[str, bytes], ...] = (),
    reverse_order: bool = False,
    compress_type: int = zipfile.ZIP_DEFLATED,
) -> bytes:
    entries: list[tuple[str, bytes]] = [
        (f"{package_id}.nuspec", f"<package><id>{package_id}</id><version>{version}</version></package>".encode("utf-8")),
        (f"lib/net11.0/{package_id}.dll", payload),
        ("README.md", b"# Service Bus Lite\n"),
        *extra_entries,
    ]
    if reverse_order:
        entries.reverse()
    if signed:
        entries.append((".signature.p7s", signature_bytes))
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w", compression=compress_type) as archive:
        for name, content in entries:
            archive.writestr(name, content)
    return stream.getvalue()


def make_duplicate_entry_zip(package_id: str) -> bytes:
    stream = io.BytesIO()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", UserWarning)
        with zipfile.ZipFile(stream, "w") as archive:
            archive.writestr(f"{package_id}.nuspec", b"<package/>")
            archive.writestr(f"lib/net11.0/{package_id}.dll", b"approved-binary")
            archive.writestr(f"lib/net11.0/{package_id}.dll", b"shadowed-binary")
    return stream.getvalue()


def nuget_service_index(base_url: str = "https://api.nuget.org/v3-flatcontainer/") -> bytes:
    return json.dumps({
        "version": "3.0.0",
        "resources": [
            {"@id": base_url, "@type": "PackageBaseAddress/3.0.0"},
            {"@id": "https://www.nuget.org/api/v2/package", "@type": "PackagePublish/2.0.0"},
        ],
    }).encode("utf-8")


def github_service_index(base_url: str = "https://nuget.pkg.github.com/tombiddulph/download") -> bytes:
    return json.dumps({
        "version": "3.0.0-beta.1",
        "resources": [
            {"@id": base_url, "@type": "PackageBaseAddress/3.0.0"},
            {"@id": "https://nuget.pkg.github.com/tombiddulph", "@type": "PackagePublish/2.0.0"},
        ],
    }).encode("utf-8")


class _FakeResponse:
    def __init__(self, status: int, body: bytes, headers: dict[str, str] | None = None):
        self.status = status
        self._stream = io.BytesIO(body)
        self.headers = dict(headers or {})

    def getcode(self) -> int:
        return self.status

    def info(self) -> dict[str, str]:
        return self.headers

    def read(self, size: int = -1) -> bytes:
        return self._stream.read(size)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self._stream.close()
        return False


class _MultiHeaderDict(dict):
    """Headers container supporting duplicate headers like HTTPMessage.get_all."""

    def __init__(self, pairs: list[tuple[str, str]]):
        super().__init__()
        self._pairs = list(pairs)
        for k, v in pairs:
            self[k] = v

    def get_all(self, name: str):
        lower = name.lower()
        values = [v for k, v in self._pairs if k.lower() == lower]
        return values or None


class _FakeOpener:
    """In-memory opener recording exact per-hop headers without network traffic."""

    def __init__(self, handler):
        self._handler = handler
        self.requests: list[tuple[str, dict[str, str]]] = []

    def open(self, request, timeout=None):
        headers = {k.lower(): v for k, v in request.header_items()}
        self.requests.append((request.full_url, headers))
        result = self._handler(request.full_url, headers)
        if isinstance(result, Exception):
            raise result
        status, body, resp_headers = result
        if isinstance(resp_headers, list):
            header_obj = _MultiHeaderDict(resp_headers)
        else:
            header_obj = dict(resp_headers or {})
        if 200 <= status < 300:
            return _FakeResponse(status, body, header_obj)
        raise HTTPError(request.full_url, status, f"HTTP {status}", header_obj, io.BytesIO(body))


class PackageRecoveryUnitTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.assets = self.root / "assets"
        self.assets.mkdir()
        self.local_bytes: dict[str, bytes] = {}
        for package_id in recovery.PACKAGES:
            raw = make_nupkg(package_id, payload=f"payload-{package_id}".encode("utf-8"))
            self.local_bytes[package_id] = raw
            (self.assets / f"{package_id}.{VERSION}.nupkg").write_bytes(raw)

    def test_nuget_allows_repository_signature_and_never_sends_key(self):
        signed_first = make_nupkg(
            "ServiceBusLite",
            payload=b"payload-ServiceBusLite",
            signed=True,
            reverse_order=True,
            compress_type=zipfile.ZIP_STORED,
        )
        unsigned_second = self.local_bytes["ServiceBusLite.Aspire.Hosting"]

        def handler(url: str, headers: dict[str, str]):
            self.assertNotIn("authorization", headers)
            for value in headers.values():
                self.assertNotIn(KEY, value)
            if url == "https://api.nuget.org/v3/index.json":
                return 200, nuget_service_index(), {"Content-Type": "application/json"}
            if url == "https://api.nuget.org/v3-flatcontainer/servicebuslite/index.json":
                return 200, json.dumps({"versions": [VERSION]}).encode(), {"Content-Type": "application/json"}
            if url.endswith("/servicebuslite.1.0.0-preview.1.nupkg"):
                return 200, signed_first, {"Content-Type": "application/octet-stream"}
            if url == "https://api.nuget.org/v3-flatcontainer/servicebuslite.aspire.hosting/index.json":
                return 200, json.dumps({"versions": [VERSION]}).encode(), {"Content-Type": "application/json"}
            if url.endswith("/servicebuslite.aspire.hosting.1.0.0-preview.1.nupkg"):
                return 200, unsigned_second, {"Content-Type": "application/octet-stream"}
            if url == "https://api.nuget.org/v3-flatcontainer/servicebuslite.testing/index.json":
                return 200, json.dumps({"versions": ["0.1.0-preview.2"]}).encode(), {"Content-Type": "application/json"}
            if url.endswith("/servicebuslite.testing.1.0.0-preview.1.nupkg"):
                return 404, b"BlobNotFound", {"Content-Type": "application/xml"}
            if "/servicebuslite.mcp/" in url or "/servicebuslite.testcontainers/" in url:
                return 404, b"Not Found", {"Content-Type": "application/json"}
            raise AssertionError(f"Unexpected URL: {url}")

        opener = _FakeOpener(handler)
        decisions = recovery.plan_recovery(
            "nuget", VERSION, self.assets, env={"KEY": KEY}, opener=opener
        )
        self.assertEqual(decisions, [
            ("skip", "ServiceBusLite"),
            ("skip", "ServiceBusLite.Aspire.Hosting"),
            ("push", "ServiceBusLite.Testing"),
            ("push", "ServiceBusLite.Mcp"),
            ("push", "ServiceBusLite.Testcontainers"),
        ])

    def test_nuget_rejects_any_non_signature_entry_difference_or_invalid_zip(self):
        local_bytes, local_entries = recovery.read_local_package(
            self.assets / f"ServiceBusLite.{VERSION}.nupkg"
        )
        bad_cases = (
            ("changed-dll", make_nupkg("ServiceBusLite", payload=b"tampered", signed=True)),
            ("extra-entry", make_nupkg("ServiceBusLite", payload=b"payload-ServiceBusLite",
                                       signed=True, extra_entries=(("extra.txt", b"unexpected"),))),
            ("empty-signature", make_nupkg("ServiceBusLite", payload=b"payload-ServiceBusLite",
                                           signed=True, signature_bytes=b"")),
            ("duplicate-entry", make_duplicate_entry_zip("ServiceBusLite")),
            ("sfx-prefix", b"SFX!" + make_nupkg("ServiceBusLite", payload=b"payload-ServiceBusLite")),
            ("not-a-zip", b"not a zip file"),
            ("empty-body", b""),
        )
        for label, remote_bytes in bad_cases:
            with self.subTest(case=label), self.assertRaises(recovery.RecoveryError):
                recovery.compare_package_bytes(
                    "nuget", "ServiceBusLite", VERSION, local_bytes, local_entries, remote_bytes
                )

        # Missing an expected entry also fails closed.
        missing_stream = io.BytesIO()
        with zipfile.ZipFile(missing_stream, "w") as archive:
            archive.writestr("ServiceBusLite.nuspec", b"<package/>")
            archive.writestr(".signature.p7s", b"sig")
        with self.assertRaises(recovery.RecoveryError):
            recovery.compare_package_bytes(
                "nuget", "ServiceBusLite", VERSION, local_bytes, local_entries, missing_stream.getvalue()
            )

        # Directory .signature.p7s/ is rejected.
        dir_sig_stream = io.BytesIO()
        with zipfile.ZipFile(io.BytesIO(local_bytes)) as src, zipfile.ZipFile(dir_sig_stream, "w") as dst:
            for info in src.infolist():
                dst.writestr(info.filename, src.read(info))
            dir_info = zipfile.ZipInfo(".signature.p7s/")
            dst.writestr(dir_info, b"")
        with self.assertRaises(recovery.RecoveryError):
            recovery.compare_package_bytes(
                "nuget", "ServiceBusLite", VERSION, local_bytes, local_entries, dir_sig_stream.getvalue()
            )

    def test_github_packages_requires_exact_bytes_and_strips_auth_across_redirects(self):
        blob_url = "https://objects.githubusercontent.com/github-production-release-asset/pkg.nupkg?sig=presigned-secret-999"

        def handler(url: str, headers: dict[str, str]):
            if url.startswith("https://nuget.pkg.github.com/tombiddulph/"):
                self.assertEqual(headers.get("authorization"), BASIC_AUTH)
            else:
                self.assertNotIn("authorization", headers)

            if url == "https://nuget.pkg.github.com/tombiddulph/index.json":
                return 200, github_service_index(), {"Content-Type": "application/json"}
            if url == "https://nuget.pkg.github.com/tombiddulph/download/servicebuslite/index.json":
                return 200, json.dumps({"versions": [VERSION]}).encode(), {"Content-Type": "application/json"}
            if url == "https://nuget.pkg.github.com/tombiddulph/download/servicebuslite/1.0.0-preview.1/servicebuslite.1.0.0-preview.1.nupkg":
                return 302, b"", {"Location": blob_url}
            if url == blob_url:
                return 200, self.local_bytes["ServiceBusLite"], {
                    "Content-Type": "application/octet-stream",
                    "Content-Length": str(len(self.local_bytes["ServiceBusLite"])),
                }
            if url.endswith("/index.json"):
                return 404, b"Not Found", {"Content-Type": "application/json"}
            if url.endswith(".nupkg"):
                return 404, b"Not Found", {"Content-Type": "application/json"}
            raise AssertionError(f"Unexpected URL: {url}")

        opener = _FakeOpener(handler)
        decisions = recovery.plan_recovery(
            "github-packages",
            VERSION,
            self.assets,
            env={"GITHUB_ACTOR": ACTOR, "KEY": KEY},
            opener=opener,
        )
        self.assertEqual(decisions, [
            ("skip", "ServiceBusLite"),
            ("push", "ServiceBusLite.Aspire.Hosting"),
            ("push", "ServiceBusLite.Testing"),
            ("push", "ServiceBusLite.Mcp"),
            ("push", "ServiceBusLite.Testcontainers"),
        ])
        blob_requests = [hdrs for url, hdrs in opener.requests if url == blob_url]
        self.assertEqual(len(blob_requests), 1)
        self.assertNotIn("authorization", blob_requests[0])

    def test_github_packages_rejects_signed_or_recompressed_zip_with_same_entries(self):
        local_bytes, local_entries = recovery.read_local_package(
            self.assets / f"ServiceBusLite.{VERSION}.nupkg"
        )
        recompressed = make_nupkg(
            "ServiceBusLite",
            payload=b"payload-ServiceBusLite",
            compress_type=zipfile.ZIP_STORED,
        )
        signed = make_nupkg(
            "ServiceBusLite",
            payload=b"payload-ServiceBusLite",
            signed=True,
        )
        self.assertNotEqual(recompressed, local_bytes)
        for candidate in (recompressed, signed, local_bytes + b"\x00"):
            with self.assertRaises(recovery.RecoveryError):
                recovery.compare_package_bytes(
                    "github-packages", "ServiceBusLite", VERSION, local_bytes, local_entries, candidate
                )

    def test_redirect_security_prevents_token_leakage_across_namespaces_ports_schemes_and_logins(self):
        # Cross-namespace, dot-segment traversal, and non-443 port redirects never receive Authorization.
        for redirect_target in (
            "https://nuget.pkg.github.com/other-owner/download/pkg.nupkg",
            "https://nuget.pkg.github.com/tombiddulph/../other-owner/pkg.nupkg",
            "https://nuget.pkg.github.com/tombiddulph/%2e%2e/other-owner/pkg.nupkg",
            "https://nuget.pkg.github.com:8443/tombiddulph/download/pkg.nupkg",
        ):
            seen_headers: dict[str, dict[str, str]] = {}

            def handler(url: str, headers: dict[str, str]):
                seen_headers[url] = headers
                if url == "https://nuget.pkg.github.com/tombiddulph/download/servicebuslite/1.0.0-preview.1/servicebuslite.1.0.0-preview.1.nupkg":
                    return 302, b"", {"Location": redirect_target}
                if url == redirect_target:
                    return 200, b"ok", {"Content-Type": "application/octet-stream"}
                raise AssertionError(url)

            opener = _FakeOpener(handler)
            data = recovery.fetch_url(
                "https://nuget.pkg.github.com/tombiddulph/download/servicebuslite/1.0.0-preview.1/servicebuslite.1.0.0-preview.1.nupkg",
                registry="github-packages",
                auth_header=BASIC_AUTH,
                accept="application/octet-stream",
                max_bytes=1024,
                allow_not_found=True,
                max_redirects=2,
                opener=opener,
            )
            self.assertEqual(data, b"ok")
            self.assertNotIn("authorization", seen_headers[redirect_target])

        # Unsafe redirects fail closed before issuing the redirected request.
        for bad_target in (
            "http://objects.githubusercontent.com/downgrade.nupkg",
            "http://nuget.pkg.github.com/tombiddulph/downgrade.nupkg",
            "https://user:pass@objects.githubusercontent.com/cred.nupkg",
            "https://github.com/login?return_to=%2Ftombiddulph",
            "https://github.com/session",
            "ftp://objects.githubusercontent.com/pkg.nupkg",
            "",
            "https://objects.githubusercontent.com/bad\r\nHeader: injected",
        ):
            with self.subTest(bad_target=bad_target):
                opener = _FakeOpener(lambda url, headers, loc=bad_target: (302, b"", {"Location": loc}))
                with self.assertRaises(recovery.RecoveryError):
                    recovery.fetch_url(
                        "https://nuget.pkg.github.com/tombiddulph/download/servicebuslite/1.0.0-preview.1/servicebuslite.1.0.0-preview.1.nupkg",
                        registry="github-packages",
                        auth_header=BASIC_AUTH,
                        accept="application/octet-stream",
                        max_bytes=1024,
                        allow_not_found=True,
                        max_redirects=3,
                        opener=opener,
                    )
                self.assertEqual(len(opener.requests), 1)

    def test_ambiguous_responses_and_post_redirect_404_fail_closed(self):
        pkg_path = self.assets / f"ServiceBusLite.{VERSION}.nupkg"

        # 404 after a 302 redirect is ambiguous and must NOT be treated as explicit absence.
        def redirect_then_404(url: str, headers: dict[str, str]):
            if url == "https://nuget.pkg.github.com/tombiddulph/index.json":
                return 200, github_service_index(), {"Content-Type": "application/json"}
            if url.endswith("/servicebuslite/index.json"):
                return 404, b"Not Found", {}
            if url.endswith(".nupkg"):
                return 302, b"", {"Location": "https://objects.githubusercontent.com/missing-blob?sig=secret-query"}
            return 404, b"Blob missing", {}

        with self.assertRaisesRegex(recovery.RecoveryError, "404 after redirect") as ctx:
            recovery.check_package(
                "github-packages",
                "ServiceBusLite",
                VERSION,
                pkg_path,
                env={"GITHUB_ACTOR": ACTOR, "KEY": KEY},
                opener=_FakeOpener(redirect_then_404),
            )
        self.assertNotIn("secret-query", str(ctx.exception))
        self.assertNotIn(KEY, str(ctx.exception))

        # Listed in version index while .nupkg returns 404 fails closed.
        def index_lists_version_but_nupkg_404(url: str, headers: dict[str, str]):
            if url == "https://api.nuget.org/v3/index.json":
                return 200, nuget_service_index(), {"Content-Type": "application/json"}
            if url.endswith("/servicebuslite/index.json"):
                return 200, json.dumps({"versions": [VERSION]}).encode(), {"Content-Type": "application/json"}
            return 404, b"Not Found", {}

        with self.assertRaisesRegex(recovery.RecoveryError, "Ambiguous state"):
            recovery.check_package(
                "nuget", "ServiceBusLite", VERSION, pkg_path,
                opener=_FakeOpener(index_lists_version_but_nupkg_404),
            )

        # Non-404 errors, non-200 2xx, HTML responses, bad Content-Encoding, truncated bodies, and network errors fail closed.
        failure_responses = (
            (401, b"Unauthorized", {"Content-Type": "application/json"}),
            (403, b"Forbidden", {"Content-Type": "application/json"}),
            (429, b"Too Many Requests", {"Content-Type": "text/plain"}),
            (500, b"Internal Server Error", {"Content-Type": "text/plain"}),
            (502, b"Bad Gateway", {"Content-Type": "text/plain"}),
            (204, b"", {}),
            (206, self.local_bytes["ServiceBusLite"][:10], {"Content-Type": "application/octet-stream"}),
            (200, b"<html>captive portal</html>", {"Content-Type": "text/html; charset=utf-8"}),
            (200, self.local_bytes["ServiceBusLite"], {"Content-Encoding": "gzip"}),
            (200, self.local_bytes["ServiceBusLite"][:-5], {
                "Content-Type": "application/octet-stream",
                "Content-Length": str(len(self.local_bytes["ServiceBusLite"])),
            }),
            (302, b"", [("Location", "https://objects.githubusercontent.com/a"),
                        ("Location", "https://objects.githubusercontent.com/b")]),
            URLError("temporary DNS failure"),
            TimeoutError("socket timed out"),
        )
        for bad in failure_responses:
            with self.subTest(bad=repr(bad)):
                def make_handler(resp):
                    def _h(url: str, headers: dict[str, str]):
                        if url == "https://api.nuget.org/v3/index.json":
                            return 200, nuget_service_index(), {"Content-Type": "application/json"}
                        if url.endswith("/servicebuslite/index.json"):
                            return 404, b"", {}
                        return resp
                    return _h

                with self.assertRaises(recovery.RecoveryError):
                    recovery.check_package(
                        "nuget", "ServiceBusLite", VERSION, pkg_path,
                        opener=_FakeOpener(make_handler(bad)),
                    )

    def test_service_index_validation_enforces_fixed_package_base_and_no_redirects(self):
        bad_indexes = (
            (302, b"", {"Location": "https://api.nuget.org/v3/index2.json"}),
            (404, b"Not Found", {}),
            (200, b"not-json", {"Content-Type": "application/json"}),
            (200, json.dumps({"version": "2.0.0", "resources": []}).encode(), {"Content-Type": "application/json"}),
            (200, json.dumps({
                "version": "3.0.0",
                "resources": [{"@id": "https://evil.example/v3-flatcontainer/", "@type": "PackageBaseAddress/3.0.0"}],
            }).encode(), {"Content-Type": "application/json"}),
            (200, json.dumps({
                "version": "3.0.0",
                "resources": [{"@id": "http://api.nuget.org/v3-flatcontainer/", "@type": "PackageBaseAddress/3.0.0"}],
            }).encode(), {"Content-Type": "application/json"}),
        )
        for response in bad_indexes:
            with self.subTest(response=response[:2]):
                opener = _FakeOpener(lambda url, headers, r=response: r)
                with self.assertRaises(recovery.RecoveryError):
                    recovery.verify_service_index("nuget", auth_header=None, opener=opener)

    def test_cli_error_output_redacts_tokens_basic_auth_and_query_secrets(self):
        stderr = io.StringIO()
        with patch.object(
            recovery,
            "plan_recovery",
            side_effect=recovery.RecoveryError(
                f"Failed at https://objects.githubusercontent.com/blob.nupkg?sig=sas_secret_777 "
                f"using {KEY} and {BASIC_AUTH}"
            ),
        ), patch("sys.stderr", stderr):
            rc = recovery.main(
                ["github-packages", VERSION, str(self.assets)],
                env={"GITHUB_ACTOR": ACTOR, "KEY": KEY},
            )
        self.assertEqual(rc, 1)
        err_text = stderr.getvalue()
        self.assertNotIn(KEY, err_text)
        self.assertNotIn(BASIC_AUTH, err_text)
        self.assertNotIn("sas_secret_777", err_text)
        self.assertIn("https://objects.githubusercontent.com/blob.nupkg", err_text)

    def test_local_input_and_credential_guards_fail_closed_before_network(self):
        never_called = _FakeOpener(lambda url, headers: (_ for _ in ()).throw(AssertionError("network called")))

        for bad_registry in ("unknown", "ghcr", ""):
            with self.assertRaises(recovery.RecoveryError):
                recovery.plan_recovery(bad_registry, VERSION, self.assets, opener=never_called)

        for bad_version in ("", "1.0", "01.0.0", "1.0.0+build", "../1.0.0", "1.0.0 ", "--help"):
            with self.assertRaises(recovery.RecoveryError):
                recovery.plan_recovery("nuget", bad_version, self.assets, opener=never_called)

        for bad_env in (
            {"GITHUB_ACTOR": "", "KEY": KEY},
            {"GITHUB_ACTOR": "bad:actor", "KEY": KEY},
            {"GITHUB_ACTOR": "bad actor", "KEY": KEY},
            {"GITHUB_ACTOR": ACTOR, "KEY": ""},
            {"GITHUB_ACTOR": ACTOR, "KEY": "bad\nkey"},
        ):
            with self.assertRaises(recovery.RecoveryError):
                recovery.plan_recovery("github-packages", VERSION, self.assets, env=bad_env, opener=never_called)

        # Symlinked local package is rejected.
        target = self.root / "outside.nupkg"
        target.write_bytes(self.local_bytes["ServiceBusLite"])
        pkg_file = self.assets / f"ServiceBusLite.{VERSION}.nupkg"
        pkg_file.unlink()
        pkg_file.symlink_to(target)
        with self.assertRaises(recovery.RecoveryError):
            recovery.plan_recovery("nuget", VERSION, self.assets, opener=never_called)

        # Symlinked assets directory is rejected.
        pkg_file.unlink()
        pkg_file.write_bytes(self.local_bytes["ServiceBusLite"])
        assets_link = self.root / "assets-link"
        assets_link.symlink_to(self.assets)
        with self.assertRaises(recovery.RecoveryError):
            recovery.plan_recovery("nuget", VERSION, assets_link, opener=never_called)

    @unittest.skipUnless(shutil.which("openssl"), "openssl is required for loopback TLS certificate generation")
    def test_real_https_opener_follows_cross_origin_redirect_without_leaking_auth(self):
        cert = self.root / "cert.pem"
        key = self.root / "key.pem"
        subprocess.run(
            [
                "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                "-keyout", str(key), "-out", str(cert), "-days", "1",
                "-subj", "/CN=localhost",
                "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1",
            ],
            check=True,
            capture_output=True,
        )

        server_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        server_ctx.load_cert_chain(certfile=str(cert), keyfile=str(key))
        client_ctx = ssl.create_default_context(cafile=str(cert))

        blob_bytes = self.local_bytes["ServiceBusLite"]
        primary_headers: list[dict[str, str]] = []
        blob_headers: list[dict[str, str]] = []

        class BlobHandler(BaseHTTPRequestHandler):
            def do_GET(self):
                blob_headers.append({k.lower(): v for k, v in self.headers.items()})
                self.send_response(200)
                self.send_header("Content-Type", "application/octet-stream")
                self.send_header("Content-Length", str(len(blob_bytes)))
                self.end_headers()
                self.wfile.write(blob_bytes)

            def log_message(self, format, *args):
                return

        blob_server = ThreadingHTTPServer(("127.0.0.1", 0), BlobHandler)
        blob_server.socket = server_ctx.wrap_socket(blob_server.socket, server_side=True)
        self.addCleanup(blob_server.server_close)
        blob_thread = threading.Thread(target=blob_server.serve_forever, daemon=True)
        blob_thread.start()
        self.addCleanup(blob_server.shutdown)
        blob_port = blob_server.server_address[1]

        class PrimaryHandler(BaseHTTPRequestHandler):
            def do_GET(self):
                primary_headers.append({k.lower(): v for k, v in self.headers.items()})
                self.send_response(302)
                # Redirect from localhost (primary) to 127.0.0.1 (different hostname) over real TLS.
                self.send_header("Location", f"https://127.0.0.1:{blob_port}/blob.nupkg?sig=secret")
                self.end_headers()

            def log_message(self, format, *args):
                return

        primary_server = ThreadingHTTPServer(("127.0.0.1", 0), PrimaryHandler)
        primary_server.socket = server_ctx.wrap_socket(primary_server.socket, server_side=True)
        self.addCleanup(primary_server.server_close)
        primary_thread = threading.Thread(target=primary_server.serve_forever, daemon=True)
        primary_thread.start()
        self.addCleanup(primary_server.shutdown)
        primary_port = primary_server.server_address[1]

        patched_registry = {
            "service_index": f"https://localhost:{primary_port}/tombiddulph/index.json",
            "package_base": f"https://localhost:{primary_port}/tombiddulph/download",
            "auth_host": "localhost",
            "auth_path_prefix": "/tombiddulph/",
        }
        opener = recovery.build_https_opener(ssl_context=client_ctx)
        with patch.dict(recovery.REGISTRIES, {"github-packages": patched_registry}), patch.object(
            recovery,
            "should_send_auth",
            side_effect=lambda reg, parts: (
                reg == "github-packages"
                and parts.scheme == "https"
                and parts.hostname == "localhost"
                and parts.port == primary_port
                and parts.path.startswith("/tombiddulph/")
            ),
        ):
            fetched = recovery.fetch_url(
                f"https://localhost:{primary_port}/tombiddulph/download/servicebuslite/{VERSION}/servicebuslite.{VERSION}.nupkg",
                registry="github-packages",
                auth_header=BASIC_AUTH,
                accept="application/octet-stream",
                max_bytes=recovery.MAX_PACKAGE_BYTES,
                allow_not_found=True,
                max_redirects=2,
                opener=opener,
            )

        self.assertEqual(fetched, blob_bytes)
        self.assertEqual(len(primary_headers), 1)
        self.assertEqual(primary_headers[0].get("authorization"), BASIC_AUTH)
        self.assertEqual(len(blob_headers), 1)
        self.assertNotIn("authorization", blob_headers[0])


class PushPackagesRecoveryShellTests(unittest.TestCase):
    """End-to-end tests of push_packages.sh + package_recovery.py with loopback HTTPS routing."""

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.assets = self.root / "assets"
        self.assets.mkdir()
        self.bin_dir = self.root / "bin"
        self.bin_dir.mkdir()
        self.site_dir = self.root / "site"
        self.site_dir.mkdir()

        self.local_bytes: dict[str, bytes] = {}
        for package_id in recovery.PACKAGES:
            raw = make_nupkg(package_id, payload=f"binary-{package_id}".encode("utf-8"))
            self.local_bytes[package_id] = raw
            (self.assets / f"{package_id}.{VERSION}.nupkg").write_bytes(raw)

        dotnet = self.bin_dir / "dotnet"
        dotnet.write_text(
            "#!/bin/sh\n"
            'echo "$@" >> calls\n'
            'if [ "$5" = github ]; then\n'
            '    [ "$NuGetPackageSourceCredentials_github" = "Username=owner;Password=ghs_secret_recovery_token_12345" ] || exit 2\n'
            "fi\n"
            '[ "$3" != "$FAIL_ON" ] || exit 42\n'
        )
        dotnet.chmod(0o700)

        python_shim = self.bin_dir / "python3"
        python_shim.write_text(f'#!/bin/sh\nexec "{sys.executable}" "$@"\n')
        python_shim.chmod(0o700)

        (self.site_dir / "sitecustomize.py").write_text(
            "import http.client\n"
            "import os\n"
            "import socket\n"
            "_PORT = int(os.environ['SBL_TEST_MOCK_PORT'])\n"
            "class _LoopbackHTTPSConnection(http.client.HTTPConnection):\n"
            "    def __init__(self, host, port=None, *, timeout=socket._GLOBAL_DEFAULT_TIMEOUT,\n"
            "                 source_address=None, blocksize=8192, context=None, **kwargs):\n"
            "        self._orig_host = host\n"
            "        self._orig_port = port or 443\n"
            "        super().__init__('127.0.0.1', _PORT, timeout=timeout,\n"
            "                         source_address=source_address, blocksize=blocksize)\n"
            "    def putrequest(self, method, url, *args, **kwargs):\n"
            "        super().putrequest(method, url, *args, **kwargs)\n"
            "        self.putheader('X-Test-Target', f'{self._orig_host}:{self._orig_port}')\n"
            "http.client.HTTPSConnection = _LoopbackHTTPSConnection\n"
        )

        self.routes: dict[tuple[str, str], tuple[int, bytes, dict[str, str]]] = {}
        self.recorded_requests: list[tuple[str, str, dict[str, str]]] = []
        outer = self

        class MockRegistryHandler(BaseHTTPRequestHandler):
            def do_GET(self):
                target = self.headers.get("X-Test-Target", "")
                req_headers = {k.lower(): v for k, v in self.headers.items()}
                outer.recorded_requests.append((target, self.path, req_headers))
                status, body, resp_headers = outer.routes.get(
                    (target, self.path),
                    (404, b"Not Found", {"Content-Type": "text/plain"}),
                )
                self.send_response(status)
                for k, v in resp_headers.items():
                    self.send_header(k, v)
                if "Content-Length" not in resp_headers:
                    self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format, *args):
                return

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), MockRegistryHandler)
        self.addCleanup(self.server.server_close)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.addCleanup(self.server.shutdown)
        self.port = self.server.server_address[1]

    def run_push(
        self,
        registry: str,
        *,
        recovery_env: str | None = "true",
        fail_on: str = "",
        extra_args: tuple[str, ...] = (),
        custom_python_body: str | None = None,
    ) -> subprocess.CompletedProcess[str]:
        if custom_python_body is not None:
            python_shim = self.bin_dir / "python3"
            python_shim.write_text("#!/bin/sh\n" + custom_python_body + "\n")
            python_shim.chmod(0o700)
        env = {
            "PATH": str(self.bin_dir),
            "PYTHONPATH": str(self.site_dir),
            "SBL_TEST_MOCK_PORT": str(self.port),
            "RUNNER_TEMP": str(self.root),
            "KEY": KEY,
            "VERSION": VERSION,
            "GITHUB_ACTOR": ACTOR,
            "FAIL_ON": fail_on,
        }
        if recovery_env is not None:
            env["RECOVERY"] = recovery_env
        return subprocess.run(
            ["/bin/bash", str(Path(__file__).with_name("push_packages.sh")), registry, *extra_args],
            env=env,
            capture_output=True,
            text=True,
        )

    def pushed_calls(self) -> list[str]:
        calls = self.root / "calls"
        return calls.read_text().splitlines() if calls.exists() else []

    def test_fresh_default_modes_do_not_query_registries_and_push_all_five(self):
        for recovery_value in (None, "", "false"):
            with self.subTest(recovery=recovery_value):
                self.recorded_requests.clear()
                result = self.run_push("nuget", recovery_env=recovery_value)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(self.recorded_requests, [])
                self.assertEqual(self.pushed_calls(), [
                    f"nuget push assets/{pkg}.{VERSION}.nupkg --source https://api.nuget.org/v3/index.json --api-key {KEY} --no-symbols"
                    for pkg in recovery.PACKAGES
                ])
                (self.root / "calls").unlink()

    def test_invalid_recovery_flag_or_extra_args_fail_closed_without_pushing(self):
        for bad_flag in ("1", "yes", "TRUE", "False", "recover", " true"):
            with self.subTest(flag=bad_flag):
                result = self.run_push("nuget", recovery_env=bad_flag)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(self.pushed_calls(), [])
                self.assertEqual(self.recorded_requests, [])

        result = self.run_push("nuget", recovery_env="false", extra_args=("extra",))
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(self.pushed_calls(), [])

    def test_nuget_recovery_skips_signed_existing_and_pushes_only_absent(self):
        self.routes[("api.nuget.org:443", "/v3/index.json")] = (
            200, nuget_service_index(), {"Content-Type": "application/json"}
        )
        # Package 1: present and repository-signed by NuGet.org.
        self.routes[("api.nuget.org:443", "/v3-flatcontainer/servicebuslite/index.json")] = (
            200, json.dumps({"versions": [VERSION]}).encode(), {"Content-Type": "application/json"}
        )
        self.routes[("api.nuget.org:443", f"/v3-flatcontainer/servicebuslite/{VERSION}/servicebuslite.{VERSION}.nupkg")] = (
            200,
            make_nupkg("ServiceBusLite", payload=b"binary-ServiceBusLite", signed=True),
            {"Content-Type": "application/octet-stream"},
        )
        # Package 2: explicitly absent (prior version exists, target version 404).
        self.routes[("api.nuget.org:443", "/v3-flatcontainer/servicebuslite.aspire.hosting/index.json")] = (
            200, json.dumps({"versions": ["0.1.0-preview.1"]}).encode(), {"Content-Type": "application/json"}
        )
        # Package 3: present unsigned.
        self.routes[("api.nuget.org:443", "/v3-flatcontainer/servicebuslite.testing/index.json")] = (
            200, json.dumps({"versions": [VERSION]}).encode(), {"Content-Type": "application/json"}
        )
        self.routes[("api.nuget.org:443", f"/v3-flatcontainer/servicebuslite.testing/{VERSION}/servicebuslite.testing.{VERSION}.nupkg")] = (
            200, self.local_bytes["ServiceBusLite.Testing"], {"Content-Type": "application/octet-stream"}
        )
        self.routes[("api.nuget.org:443", f"/v3-flatcontainer/servicebuslite.mcp/{VERSION}/servicebuslite.mcp.{VERSION}.nupkg")] = (
            200, self.local_bytes["ServiceBusLite.Mcp"], {"Content-Type": "application/octet-stream"}
        )

        result = self.run_push("nuget", recovery_env="true")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.pushed_calls(), [
            f"nuget push assets/ServiceBusLite.Aspire.Hosting.{VERSION}.nupkg "
            f"--source https://api.nuget.org/v3/index.json --api-key {KEY} --no-symbols",
            f"nuget push assets/ServiceBusLite.Testcontainers.{VERSION}.nupkg "
            f"--source https://api.nuget.org/v3/index.json --api-key {KEY} --no-symbols"
        ])
        self.assertIn("Skipping ServiceBusLite ", result.stdout)
        self.assertIn("Skipping ServiceBusLite.Testing ", result.stdout)
        self.assertIn("Skipping ServiceBusLite.Mcp ", result.stdout)
        for _, _, hdrs in self.recorded_requests:
            self.assertNotIn("authorization", hdrs)

    def test_github_packages_recovery_handles_redirect_and_all_present_skips_all_pushes(self):
        self.routes[("nuget.pkg.github.com:443", "/tombiddulph/index.json")] = (
            200, github_service_index(), {"Content-Type": "application/json"}
        )
        for package_id in recovery.PACKAGES:
            lower = package_id.lower()
            self.routes[("nuget.pkg.github.com:443", f"/tombiddulph/download/{lower}/index.json")] = (
                200, json.dumps({"versions": [VERSION]}).encode(), {"Content-Type": "application/json"}
            )
            self.routes[("nuget.pkg.github.com:443", f"/tombiddulph/download/{lower}/{VERSION}/{lower}.{VERSION}.nupkg")] = (
                302,
                b"",
                {"Location": f"https://objects.githubusercontent.com/blobs/{lower}.nupkg?sig=secret-{lower}"},
            )
            self.routes[("objects.githubusercontent.com:443", f"/blobs/{lower}.nupkg?sig=secret-{lower}")] = (
                200, self.local_bytes[package_id], {"Content-Type": "application/octet-stream"}
            )

        result = self.run_push("github-packages", recovery_env="true")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.pushed_calls(), [])
        for target, _, hdrs in self.recorded_requests:
            if target == "nuget.pkg.github.com:443":
                self.assertEqual(hdrs.get("authorization"), BASIC_AUTH)
            else:
                self.assertEqual(target, "objects.githubusercontent.com:443")
                self.assertNotIn("authorization", hdrs)

    def test_upfront_verification_blocks_earlier_package_push_when_later_package_mismatches_or_errors(self):
        self.routes[("nuget.pkg.github.com:443", "/tombiddulph/index.json")] = (
            200, github_service_index(), {"Content-Type": "application/json"}
        )
        # Package 1 is absent, but Package 2 exists with different bytes.
        self.routes[("nuget.pkg.github.com:443", "/tombiddulph/download/servicebuslite.aspire.hosting/index.json")] = (
            200, json.dumps({"versions": [VERSION]}).encode(), {"Content-Type": "application/json"}
        )
        self.routes[(
            "nuget.pkg.github.com:443",
            f"/tombiddulph/download/servicebuslite.aspire.hosting/{VERSION}/servicebuslite.aspire.hosting.{VERSION}.nupkg",
        )] = (
            200,
            make_nupkg("ServiceBusLite.Aspire.Hosting", payload=b"different-bytes"),
            {"Content-Type": "application/octet-stream"},
        )

        result = self.run_push("github-packages", recovery_env="true")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(self.pushed_calls(), [])
        self.assertNotIn(KEY, result.stderr)
        self.assertNotIn(KEY, result.stdout)

        # Same guarantee when Package 3 returns an ambiguous HTTP 503.
        self.routes[(
            "nuget.pkg.github.com:443",
            f"/tombiddulph/download/servicebuslite.aspire.hosting/{VERSION}/servicebuslite.aspire.hosting.{VERSION}.nupkg",
        )] = (
            200,
            self.local_bytes["ServiceBusLite.Aspire.Hosting"],
            {"Content-Type": "application/octet-stream"},
        )
        self.routes[(
            "nuget.pkg.github.com:443",
            f"/tombiddulph/download/servicebuslite.testing/{VERSION}/servicebuslite.testing.{VERSION}.nupkg",
        )] = (
            503, b"Service Unavailable", {"Content-Type": "text/plain"}
        )

        result = self.run_push("github-packages", recovery_env="true")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(self.pushed_calls(), [])

        # Even an error in the fourth package blocks the earlier absent packages.
        self.routes[(
            "nuget.pkg.github.com:443",
            f"/tombiddulph/download/servicebuslite.testing/{VERSION}/servicebuslite.testing.{VERSION}.nupkg",
        )] = (404, b"Not Found", {"Content-Type": "application/json"})
        self.routes[(
            "nuget.pkg.github.com:443",
            f"/tombiddulph/download/servicebuslite.mcp/{VERSION}/servicebuslite.mcp.{VERSION}.nupkg",
        )] = (200, make_nupkg("ServiceBusLite.Mcp", payload=b"tampered"), {"Content-Type": "application/octet-stream"})
        result = self.run_push("github-packages", recovery_env="true")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(self.pushed_calls(), [])

    def test_recovery_stops_on_first_dotnet_push_failure(self):
        self.routes[("api.nuget.org:443", "/v3/index.json")] = (
            200, nuget_service_index(), {"Content-Type": "application/json"}
        )
        self.routes[("api.nuget.org:443", "/v3-flatcontainer/servicebuslite/index.json")] = (
            200, json.dumps({"versions": [VERSION]}).encode(), {"Content-Type": "application/json"}
        )
        self.routes[("api.nuget.org:443", f"/v3-flatcontainer/servicebuslite/{VERSION}/servicebuslite.{VERSION}.nupkg")] = (
            200, self.local_bytes["ServiceBusLite"], {"Content-Type": "application/octet-stream"}
        )
        result = self.run_push(
            "nuget",
            recovery_env="true",
            fail_on=f"assets/ServiceBusLite.Aspire.Hosting.{VERSION}.nupkg",
        )
        self.assertEqual(result.returncode, 42)
        self.assertEqual(len(self.pushed_calls()), 1)

    def test_shell_plan_parser_rejects_empty_partial_extra_or_reordered_helper_output(self):
        malformed_plans = (
            "",
            "skip ServiceBusLite\nskip ServiceBusLite.Aspire.Hosting",
            "skip ServiceBusLite\nskip ServiceBusLite.Aspire.Hosting\nskip ServiceBusLite.Testing",
            "skip ServiceBusLite\nskip ServiceBusLite.Aspire.Hosting\nskip ServiceBusLite.Testing\nskip ServiceBusLite.Mcp",
            "skip ServiceBusLite\nskip ServiceBusLite.Aspire.Hosting\nskip ServiceBusLite.Testing\nskip ServiceBusLite.Mcp\nskip ServiceBusLite.Testcontainers\nextra",
            "skip ServiceBusLite\nskip ServiceBusLite.Aspire.Hosting\nskip ServiceBusLite.Testing\nextra",
            "skip ServiceBusLite.Testing\nskip ServiceBusLite.Aspire.Hosting\nskip ServiceBusLite",
            "ignore ServiceBusLite\nskip ServiceBusLite.Aspire.Hosting\nskip ServiceBusLite.Testing",
        )
        for plan_text in malformed_plans:
            with self.subTest(plan=plan_text):
                result = self.run_push(
                    "nuget",
                    recovery_env="true",
                    custom_python_body=f"printf '%s\\n' '{plan_text}'",
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(self.pushed_calls(), [])


if __name__ == "__main__":
    unittest.main()
