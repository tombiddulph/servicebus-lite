#!/usr/bin/env python3
"""External broker process driver for the Native AOT migration (#52, epic #51).

Standard-library only. Two ways to use this module:

1. CI smoke gate (the contract from issue #52):

       python3 tests/native/driver.py --foundation /absolute/path/to/ServiceBusLite.Native

   Launches the native executable with ``--foundation-smoke`` and bounded
   environment, then verifies:

   * ``GET http://127.0.0.1:<admin>/health`` answers HTTP 200 with JSON
     ``{"status": "foundation", ...}`` after queue/SQLite/codec init;
   * SIGTERM produces a graceful exit code 0 within the shutdown budget;
   * an invalid port value makes the process exit non-zero.

   No AMQP readiness is expected yet -- the driver never connects to the
   AMQP port. The native listener slice lands in later work items (#53/#54);
   #65 extends this driver for qualification.

2. Reusable context for future external SDK probes and managed baselines:

       from driver import FoundationProcess
       with FoundationProcess(exe) as broker:
           health = broker.health()          # raises if not ready
           # connect SDK clients on 127.0.0.1 via broker.amqp_port / broker.admin_port ...
       # process terminated, temp metadata removed, logs captured

   Set ``health_status=None`` to accept any HTTP 200 JSON body from /health
   (the managed host currently returns ``{"ready": true}``).

Safety properties: fresh distinct loopback ports per run, disposable metadata
directory (deleted on teardown), sanitized child environment (host
SERVICEBUSLITE_* variables never leak in), bounded timeouts everywhere, and
capped/redacted log capture. Exit codes: 0 all checks passed, 1 a check
failed, 2 the driver itself was misused.
"""

from __future__ import annotations

import argparse
import contextlib
import errno
import http.client
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass, field
from typing import Callable, Iterable, Sequence

DEFAULT_READY_TIMEOUT = 30.0
DEFAULT_SHUTDOWN_TIMEOUT = 10.0
DEFAULT_INVALID_PORT_TIMEOUT = 10.0
POLL_INTERVAL = 0.05
HTTP_TIMEOUT = 1.0
LOG_CAP_BYTES = 64 * 1024
LOOPBACK = "127.0.0.1"

# Keep the child environment minimal: no inherited SERVICEBUSLITE_* or
# unrelated host state. Extend this allowlist deliberately, never by wildcard.
ENV_ALLOWLIST = ("PATH", "HOME", "LANG", "LC_ALL", "TMPDIR", "USER",
                 "LD_LIBRARY_PATH", "DYLD_LIBRARY_PATH")

_REDACTIONS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"(?i)(sharedaccesskey(?:name)?)\s*[=:]\s*[^&;\s\"']+"), r"\1=***"),
    (re.compile(r"(?i)\b(password|secret|token|authorization|api[-_]?key)\b\s*[=:]\s*[^&;\s\"']+"), r"\1=***"),
)


def redact(text: str) -> str:
    """Mask credential-looking substrings before logs are echoed or stored."""
    for pattern, repl in _REDACTIONS:
        text = pattern.sub(repl, text)
    return text


class DriverError(RuntimeError):
    """Any bounded driver failure (startup, readiness, teardown, misuse)."""


class CapturedStream:
    """Bounded tail of a child pipe, captured on a daemon reader thread."""

    def __init__(self, stream, cap: int = LOG_CAP_BYTES) -> None:
        self._stream = stream
        self._cap = cap
        self._chunks: list[bytes] = []
        self._total = 0
        self._dropped = 0
        self._lock = threading.Lock()
        self.truncated = False
        self._thread = threading.Thread(target=self._pump, daemon=True)
        self._thread.start()

    def _pump(self) -> None:
        try:
            while chunk := self._stream.read(4096):
                with self._lock:
                    self._chunks.append(chunk)
                    self._total += len(chunk)
        except (OSError, ValueError):
            pass  # pipe closed during teardown
        finally:
            with contextlib.suppress(OSError):
                self._stream.close()

    def join(self, timeout: float = 0.25) -> None:
        """Briefly wait for the reader so logs written before exit are complete."""
        self._thread.join(timeout)

    def get(self) -> str:
        with self._lock:
            data = b"".join(self._chunks)
        if len(data) > self._cap:
            self._dropped += len(data) - self._cap
            data = data[-self._cap:]
            self.truncated = True
        return redact(data.decode("utf-8", errors="replace"))


@dataclass
class ProcessResult:
    exit_code: int | None
    stdout: str
    stderr: str
    runtime: float
    killed: bool  # driver had to escalate past SIGTERM


class PortAllocator:
    """Hands out fresh, distinct loopback ports from OS-bound ephemeral
    sockets. Close-then-reuse has an inherent race; tests tolerate it by
    re-checking bindability and taking another port on collision."""

    def __init__(self) -> None:
        self._used: set[int] = set()

    def _try_one(self) -> int | None:
        with contextlib.closing(socket.socket(socket.AF_INET, socket.SOCK_STREAM)) as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                sock.bind((LOOPBACK, 0))
            except OSError:
                return None
            port = sock.getsockname()[1]
        if port in self._used:
            return None
        with contextlib.closing(socket.socket(socket.AF_INET, socket.SOCK_STREAM)) as probe:
            try:
                probe.bind((LOOPBACK, port))
            except OSError:
                return None
        self._used.add(port)
        return port

    def acquire(self, attempts: int = 50) -> int:
        for _ in range(attempts):
            port = self._try_one()
            if port is not None:
                return port
            time.sleep(0.01)
        raise DriverError("could not allocate a free loopback port")


def build_child_env(admin_port: int, amqp_port: int, metadata_path: str,
                    extra: dict[str, str] | None = None) -> dict[str, str]:
    """Compose the sanitized child environment. Parent SERVICEBUSLITE_*
    variables are never inherited; the three contract variables plus any
    explicitly passed extras are the only broker-visible additions."""
    env = {key: value for key, value in os.environ.items()
           if key in ENV_ALLOWLIST and not key.startswith("SERVICEBUSLITE_")}
    for key, value in (extra or {}).items():
        if "=" in key:
            raise DriverError(f"invalid environment key: {key!r}")
        env[key] = value
    env["SERVICEBUSLITE_ADMIN_PORT"] = str(admin_port)
    env["SERVICEBUSLITE_AMQP_PORT"] = str(amqp_port)
    env["SERVICEBUSLITE_METADATA_PATH"] = metadata_path
    return env


def _validate_invalid_port_value(value: str) -> None:
    """Guard against values that a lenient host might treat as 'ephemeral'."""
    stripped = value.strip()
    if stripped.isdigit() and 1 <= int(stripped) <= 65535:
        raise DriverError(f"{value!r} is a valid port; refusing it as an invalid-port fixture")


@dataclass
class FoundationProcess:
    """Context manager owning one external broker process and its sandbox.

    Usage::

        with FoundationProcess("/abs/ServiceBusLite.Native") as broker:
            ...

    On exit the process receives SIGTERM, is SIGKILLed after
    ``shutdown_timeout`` if it ignores it, and the disposable metadata
    directory is removed. ``result`` holds the outcome after exit.
    """

    executable: str
    args: Sequence[str] = ("--foundation-smoke",)
    health_status: str | None = "foundation"
    ready_timeout: float = DEFAULT_READY_TIMEOUT
    shutdown_timeout: float = DEFAULT_SHUTDOWN_TIMEOUT
    extra_env: dict[str, str] = field(default_factory=dict)
    on_ready: Callable[["FoundationProcess"], None] | None = None
    # populated during the context
    admin_port: int = 0
    amqp_port: int = 0
    metadata_path: str = ""
    process: subprocess.Popen | None = None
    started_at: float = 0.0
    result: ProcessResult | None = None
    _tmpdir: str = ""
    _stdout: CapturedStream | None = None
    _stderr: CapturedStream | None = None
    _killed: bool = False

    def __post_init__(self) -> None:
        exe = os.path.abspath(self.executable)
        if not os.path.isfile(exe):
            raise DriverError(f"foundation executable not found: {exe}")
        if not os.access(exe, os.X_OK):
            raise DriverError(f"not executable: {exe}")
        self.executable = exe

    # -- lifecycle ---------------------------------------------------------

    def __enter__(self) -> "FoundationProcess":
        if self.process is not None:
            raise DriverError("create a fresh process context for each launch")
        ports = PortAllocator()
        self.admin_port = ports.acquire()
        self.amqp_port = ports.acquire()
        self._tmpdir = tempfile.mkdtemp(prefix="servicebus-lite-native-")
        self.metadata_path = os.path.join(self._tmpdir, "broker.db")
        self.started_at = time.monotonic()
        try:
            env = build_child_env(self.admin_port, self.amqp_port, self.metadata_path,
                                  self.extra_env)
            popen = subprocess.Popen(
                [self.executable, *self.args], env=env,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                stdin=subprocess.DEVNULL, cwd=self._tmpdir,
                start_new_session=True,
            )
        except (OSError, ValueError, DriverError) as ex:
            self._cleanup_dir()
            raise DriverError(f"failed to launch {self.executable}: {ex}") from ex
        self.process = popen
        self._stdout = CapturedStream(popen.stdout)
        self._stderr = CapturedStream(popen.stderr)
        try:
            self.wait_ready()
            if self.on_ready is not None:
                self.on_ready(self)
        except BaseException:
            self._terminate()
            raise
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        if self.result is None:  # skip double-teardown when wait_ready failed
            self._terminate()
        return False

    def _terminate(self) -> None:
        proc = self.process
        if proc is None or proc.poll() is not None:
            self._finish_result(killed=False)
            return
        killed = False
        self._signal_group(proc, signal.SIGTERM)
        deadline = time.monotonic() + self.shutdown_timeout
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                break
            time.sleep(POLL_INTERVAL)
        else:
            killed = True
            self._killed = True
            self._signal_group(proc, signal.SIGKILL)
            with contextlib.suppress(subprocess.TimeoutExpired):
                proc.wait(timeout=self.shutdown_timeout)
        self._finish_result(killed=killed)

    @staticmethod
    def _signal_group(proc: subprocess.Popen, sig: int) -> None:
        with contextlib.suppress(OSError):
            os.killpg(os.getpgid(proc.pid), sig)

    def _finish_result(self, killed: bool) -> None:
        proc = self.process
        exit_code = proc.poll() if proc is not None else None
        for captured in (self._stdout, self._stderr):
            if captured is not None:
                captured.join()
        stdout = self._stdout.get() if self._stdout else ""
        stderr = self._stderr.get() if self._stderr else ""
        runtime = time.monotonic() - self.started_at
        self.result = ProcessResult(exit_code, stdout, stderr, runtime, killed)
        self._cleanup_dir()

    def _cleanup_dir(self) -> None:
        if self._tmpdir:
            shutil.rmtree(self._tmpdir, ignore_errors=True)
            self._tmpdir = ""

    # -- interaction -------------------------------------------------------

    def alive(self) -> bool:
        return self.process is not None and self.process.poll() is None

    def health(self, timeout: float = HTTP_TIMEOUT) -> dict:
        """One bounded GET /health; returns the decoded JSON dict.

        Raises DriverError on connection failure, timeout, non-200 status,
        or a JSON body whose ``status`` does not match ``health_status``
        (any JSON accepted when ``health_status`` is None)."""
        status, body = self._get("/health", timeout)
        if status != 200:
            raise DriverError(f"/health returned HTTP {status}: {body[:200]!r}")
        payload = self._parse_json(body)
        if self.health_status is not None:
            actual = payload.get("status")
            if actual != self.health_status:
                raise DriverError(
                    f"/health status={actual!r}, expected {self.health_status!r}")
        return payload

    def wait_ready(self) -> dict:
        """Poll /health until the contract response or the bounded timeout.

        Fails fast if the process exits before readiness; reports captured
        (redacted, capped) output with every error."""
        deadline = time.monotonic() + self.ready_timeout
        last_error = "no attempt made"
        while time.monotonic() < deadline:
            if not self.alive():
                raise DriverError(
                    f"process exited early (code {self._exit_code()}) before "
                    f"/health readiness\n{self.log_summary()}")
            try:
                return self.health()
            except DriverError as ex:
                last_error = str(ex)
            time.sleep(POLL_INTERVAL)
        raise DriverError(
            f"timed out after {self.ready_timeout:.1f}s waiting for /health "
            f"status={self.health_status!r}; last error: {last_error}\n{self.log_summary()}")

    def _exit_code(self) -> int | None:
        return self.process.poll() if self.process is not None else None

    def _get(self, path: str, timeout: float) -> tuple[int, str]:
        conn = http.client.HTTPConnection(LOOPBACK, self.admin_port, timeout=timeout)
        try:
            conn.request("GET", path)
            response = conn.getresponse()
            body = response.read(LOG_CAP_BYTES).decode("utf-8", errors="replace")
            return response.status, body
        except OSError as ex:
            if isinstance(ex, socket.timeout):
                raise DriverError(f"GET {path} timed out after {timeout:.1f}s") from ex
            if ex.errno in (errno.ECONNREFUSED, errno.ECONNRESET, errno.EPIPE):
                raise DriverError(f"GET {path}: connection refused (admin listener down?)") from ex
            raise DriverError(f"GET {path} failed: {ex}") from ex
        finally:
            conn.close()

    @staticmethod
    def _parse_json(body: str) -> dict:
        try:
            payload = json.loads(body)
        except ValueError as ex:
            raise DriverError(f"/health body is not JSON: {body[:200]!r}") from ex
        if not isinstance(payload, dict):
            raise DriverError(f"/health JSON is not an object: {body[:200]!r}")
        return payload

    def log_summary(self) -> str:
        parts = []
        for name, captured in (("stdout", self._stdout), ("stderr", self._stderr)):
            if captured is None:
                continue
            captured.join()
            text = captured.get().strip()
            if text:
                suffix = " [truncated]" if captured.truncated or captured._dropped else ""
                parts.append(f"--- {name}{suffix} ---\n{text}")
        return "\n".join(parts) if parts else "(no output captured)"

    # -- standalone checks used by the CLI ---------------------------------

    def check_graceful_shutdown(self) -> None:
        """SIGTERM must yield exit code 0 inside the shutdown budget."""
        if self.process is None:
            raise DriverError("process is not running")
        self._terminate()
        res = self.result
        assert res is not None
        if res.killed:
            raise DriverError(
                f"process ignored SIGTERM for {self.shutdown_timeout:.1f}s and was killed\n"
                f"{self.log_summary()}")
        if res.exit_code != 0:
            raise DriverError(
                f"graceful shutdown exited with code {res.exit_code}, expected 0\n"
                f"{self.log_summary()}")


def run_invalid_port_probe(executable: str, args: Sequence[str],
                           extra_env: dict[str, str] | None = None,
                           invalid_value: str = "99999",
                           timeout: float = DEFAULT_INVALID_PORT_TIMEOUT) -> ProcessResult:
    """Launch once with SERVICEBUSLITE_ADMIN_PORT=<invalid_value>, skip the
    readiness wait, and collect the bounded exit. Success means a non-zero
    exit code before the timeout."""
    _validate_invalid_port_value(invalid_value)
    ports = PortAllocator()
    amqp_port = ports.acquire()
    tmpdir = tempfile.mkdtemp(prefix="servicebus-lite-invalid-")
    metadata_path = os.path.join(tmpdir, "broker.db")
    started = time.monotonic()
    try:
        env = build_child_env(0, amqp_port, metadata_path, extra_env)
        env["SERVICEBUSLITE_ADMIN_PORT"] = invalid_value
        try:
            popen = subprocess.Popen(
                [executable, *args], env=env,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                stdin=subprocess.DEVNULL, cwd=tmpdir, start_new_session=True)
        except OSError as ex:
            raise DriverError(f"failed to launch {executable}: {ex}") from ex
        stdout = CapturedStream(popen.stdout)
        stderr = CapturedStream(popen.stderr)
        exit_code: int
        try:
            try:
                exit_code = popen.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                FoundationProcess._signal_group(popen, signal.SIGKILL)
                with contextlib.suppress(subprocess.TimeoutExpired):
                    popen.wait(timeout=timeout)
                raise DriverError(
                    f"process still running {timeout:.1f}s after "
                    f"SERVICEBUSLITE_ADMIN_PORT={invalid_value!r}; expected a non-zero exit")
        finally:
            stdout.join()
            stderr.join()
            stdout_tail, stderr_tail = stdout.get(), stderr.get()
        if exit_code < 0:
            raise DriverError(f"invalid configuration crashed the process (signal {-exit_code})")
        if exit_code == 0:
            raise DriverError(
                f"process exited 0 despite invalid admin port {invalid_value!r}\n"
                f"stdout: {stdout_tail[-400:]}")
        return ProcessResult(exit_code, stdout_tail, stderr_tail,
                             time.monotonic() - started, False)
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


@dataclass
class CheckReport:
    name: str
    passed: bool
    detail: str


def run_checks(executable: str, args: Sequence[str], extra_env: dict[str, str] | None,
               ready_timeout: float, shutdown_timeout: float,
               invalid_port_timeout: float, log_dir: str | None) -> list[CheckReport]:
    reports: list[CheckReport] = []
    broker = FoundationProcess(executable, args=args, extra_env=dict(extra_env or {}),
                               ready_timeout=ready_timeout,
                               shutdown_timeout=shutdown_timeout)
    try:
        broker.__enter__()  # launch + bounded readiness wait
    except DriverError as ex:
        reports.append(CheckReport("health-readiness", False, str(ex)))
    else:
        try:
            try:
                payload = broker.health()
                reports.append(CheckReport(
                    "health-readiness", True,
                    f"/health 200 JSON status={payload.get('status')!r}"))
            except DriverError as ex:
                reports.append(CheckReport("health-readiness", False, str(ex)))
            try:
                broker.check_graceful_shutdown()
            except DriverError as ex:
                reports.append(CheckReport("graceful-sigterm", False, str(ex)))
            else:
                res = broker.result
                assert res is not None
                reports.append(CheckReport(
                    "graceful-sigterm", True,
                    f"exit {res.exit_code} after {res.runtime:.2f}s"))
        finally:
            broker.__exit__(None, None, None)  # idempotent teardown

    # invalid admin port must fail fast with a non-zero exit
    try:
        res = run_invalid_port_probe(executable, args, extra_env,
                                     timeout=invalid_port_timeout)
    except DriverError as ex:
        reports.append(CheckReport("invalid-port-exit", False, str(ex)))
    else:
        reports.append(CheckReport("invalid-port-exit", True,
                                   f"exit {res.exit_code} after {res.runtime:.2f}s"))

    if log_dir:
        os.makedirs(log_dir, exist_ok=True)
        for report in reports:
            path = os.path.join(log_dir, f"foundation-{report.name}.log")
            with open(path, "w", encoding="utf-8") as handle:
                handle.write(report.detail + "\n")
    return reports


def main(argv: Iterable[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="driver.py",
        description="External Native AOT broker process driver (issue #52). "
                    "No AMQP readiness is expected yet.")
    parser.add_argument("--foundation", required=True, metavar="EXE",
                        help="absolute path to the ServiceBusLite.Native executable")
    parser.add_argument("--timeout", type=float, default=DEFAULT_READY_TIMEOUT,
                        help=f"readiness budget in seconds (default {DEFAULT_READY_TIMEOUT:g})")
    parser.add_argument("--shutdown-timeout", type=float, default=DEFAULT_SHUTDOWN_TIMEOUT,
                        help=f"SIGTERM grace before SIGKILL (default {DEFAULT_SHUTDOWN_TIMEOUT:g})")
    parser.add_argument("--invalid-port-timeout", type=float,
                        default=DEFAULT_INVALID_PORT_TIMEOUT,
                        help=f"budget for the invalid-port probe (default "
                             f"{DEFAULT_INVALID_PORT_TIMEOUT:g})")
    parser.add_argument("--env", action="append", default=[], metavar="KEY=VALUE",
                        help="extra sanitized variable for the child (repeatable)")
    parser.add_argument("--log-dir", metavar="DIR",
                        help="also write capped, redacted per-check details here")
    options = parser.parse_args(list(argv) if argv is not None else None)

    extra_env: dict[str, str] = {}
    for item in options.env:
        key, sep, value = item.partition("=")
        if not sep or not key:
            print(f"driver: bad --env {item!r}, expected KEY=VALUE", file=sys.stderr)
            return 2
        extra_env[key] = value

    try:
        reports = run_checks(options.foundation, ("--foundation-smoke",), extra_env,
                             options.timeout, options.shutdown_timeout,
                             options.invalid_port_timeout, options.log_dir)
    except DriverError as ex:
        print(f"driver: {ex}", file=sys.stderr)
        return 1

    failed = 0
    for report in reports:
        marker = "PASS" if report.passed else "FAIL"
        if not report.passed:
            failed += 1
        print(f"[{marker}] {report.name}: {report.detail}")
    print(f"driver: {len(reports) - failed}/{len(reports)} checks passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
