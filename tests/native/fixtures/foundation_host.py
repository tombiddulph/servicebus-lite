#!/usr/bin/env python3
"""Synthetic stand-in for the Native AOT ``--foundation-smoke`` host.

Used by test_driver.py so the driver itself is testable before and without
the real executable. Deliberately *not* a broker: it only emulates the
contract surface that issue #52 defines -- environment validation, a /health
route reporting ``status=foundation`` after SQLite/queue-style init, and
signal handling. No AMQP listener exists in any mode.

Mode comes from FAKE_HOST_MODE (passed through the driver's sanitized env):

  ok       validate config, initialize a SQLite store, serve 200
           {"status": "foundation"}, exit 0 on SIGTERM, exit 2 on bad config
  crash    log an init failure and exit 3 immediately
  silent   bind the admin port but answer 503 forever (readiness never comes)
  hung     like ok, but ignores SIGTERM (teardown escalation path)
  lenient  serves like ok, yet when the admin port is unparseable it hangs
           instead of failing -- the driver must flag this as a bad host

Test hooks: FIXTURE_ENV_DUMP, if set, receives a JSON list of the environment
variable names the child actually saw (proves env sanitization).
"""

import json
import os
import signal
import sqlite3
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MODE = os.environ.get("FAKE_HOST_MODE", "ok")


def fail(message: str, code: int = 2) -> None:
    print(f"foundation-smoke: error: {message}", flush=True)
    sys.exit(code)


def read_port(name: str) -> int:
    raw = os.environ.get(name, "")
    try:
        port = int(raw)
    except ValueError:
        fail(f"{name} must be an integer, got {raw!r}")
    if not 1 <= port <= 65535:
        fail(f"{name} out of range: {port}")
    return port


def init_store(path: str) -> None:
    """Minimal stand-in for queue/SQLite/codec initialization."""
    directory = os.path.dirname(path)
    if not os.path.isdir(directory):
        fail(f"metadata directory does not exist: {directory}")
    connection = sqlite3.connect(path)
    try:
        connection.execute("CREATE TABLE IF NOT EXISTS queues (name TEXT PRIMARY KEY)")
        connection.execute("INSERT OR REPLACE INTO queues VALUES ('synthetic-fixture')")
        connection.commit()
    finally:
        connection.close()


class HealthHandler(BaseHTTPRequestHandler):
    status = "200"
    body = {"status": "foundation", "ready": True, "transport": "synthetic-fixture"}

    def do_GET(self) -> None:  # noqa: N802 (http.server API)
        if self.path != "/health":
            self.send_response(404)
            self.end_headers()
            return
        code = int(self.status)
        payload = json.dumps(self.body if code == 200 else {"status": "starting"}).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, *args) -> None:  # keep captured logs bounded
        pass


_stop = threading.Event()


def serve(port: int, status: str = "200") -> None:
    HealthHandler.status = status
    server = ThreadingHTTPServer(("127.0.0.1", port), HealthHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()


def dump_env() -> None:
    path = os.environ.get("FIXTURE_ENV_DUMP")
    if path:
        with open(path, "w", encoding="utf-8") as handle:
            json.dump(sorted(os.environ), handle)


def main() -> None:
    signal.signal(signal.SIGTERM,
                  signal.SIG_IGN if MODE == "hung"
                  else lambda *_: _stop.set())

    if MODE == "crash":
        dump_env()
        fail("simulated codec initialization failure", code=3)

    dump_env()
    try:
        admin_port = read_port("SERVICEBUSLITE_ADMIN_PORT")
        amqp_port = read_port("SERVICEBUSLITE_AMQP_PORT")
    except SystemExit:
        if MODE == "lenient":
            # A host that ignores configuration errors: stays up, binds nothing.
            print("lenient: accepting any port and hanging", flush=True)
            _stop.wait()
            return
        raise

    if admin_port == amqp_port:
        fail("admin and amqp ports must differ")

    if MODE == "silent":
        serve(admin_port, status="503")
        print(f"silent host listening on {admin_port}", flush=True)
    else:
        init_store(os.environ["SERVICEBUSLITE_METADATA_PATH"])
        serve(admin_port)
        # Synthetic credential to exercise the driver's log redaction.
        print(f"foundation host ready on 127.0.0.1:{admin_port}; "
              "connection string includes SharedAccessKey=synthetic-not-a-secret;",
              flush=True)

    _stop.wait()


if __name__ == "__main__":
    main()
