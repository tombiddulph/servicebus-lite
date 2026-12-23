#!/usr/bin/env python3
"""Tests for the external broker process driver (issue #52).

Standard library only; no network beyond loopback, no real broker. The
fixtures/foundation_host.py synthetic host emulates the ``--foundation-smoke``
contract so the driver is verified before the native executable exists.

Run: python3 -m unittest discover -s tests/native -t . -p 'test_*.py'
"""

import json
import os
import subprocess
import sys
import tempfile
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import driver  # noqa: E402

FIXTURE = os.path.join(HERE, "fixtures", "foundation_host.py")
DRIVER = os.path.join(HERE, "driver.py")


def make_context(mode: str = "ok", **kwargs) -> driver.FoundationProcess:
    extra = dict(kwargs.pop("extra_env", None) or {})
    extra.setdefault("FAKE_HOST_MODE", mode)
    return driver.FoundationProcess(FIXTURE, extra_env=extra, **kwargs)


class UnitTests(unittest.TestCase):
    def test_redaction_masks_synthetic_credentials(self):
        text = driver.redact(
            "Endpoint=sb://localhost;SharedAccessKey=topsecretvalue; "
            "password: hunter2 token=abc")
        self.assertNotIn("topsecretvalue", text)
        self.assertNotIn("hunter2", text)
        self.assertNotIn("abc", text)
        self.assertIn("SharedAccessKey=***", text)

    def test_child_env_is_sanitized_and_complete(self):
        os.environ["SERVICEBUSLITE_UI_ENABLED"] = "true"
        try:
            env = driver.build_child_env(5300, 5672, "/tmp/x/broker.db",
                                         {"EXTRA_FLAG": "on"})
        finally:
            del os.environ["SERVICEBUSLITE_UI_ENABLED"]
        self.assertNotIn("SERVICEBUSLITE_UI_ENABLED", env)
        self.assertEqual(env["SERVICEBUSLITE_ADMIN_PORT"], "5300")
        self.assertEqual(env["SERVICEBUSLITE_AMQP_PORT"], "5672")
        self.assertEqual(env["SERVICEBUSLITE_METADATA_PATH"], "/tmp/x/broker.db")
        self.assertEqual(env["EXTRA_FLAG"], "on")

    def test_ports_are_fresh_and_distinct(self):
        allocator = driver.PortAllocator()
        ports = {allocator.acquire() for _ in range(3)}
        self.assertEqual(len(ports), 3)
        self.assertTrue(all(1 <= port <= 65535 for port in ports))

    def test_invalid_port_guard_rejects_usable_values(self):
        driver._validate_invalid_port_value("99999")  # out of range: fine
        with self.assertRaises(driver.DriverError):
            driver._validate_invalid_port_value("5672")


class ContextTests(unittest.TestCase):
    def test_failed_client_probe_cleans_up_process_and_database(self):
        def fail_probe(broker):
            self.assertTrue(broker.alive())
            raise RuntimeError("client probe failed")

        context = make_context(on_ready=fail_probe)
        with self.assertRaisesRegex(RuntimeError, "client probe failed"):
            with context:
                self.fail("probe should have failed")
        self.assertFalse(context.alive())
        self.assertFalse(os.path.exists(os.path.dirname(context.metadata_path)))
        with self.assertRaisesRegex(driver.DriverError, "fresh process"):
            with context:
                self.fail("context cannot be reused")

    def test_readiness_shutdown_and_teardown(self):
        context = make_context(ready_timeout=10, shutdown_timeout=5)
        with context:
            payload = context.health()
            self.assertEqual(payload["status"], "foundation")
            self.assertNotEqual(context.admin_port, context.amqp_port)
            self.assertTrue(os.path.isfile(context.metadata_path))
            workdir = os.path.dirname(context.metadata_path)
            self.assertTrue(os.path.isdir(workdir))
        self.assertIsNotNone(context.result)
        self.assertEqual(context.result.exit_code, 0)
        self.assertFalse(context.result.killed)
        self.assertFalse(context.alive())
        self.assertFalse(os.path.exists(workdir))  # disposable dir removed
        self.assertIn("foundation host ready", context.result.stdout)
        self.assertNotIn("synthetic-not-a-secret", context.result.stdout)

    def test_managed_baseline_mode_accepts_any_json_health(self):
        context = make_context(health_status=None, ready_timeout=10)
        with context:
            self.assertIsInstance(context.health(), dict)

    def test_child_never_sees_ambient_servicebuslite_env(self):
        dump_dir = tempfile.mkdtemp(prefix="sbl-dump-")
        dump = os.path.join(dump_dir, "env.json")
        os.environ["SERVICEBUSLITE_IDENTITY_PORT"] = "4444"
        try:
            context = make_context(ready_timeout=10,
                                   extra_env={"FIXTURE_ENV_DUMP": dump})
            with context:
                pass
            with open(dump, encoding="utf-8") as handle:
                seen = json.load(handle)
        finally:
            del os.environ["SERVICEBUSLITE_IDENTITY_PORT"]
            subprocess.run(["rm", "-rf", dump_dir], check=False)
        self.assertIn("SERVICEBUSLITE_ADMIN_PORT", seen)
        self.assertIn("FAKE_HOST_MODE", seen)  # explicit extras do pass
        self.assertNotIn("SERVICEBUSLITE_IDENTITY_PORT", seen)

    def test_crash_fails_fast_with_captured_logs(self):
        context = make_context("crash", ready_timeout=10)
        started = time.monotonic()
        with self.assertRaises(driver.DriverError) as caught:
            context.__enter__()
        self.assertLess(time.monotonic() - started, 10)
        self.assertIn("exited early", str(caught.exception))
        self.assertIn("codec initialization failure", str(caught.exception))
        self.assertEqual(context.result.exit_code, 3)
        self.assertFalse(os.path.isdir(os.path.dirname(context.metadata_path)))

    def test_silent_host_times_out_within_budget(self):
        context = make_context("silent", ready_timeout=1.0, shutdown_timeout=5)
        started = time.monotonic()
        with self.assertRaises(driver.DriverError) as caught:
            context.__enter__()
        elapsed = time.monotonic() - started
        self.assertIn("timed out", str(caught.exception))
        self.assertLess(elapsed, 8)
        self.assertFalse(context.alive())

    def test_hung_host_escalates_to_kill_and_reaps(self):
        context = make_context("hung", ready_timeout=10, shutdown_timeout=1.0)
        with context:
            pid = context.process.pid
            started = time.monotonic()
            with self.assertRaises(driver.DriverError):
                context.check_graceful_shutdown()
            self.assertLess(time.monotonic() - started, 10)
            self.assertTrue(context.result.killed)
            self.assertIsNotNone(context.process.poll())
        with self.assertRaises(OSError):
            os.kill(pid, 0)  # process group reaped


class CliTests(unittest.TestCase):
    def run_driver(self, *args: str, timeout: float = 90) -> subprocess.CompletedProcess:
        return subprocess.run(
            [sys.executable, DRIVER, *args],
            capture_output=True, text=True, timeout=timeout)

    def test_cli_contract_passes_and_writes_logs(self):
        with tempfile.TemporaryDirectory() as log_dir:
            result = self.run_driver("--foundation", FIXTURE,
                                     "--env", "FAKE_HOST_MODE=ok",
                                     "--timeout", "10",
                                     "--log-dir", log_dir)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("[PASS] health-readiness", result.stdout)
            self.assertIn("[PASS] graceful-sigterm", result.stdout)
            self.assertIn("[PASS] invalid-port-exit", result.stdout)
            self.assertIn("3/3 checks passed", result.stdout)
            files = sorted(os.listdir(log_dir))
            self.assertEqual(len(files), 3)

    def test_cli_fails_when_host_ignores_invalid_port(self):
        result = self.run_driver("--foundation", FIXTURE,
                                 "--env", "FAKE_HOST_MODE=lenient",
                                 "--timeout", "5",
                                 "--shutdown-timeout", "5",
                                 "--invalid-port-timeout", "3")
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("[PASS] health-readiness", result.stdout)
        self.assertIn("[FAIL] invalid-port-exit", result.stdout)

    def test_cli_fails_when_host_crashes(self):
        result = self.run_driver("--foundation", FIXTURE,
                                 "--env", "FAKE_HOST_MODE=crash",
                                 "--timeout", "5")
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("[FAIL] health-readiness", result.stdout)

    def test_cli_readiness_timeout_is_bounded(self):
        started = time.monotonic()
        result = self.run_driver("--foundation", FIXTURE,
                                 "--env", "FAKE_HOST_MODE=silent",
                                 "--timeout", "1", "--shutdown-timeout", "3",
                                 "--invalid-port-timeout", "3")
        self.assertLess(time.monotonic() - started, 40)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("[FAIL] health-readiness", result.stdout)

    def test_cli_rejects_missing_executable(self):
        result = self.run_driver("--foundation", "/nonexistent/ServiceBusLite.Native")
        self.assertEqual(result.returncode, 1)
        self.assertIn("not found", result.stderr)


if __name__ == "__main__":
    unittest.main()
