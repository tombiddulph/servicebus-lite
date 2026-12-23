# Native AOT: external broker process driver

Reusable harness for [issue #52](https://github.com/tombiddulph/servicebus-lite/issues/52)
(foundation build and baseline, epic [#51](https://github.com/tombiddulph/servicebus-lite/issues/51),
[ADR](../../docs/design/adr-native-aot.md)). Python 3 standard library only —
no pip installs, no AMQP client, no .NET SDK required to run it.

## CI contract

```sh
python3 tests/native/driver.py --foundation /absolute/path/to/ServiceBusLite.Native
```

The driver launches the executable with `--foundation-smoke` and runs three
bounded checks, printing one `[PASS]`/`[FAIL]` line each:

| Check | Expectation |
| --- | --- |
| `health-readiness` | `GET http://127.0.0.1:<admin>/health` returns HTTP 200 with JSON `{"status": "foundation", ...}` after queue/SQLite/codec initialization |
| `graceful-sigterm` | SIGTERM to the process group exits with code 0 inside `--shutdown-timeout` |
| `invalid-port-exit` | `SERVICEBUSLITE_ADMIN_PORT=99999` causes a non-zero exit within `--invalid-port-timeout` (a host that hangs on bad config is killed and failed) |

Exit codes: `0` all checks passed, `1` a check failed, `2` driver misuse.
Useful knobs: `--timeout` (readiness budget, default 30s),
`--shutdown-timeout` (default 10s), `--invalid-port-timeout` (default 10s),
`--env KEY=VALUE` (repeatable, passed to the child), `--log-dir DIR`
(capped, redacted per-check detail files for CI artifacts).

**No AMQP readiness is expected at this milestone.** The driver never
connects to the AMQP port; it only reserves it so the native host binds a
distinct loopback port. Task 2 (`#53`) adds the listener; qualification
extends this driver in `#65`.

## Process environment

Each run gets:

- Fresh, distinct loopback ports from OS-allocated ephemeral binds
  (`SERVICEBUSLITE_ADMIN_PORT`, `SERVICEBUSLITE_AMQP_PORT`). Close-then-reuse
  has a small inherent race; the allocator re-checks bindability.
- A disposable `mkdtemp` directory as working directory, with
  `SERVICEBUSLITE_METADATA_PATH=<dir>/broker.db`, removed on teardown.
- A sanitized environment: only a small allowlist (`PATH`, `HOME`, locale,
  temp, native library search vars) plus explicit `--env` extras. Ambient
  host-side `SERVICEBUSLITE_*` variables never leak into the child.
- SIGTERM → bounded wait → SIGKILL escalation to the whole process group
  (`start_new_session`), and capped/redacted stdout/stderr capture.

## Reuse for future external SDK probes and the managed baseline

Import the context manager instead of the CLI:

```python
from driver import FoundationProcess

with FoundationProcess("/abs/path/ServiceBusLite.Native") as broker:
    broker.health()                # raises DriverError unless contract holds
    # point an external SDK at broker.host-style endpoints:
    #   amqp://127.0.0.1:<broker.amqp_port>
    #   http://127.0.0.1:<broker.admin_port>
# after the block: process reaped, temp metadata deleted,
# broker.result has exit code, runtime, and redacted logs
```

For the current **managed host** baseline, pass `args` and a relaxed health
contract (it answers `{"ready": true}` on `/health` and ignores arguments):

```python
FoundationProcess(managed_exe, args=("--ignored",), health_status=None)
```

`health_status=None` accepts any HTTP 200 JSON object.

## Tests

```sh
python3 -m unittest discover -s tests/native -t tests/native -p 'test_*.py'
```

`fixtures/foundation_host.py` is a synthetic stand-in that emulates the
contract (modes `ok`, `crash`, `silent`, `hung`, `lenient`) so driver
behaviour — readiness, fail-fast on crash, bounded timeout, kill escalation
and reaping, invalid-port detection, env sanitization, log redaction — is
verified without a native binary. Fixtures are not brokers and prove nothing
about the real host; they test the driver.

## Recorded baseline (this worktree)

- Driver suite: 15 tests, all passing on Linux x64, Python 3.13.
- Managed host probe (same `dotnet` build): readiness `{"ready": true}`,
  SQLite metadata file created in the disposable directory, graceful SIGTERM
  exit 0, and `run_invalid_port_probe` exit 1 in <0.1s with
  `SERVICEBUSLITE_ADMIN_PORT must be an integer from 1 to 65535.` — the
  native host must meet at least this bar for all three checks.
