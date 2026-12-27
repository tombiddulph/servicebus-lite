# Manual broker clock

Standalone brokers use the system wall clock by default. Opt in to **manual broker clock mode** to test time-dependent behaviour — scheduled activations, message TTL expiry, lock timeouts, and duplicate-detection windows — without waiting on real time or altering your machine clock.

For .NET integration tests, use [`ServiceBusLite.Testing`](testing.md) (`InitialTime` and `AdvanceTime`).

## Enable manual clock mode

| Setting | Purpose |
| --- | --- |
| `--manual-clock` or `SERVICEBUSLITE_MANUAL_CLOCK_ENABLED=true` | Freezes broker UTC until advanced explicitly (in-memory storage only). |
| `--manual-clock-initial-time <utc>` or `SERVICEBUSLITE_MANUAL_CLOCK_INITIAL_TIME=<utc>` | Optional starting ISO 8601 UTC timestamp (defaults to startup UTC). |
| `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true` | Allows [Explorer](management-ui.md) or the [local JSON API](management-api.md) to advance the clock. |

**Bash**

```bash
# Using environment variables
SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true \
SERVICEBUSLITE_MANUAL_CLOCK_ENABLED=true \
SERVICEBUSLITE_MANUAL_CLOCK_INITIAL_TIME=2026-12-26T08:00:00Z \
  ./ServiceBusLite.Native

# Or CLI flags
SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true \
  servicebus-lite --manual-clock --manual-clock-initial-time 2026-12-26T08:00:00Z
```

**PowerShell**

```pwsh
# Using environment variables
$env:SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED = 'true'
$env:SERVICEBUSLITE_MANUAL_CLOCK_ENABLED = 'true'
$env:SERVICEBUSLITE_MANUAL_CLOCK_INITIAL_TIME = '2026-12-26T08:00:00Z'
.\ServiceBusLite.Native.exe

# Or CLI flags
$env:SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED = 'true'
servicebus-lite --manual-clock --manual-clock-initial-time 2026-12-26T08:00:00Z
```

Startup fails fast if CLI flags and environment variables conflict, an initial time is set without enabling manual clock mode, the timestamp is invalid, or `SERVICEBUSLITE_METADATA_PATH` points to a SQLite database.

## How manual time works

- **Forward-only and bounded:** Each advance must be `> 0` and at most **365 days**.
- **Driven by manual time:** Scheduled message activation, message TTL expiry, peek-lock and session-lock expiry, duplicate-detection windows, auto-delete-on-idle sweeps, and fault-injection time windows.
- **Driven by real wall time:** AMQP connection/operation timeouts, receiver wait timeouts, management channel timeouts, and external SDK/application timers (retry delays, lock renewal, SAS expiry, and app-side `DateTimeOffset.UtcNow`). Schedule messages relative to the broker UTC shown in Explorer or `GET /namespace`.

## Controlling the clock

- **Explorer (`Overview`):** Always shows **Clock mode** (`System` or `Manual (test mode)`) and **Broker time** (UTC). In manual mode, Overview adds `+1m`, `+15m`, `+1h`, `+1d`, a custom duration input, and clickable next deadlines (lock, scheduled activation, expiry). Advancing to a deadline processes all simultaneous and earlier deadlines together; scanning for next deadlines reads live messages, which can be costly on large backlogs.
- **Local JSON API:** `GET /$explorer/api/v1/namespace` reports `clockMode` and `brokerUtcNow`. In manual mode, `GET /$explorer/api/v1/clock` returns current time and next deadlines, and `POST /$explorer/api/v1/clock/advance` accepts `{ "elapsed": "1.00:00:00" }` (with standard `Origin`, cookie, and antiforgery headers). In system mode these routes return `404`/`405`.
- **MCP:** `get_namespace` reports read-only `clockMode` and `brokerUtcNow`; MCP never exposes a clock-advance tool.

## Why standalone manual clock is in-memory only

SQLite stores absolute UTC deadlines on persisted rows (`EnqueuedTime`, `ScheduledEnqueueTime`, `ExpiresAt`, `LockedUntil`, duplicate history). Allowing a standalone SQLite broker to restart with a mismatched wall clock or earlier manual timestamp would silently expire rows or break monotonicity. Unlike `ServiceBusLite.Testing` (where the test harness owns the temporary database and explicitly supplies `InitialTime` on each restart), standalone mode blocks `SERVICEBUSLITE_METADATA_PATH` until durable clock metadata and mode guards are implemented.
