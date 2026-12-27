# Manual broker clock for standalone local test runs

Standalone brokers use the system wall clock (`TimeProvider.System`) by default.
For local test runs where you want to exercise time-dependent broker behaviour—such
as activating a parcel reminder scheduled for tomorrow without waiting overnight or
changing the machine clock—you can explicitly opt in to **manual broker clock test mode**.

For .NET integration tests running an in-process broker, prefer
[`ServiceBusLite.Testing`](testing.md) (`ServiceBusLiteOptions.InitialTime` and
`ServiceBusLiteHost.AdvanceTime`).

## Enabling standalone manual clock mode

Standalone defaults are unchanged unless you explicitly opt in with either a CLI
flag or an environment variable:

| Setting | Purpose |
| --- | --- |
| `--manual-clock` or `SERVICEBUSLITE_MANUAL_CLOCK_ENABLED=true` | Enables manual broker clock test mode (frozen broker UTC until advanced explicitly). |
| `--manual-clock-initial-time <utc>` or `SERVICEBUSLITE_MANUAL_CLOCK_INITIAL_TIME=<utc>` | Optional starting ISO 8601 UTC instant (for example, `2026-12-26T00:00:00Z`). Defaults to the broker's startup UTC time. Requires manual clock mode to be enabled. |
| `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true` | Required so Explorer or a local management client can advance the manual clock over the per-user named-pipe channel. |

Example starting a standalone broker with manual time and Explorer control:

```bash
SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true \
SERVICEBUSLITE_MANUAL_CLOCK_ENABLED=true \
SERVICEBUSLITE_MANUAL_CLOCK_INITIAL_TIME=2026-12-26T08:00:00Z \
  ./ServiceBusLite.Native
```

Or using CLI flags with the .NET tool or native binary:

```bash
SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true \
  servicebus-lite --manual-clock --manual-clock-initial-time 2026-12-26T08:00:00Z
```

Configuration validation fails fast on startup if:
- `--manual-clock` conflicts with `SERVICEBUSLITE_MANUAL_CLOCK_ENABLED=false`,
- both `--manual-clock-initial-time` and `SERVICEBUSLITE_MANUAL_CLOCK_INITIAL_TIME` are set,
- an initial time is provided without enabling manual clock mode,
- the initial time is not a valid ISO 8601 timestamp within the supported range, or
- `SERVICEBUSLITE_METADATA_PATH` points to a SQLite file (see [Restart and persistence semantics](#restart-and-persistence-semantics-before-supporting-sqlite)).

## Forward-only advances and broker semantics

When manual clock mode is enabled, broker UTC stays frozen until explicitly advanced
forward:

- **Forward-only and bounded:** advances must be strictly positive (`> TimeSpan.Zero`)
  and at most `365` days per call. Negative, zero, or out-of-range jumps are rejected.
- **Broker deadlines driven by manual time:**
  - Scheduled message activation on queues and topics (`ScheduledEnqueueTime`).
  - Message TTL expiry (removal or dead-lettering when `DeadLetteringOnMessageExpiration` is enabled).
  - Peek-lock and session-lock expiration and redelivery / `MaxDeliveryCount` dead-lettering.
  - Duplicate detection history windows (`DuplicateDetectionHistoryTimeWindow`).
  - Auto-delete-on-idle sweeps and fault-injection active time windows.
- **Real elapsed time preserved for transport and I/O:**
  - AMQP connection idle and operation timeouts,
  - receiver wait timeouts (`ReceiveMessageAsync(maxWaitTime)` and session accept waits),
  - local management channel handshake, idle, and request timeouts.
- **External applications keep their own clocks:** client SDK retry delays, automatic
  lock-renewal background timers, SAS token lifetimes computed by external callers,
  and application-side `DateTimeOffset.UtcNow` calls remain on wall time. Schedule
  messages relative to the current broker time shown in Explorer or `GET /namespace`.

## Explorer, local management API, and MCP

- **Explorer (`Overview`):** always displays the broker's **Clock mode** (`System` or
  `Manual (test mode)`) and current **Broker time** (UTC). When manual clock mode is
  enabled, Overview exposes deliberate forward-only controls (`+1m`, `+15m`, `+1h`,
  `+1d`, and a custom duration input) and refreshes counts after each jump. The next
  lock, scheduled activation and expiry deadlines are shown relative to broker UTC.
  Select a deadline and confirm to advance to it; all simultaneous and earlier
  deadlines are processed together. A stale selection is rejected. The resulting
  next deadlines are displayed; inspect entity views for individual message changes.
  Deadlines are point-in-time observations and may change as clients work. Collecting
  them scans live messages; refreshes, including the optional 30-second automatic
  refresh, can therefore be expensive on large backlogs. System-clock mode does not
  collect these snapshots, hides the advance control, and fails closed on clock
  endpoints (`404`/`405`).
- **Local management HTTP API (on Explorer host):**
  - `GET /$explorer/api/v1/namespace` includes `clockMode` (`System` or `Manual`) and
    `brokerUtcNow`.
  - `GET /$explorer/api/v1/clock` (only when `ManualClock` capability is advertised)
    returns the current time and optional `nextLock`, `nextScheduledActivation`, and
    `nextExpiry` timestamps.
  - `POST /$explorer/api/v1/clock/advance` (only when `ManualClock` capability is
    advertised; requires same-origin `Origin`, cookie, and antiforgery token) accepts
    `{ "elapsed": "1.00:00:00" }` and returns the updated `BrokerClockStatus`.
- **MCP remains strictly observational:** `get_namespace` reports read-only `clockMode`
  (`"system"` or `"manual"`) and `brokerUtcNow`. `ServiceBusLite.Mcp` does **not**
  expose any mutating clock-advance tool.

## Restart and persistence semantics (before supporting SQLite)

Standalone manual clock mode is **in-memory only** and explicitly rejects
`SERVICEBUSLITE_METADATA_PATH` pointing to a SQLite database at startup. Before
SQLite persistence can be supported with standalone manual clock mode, the following
restart and persistence semantics must be defined and implemented:

1. **Persisted absolute timestamps vs. restart clock:** SQLite stores absolute UTC
   deadlines on every durable row (`EnqueuedTime`, `ScheduledEnqueueTime`, `ExpiresAt`,
   `LockedUntil`, duplicate-detection windows, and `LastActivityUtc`). Restarting a
   persisted database without a durable clock contract creates ambiguous states:
   - Falling back to `DateTimeOffset.UtcNow` on restart could immediately expire or
     activate rows created under a future or past synthetic clock.
   - Supplying an earlier `--manual-clock-initial-time` than previously committed rows
     would violate forward-only monotonicity and leave already-enqueued timestamps in
     the future.
2. **Durable clock metadata and monotonicity:** SQLite support would require storing
   clock metadata (clock mode marker and high-water `last_broker_utc`) in the metadata
   schema, updated atomically on every advance and flush, and rejecting any restart
   whose effective starting time is earlier than `last_broker_utc`.
3. **Mode-mismatch fail-closed guard:** Opening a database created in manual clock
   mode with a normal system-clock standalone broker (or opening a system-clock
   database in manual clock mode) must fail closed unless an explicit reset/migration
   flag is supplied, preventing accidental reuse of synthetic timestamps in normal
   local runs.
4. **Snapshot and restore interaction:** In-memory snapshots currently capture live
   state within one process lifetime. Persisted manual-clock databases must specify
   whether restoring a snapshot rewinds persisted broker time (breaking monotonicity
   for external observers) or keeps broker time monotonic while restoring row deadlines.
5. **Why embedded `ServiceBusLite.Testing` differs:** In embedded .NET tests, the test
   fixture owns a private temporary SQLite file and explicitly passes `InitialTime` on
   each `ServiceBusLiteHost.StartAsync` restart, taking direct responsibility for clock
   continuity across test steps. Standalone local runs do not have a test harness
   owning the database lifecycle, so SQLite persistence remains intentionally blocked
   in standalone manual clock mode until durable clock semantics are implemented.
