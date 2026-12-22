# Private generation reset for isolated test fixtures

**Test-fixture utility only.** Reset is not a broker API, management endpoint (`/$reset` returns `404`), SDK operation, CLI flag, or Explorer action. It lives exclusively in [`tests/isolated-reset/`](../../tests/isolated-reset/README.md) and makes no changes to broker code or ordinary purge behaviour.

## Prefer a fresh host

Starting a fresh host is the default recommendation and needs no reset mechanism: launch a new broker process with unique loopback `SERVICEBUSLITE_AMQP_PORT` and `SERVICEBUSLITE_ADMIN_PORT`, a fresh `SERVICEBUSLITE_METADATA_PATH` in a new private directory, and `SERVICEBUSLITE_UI_ENABLED=false`. Wait for `/health`, dispose the old host before deleting its directory, and never reuse ports or SQLite files between tests.

Use private-generation reset only when a long-lived test harness must swap endpoints and storage inside one fixture lifecycle.

## Safety contract (fail-closed)

- **Explicit opt-in:** `IsolatedResetOptions.EnableReset` defaults to `false`; calling `ResetAsync` without it throws `ResetNotEnabled`.
- **Exclusive private root:** The fixture requires a non-existent root path, creates `.fixture.lock` with `FileMode.CreateNew`, and holds the handle open. Existing paths (even empty or crashed leftovers) and symlink/reparse roots fail with `SharedTarget`.
- **Ownership markers:** A random 256-bit owner token is bound to the process and root (`owner.json`), active generation (`current.json`), and each generation's `ownership.json` (token, generation ID, broker PID/start time, loopback ports, database path, and copied-config SHA-256).
- **Pre-reset proof:** Before retiring anything, the fixture re-verifies `owner.json`, `current.json`, `ownership.json`, path containment, broker process identity/liveness, and `/health`. Any mismatch fails closed with `OwnershipProofFailed` and leaves the current generation running.
- **Scoped deletion:** Only the direct child directory for the retired generation ID is cleaned, and only known regular files (`ownership.json`, `config.json`, `broker.db`, and SQLite sidecars) may be removed. Symlinks, reparse points, or unexpected entries abort deletion and fault the fixture.

## Reset algorithm and atomicity

`ResetAsync` is serialised and fail-closed:

1. Verify `EnableReset`, cancellation, zero active leases (`FixtureBusy`), no concurrent reset (`ResetInProgress`), and optional `expectedGenerationId` (`StaleGeneration`).
2. Prove ownership of the current generation.
3. Stage a replacement generation in a new child directory: copy `Config.json` (if set), allocate two unused loopback ports, start a new broker with a clean `SERVICEBUSLITE_*` environment and UI/OTel disabled, write `ownership.json`, and wait for `/health` (`{"ready":true}`).
4. Re-prove the old generation and re-check leases/cancellation. Any failure or cancellation before commit terminates and deletes only the staged generation, leaving the old one intact.
5. Commit under the reset gate (ignoring cancellation once retirement begins): stop the old broker process tree, atomically update `current.json`, and delete the retired generation directory. Any post-commit failure marks the fixture `FixtureFaulted` until disposal.
6. Release the gate. Subsequent `AcquireLease` calls return the new generation ID, ports, store path, and connection strings.

No lease can span generations: `AcquireLease` fails with `ResetInProgress` during reset, and any held lease blocks reset with `FixtureBusy`.

## State scope

Reset always starts a new process and a new SQLite database; it never mutates the previous store in place.

| State | After reset |
|---|---|
| Topology, subscriptions, rules | Admin-created entities and runtime edits are gone; `Config.json` (or default `orders` queue) is seeded fresh. |
| Sequences, locks, connections | Counters restart at `1`; old locks, tokens, and AMQP/HTTP links die with the old process on retired ports. |
| Messages and timers | Active, scheduled, deferred, and DLQ messages and pending timers are gone. |
| Duplicate detection | Reapplies the configured [duplicate window](../duplicate-detection.md) with empty history. |
| Diagnostics and SQLite | History, local metrics, and WAL `broker.db` start clean; other fixtures/namespaces are untouched. |

## Usage

```csharp
using ServiceBusLite.IsolatedReset;

await using var fixture = await IsolatedResetFixture.StartAsync(new IsolatedResetOptions
{
    EnableReset = true,
    ConfigPath = "samples/Config.json"
});

string generation;
using (var lease = fixture.AcquireLease())
{
    generation = lease.GenerationId;
    // Scope all SDK clients for this generation inside the lease.
}

await fixture.ResetAsync(expectedGenerationId: generation);
using var nextLease = fixture.AcquireLease();
```

Close all clients and release every lease before calling `ResetAsync`, and discard old connection strings afterwards. Run the standalone safety suite (intentionally excluded from `ServiceBusLite.slnx`):

```sh
dotnet test tests/isolated-reset/ServiceBusLite.IsolatedReset.Tests.csproj -c Release
```

## Limitations

- Terminates the old broker process tree rather than draining gracefully; unmanaged clients on old ports simply disconnect.
- No state migration, snapshotting, or partial reset.
- Symlink/reparse checks rely on .NET `FileAttributes.ReparsePoint` and `LinkTarget` on a trusted local filesystem; hard links, bind mounts, ancestor links, and hostile local writers are out of scope. Symlink tests assume Unix semantics.

Related: [Microsoft emulator issue 103](https://github.com/Azure/azure-service-bus-emulator-installer/issues/103), [repeatable test scenarios](proposals/test-scenarios.md).
