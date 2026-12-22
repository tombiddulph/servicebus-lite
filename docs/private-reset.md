# Private generation reset for isolated test fixtures (#186)

**Test-fixture proposal only.** Reset is not a broker API, management API route, SDK call, CLI flag or Explorer action. It is implemented by the opt-in fixture in [`tests/isolated-reset/`](../tests/isolated-reset/README.md). It changes no broker source, leaves ordinary management and purge behaviour untouched, and never adopts or deletes unrelated user data.

Reset is for a repeatable test that owns its own broker process, SQLite store and loopback endpoints. A fixture that wants clean state replaces its private generation with a newly started broker, store and endpoint pair. The old generation is retired by terminating its broker process and removing only that generation's fixture-owned directory.

## Opt-in and ownership proof

- **Explicit opt-in:** `IsolatedResetOptions.EnableReset` defaults to `false`. With it unset, `ResetAsync` throws `ResetNotEnabled` before taking any lock or starting anything. Nothing on the broker side enables reset.
- **Private root:** the fixture creates a new root or requires an explicit root path to not exist. It creates `.fixture.lock` with `FileMode.CreateNew` and keeps the handle open, and it rejects another fixture in the same process or another process. Existing paths (empty or non-empty, including stale/crashed roots) and symlink/reparse-point roots fail with `SharedTarget` rather than being cleaned up, adopted or traversed.
- **Owner and generation markers:** the fixture generates a random 256-bit owner token. `owner.json` binds it to the fixture process and root; `current.json` binds it to the published generation; every generation's `ownership.json` binds the token, generation ID, broker PID and process start time, loopback ports, database path, root path and copied-config SHA-256.
- **Proof before reset:** reset re-reads the root owner record, current marker, generation manifest and config copy; checks path containment, process identity and liveness, and the broker's ready `/health` response. Missing or changed proof fails closed with `OwnershipProofFailed` and leaves the current generation untouched.
- **Safe deletion:** retiring a generation requires the manifest to match the fixture owner and generation. Root and generation directories are checked for symlink/reparse points before reads or deletes. Only the direct child directory named with that generation ID is considered, and only the fixture's known regular files (`ownership.json`, `config.json`, `broker.db` and SQLite sidecars) may be deleted. The validated entry list is retained for the delete calls; directories, symlinks, reparse points or unexpected entries refuse deletion and fault the fixture.

Ordinary management clients have no reset route. `GET`/`PUT`/`DELETE /$reset` are not found (`404`) and unsupported methods are rejected; the fixture never sends a reset request to the broker.

## Reset algorithm and atomicity

`ResetAsync` is serialized and fail closed:

1. Check explicit opt-in and cancellation. A concurrent reset fails immediately with `ResetInProgress` rather than queuing.
2. Require zero active fixture leases (`FixtureBusy`). If an expected generation ID is supplied, reject a stale expectation (`StaleGeneration`) without starting a generation.
3. Prove ownership of the current generation as described above.
4. Stage a fresh generation in a new directory under the owned root:
   - copy `Config.json` (if configured) into the new generation directory;
   - allocate two new loopback ports, distinct from the old generation and all ports already used by this fixture;
   - start the broker executable with a clean `SERVICEBUSLITE_*` environment, a fresh SQLite database path, UI and OpenTelemetry disabled, and the copied config;
   - write the manifest and wait for `/health` to report `{"ready":true}`.
5. Re-prove the old generation and re-check leases/cancellation. Any cancellation or failure before the commit point terminates the staged broker and removes the staged directory; the old generation remains current and usable.
6. Commit while holding the reset gate (no fixture lease can exist):
   - terminate the old broker process tree and confirm it exited;
   - atomically replace `current.json` and publish the staged generation as current;
   - safely delete the retired generation directory.
   Once retirement starts, cancellation is ignored so there is no half-retired state. Any failure from stopping the old broker onward marks the fixture faulted (`FixtureFaulted`); further leases and resets are rejected until disposal.
7. Release the reset gate. Callers acquire a new lease and receive the new generation ID, ports, store path and connection strings. The old endpoint and store are gone.

From fixture clients' point of view the reset is atomic: `AcquireLease` during reset fails with `ResetInProgress`, and an existing lease prevents reset with `FixtureBusy`. There is never a lease that spans the old and new generations.

## State scope

A reset always creates a fresh process and fresh private SQLite database. It does not mutate the previous store in place.

| State | After reset |
|---|---|
| Topology (queues, topics) | Admin-created entities are gone. Configured entities from the copied `Config.json` are seeded fresh; with no config the default `orders` queue is created again. |
| Subscriptions and rules | Admin-created subscriptions/rules and runtime edits are gone. Configured subscriptions, filters and SQL actions are rebuilt from the same `Config.json`. |
| Sequence allocation | New per-queue counters start from zero; the first new message gets sequence `1`. Old counters cannot be recovered. |
| Locks and lock tokens | All old locks and tokens are gone with the terminated process. Locked messages do not survive. |
| Receivers and connections | Old AMQP/HTTP connections are closed by process termination. Old links and receivers cannot settle or deliver into the new generation; new endpoints are different ports. |
| Pending timers and scheduled delivery | Old scheduled messages and the old broker's scheduler/timers are gone. Waiting beyond the old due time performs no delivery in the new generation. |
| Active, deferred, scheduled and DLQ messages | All are gone, including dead-letter reasons and deferred sequence indexes. |
| History and diagnostics | New broker process: diagnostic history, captured bodies, connection/link activity and local metrics start fresh. |
| Duplicate detection | Duplicate detection is currently unsupported by the broker (configuration rejects enabling it), so there is no duplicate state to retain. A future implementation would start empty because the process/store are fresh. |
| SQLite persistence | The new generation opens a new `broker.db` in WAL mode. The old broker is stopped before the old database/directory is removed. Reopening or restarting the new store sees only post-reset rows and sequences. |
| Other namespaces and fixtures | The broker supports one namespace per process. Reset is scoped to the fixture's own root/process/ports; another fixture or namespace is untouched. |
| Normal purge | Unchanged. Reset is not purge and preserves nothing selectively; it never calls purge or removal code. |

The fixture has no state-migration, snapshot or partial-reset mode. If a test needs to keep topology or messages across a cleanup, start a fresh host instead of resetting.

## Fixture example

The fixture lives in [`tests/isolated-reset/`](../tests/isolated-reset/README.md) and is deliberately a separate test project so ordinary builds do not add broker processes or ports.

```csharp
using ServiceBusLite.IsolatedReset;

await using var fixture = await IsolatedResetFixture.StartAsync(new IsolatedResetOptions
{
    EnableReset = true,                       // explicit opt-in; false rejects ResetAsync
    ConfigPath = "samples/Config.json"        // copied fresh into every generation
});

string generation;
using (var lease = fixture.AcquireLease())
{
    generation = lease.GenerationId;
    // Use lease.AmqpConnectionString / lease.AdminConnectionString.
    // Every client using this generation is scoped to this lease.
}

var next = await fixture.ResetAsync(expectedGenerationId: generation);
using var nextLease = fixture.AcquireLease();
// nextLease.AmqpConnectionString points at new loopback ports and a new store.
```

Dispose or close all clients and release every lease before calling `ResetAsync`. Do not reuse an old connection string or store path after a successful reset. On `FixtureBusy`, `ResetInProgress`, `StaleGeneration` or pre-commit failure the old generation remains current; on `FixtureFaulted` stop using and dispose the fixture.

Run the safety suite:

```sh
dotnet test tests/isolated-reset/ServiceBusLite.IsolatedReset.Tests.csproj -c Release
```

## Fresh-host alternative

A fresh host is the default recommendation and needs no reset feature. Start a new `IsolatedResetFixture` (new private root, broker process, SQLite file and endpoints), or launch a separate broker with unique loopback `SERVICEBUSLITE_AMQP_PORT`/`SERVICEBUSLITE_ADMIN_PORT`, a new `SERVICEBUSLITE_METADATA_PATH` inside a new private directory, and `SERVICEBUSLITE_UI_ENABLED=false`. Wait for `/health` and dispose the old host before removing its private directory. Never reuse a port or SQLite file between tests, and never attach to an existing listener just because `/health` responds.

Use private-generation reset only when the fixture must switch endpoints/store while keeping the same test loop and a fresh host per iteration is undesirable.

## Limitations and non-goals

- Only the test fixture implements reset. There is no public API, SDK operation, HTTP endpoint, CLI flag or Explorer control, and no unauthenticated shared reset.
- The test project is intentionally not wired into `ServiceBusLite.slnx`; run it explicitly as above. CI adoption is separate.
- Retirement terminates the old broker process tree rather than draining it gracefully. Managed clients must quiesce by releasing leases; any unmanaged client still connected to the old endpoint is simply disconnected and cannot reach the new generation.
- Reset cannot preserve or migrate any broker state, and always uses new loopback endpoints. Port reservation has the usual small OS race; startup failure fails closed and preserves the old generation.
- OS bounds: symlink/reparse detection relies on portable .NET `FileAttributes.ReparsePoint` and `LinkTarget` checks on the root, generation directories and entries; guarded paths must be on a trusted local filesystem. Hard links, bind mounts, mount-point aliases or ancestors that are themselves links are not distinguishable by this test fixture, and a concurrently hostile local process with filesystem write access is out of scope. Tests exercising symlink creation assume Unix symlink semantics.
- Ordinary administration, management API and purge code are neither changed nor relaxed. Development credentials remain unverified as before; use synthetic data only.
- Verified on Linux with .NET 11. The fixture refuses non-empty/foreign roots and unknown files in owned directories instead of deleting them, so an interrupted external modification may require manual inspection of a private temp root.

Upstream context: [Microsoft emulator issue 103](https://github.com/Azure/azure-service-bus-emulator-installer/issues/103), [repeatable scenarios #134](test-scenarios.md) and [#186](https://github.com/tombiddulph/servicebus-lite/issues/186).
