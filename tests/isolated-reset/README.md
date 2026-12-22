# Isolated reset fixture (#186)

Test-only fixture for replacing a private broker generation with a fresh one. This project is separate from the solution test projects and changes no broker source or management API; see [docs/private-reset.md](../../docs/private-reset.md) for the full safety contract, state scope and limitations.

## Run

```sh
dotnet test tests/isolated-reset/ServiceBusLite.IsolatedReset.Tests.csproj -c Release
```

The test project references the broker project to locate the built `ServiceBusLite` executable; no installed tool or running broker is required. Tests use unique private temp roots and ephemeral loopback ports.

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
    var connectionString = lease.AmqpConnectionString;
    var adminConnectionString = lease.AdminConnectionString;
    // Run synthetic SDK operations while holding the lease.
}

// Close clients and release leases before reset.
var next = await fixture.ResetAsync(expectedGenerationId: generation);
using var nextLease = fixture.AcquireLease();
```

`EnableReset` defaults to `false`; reset is explicitly opt-in. The fixture creates a fresh private directory, fresh SQLite store and new loopback ports for every generation. Reset terminates the old broker process, atomically switches ownership markers, and deletes only the retired fixture-owned directory. It fails closed on tampered ownership, shared or foreign roots, active leases, concurrent reset/use, stale expected generations, cancellation before commit, or any uncertain post-stop state.

The recommended alternative for most tests is simply starting a fresh fixture/host with new endpoints and a new private store.

## Covered tests

- Explicit opt-in required; management HTTP has no reset route.
- Active leases and concurrent reset/acquire are rejected without changing generation.
- Cancellation and failure before commit clean the staged generation and keep the old one; repeat reset succeeds.
- Failure after old broker stops marks the fixture faulted and refuses further use/reset.
- Manifest tampering, shared roots, symlinked roots and foreign non-empty roots fail closed without deleting data.
- Symlinked generation directories with foreign content are rejected before reads/deletes and leave foreign files intact.
- Retired endpoints cannot settle stale locks or deliver old scheduled messages into the next generation.
- Reset clears topology, subscriptions/rules, sequences, locks, receivers, timers, active/deferred/scheduled/DLQ messages and history while preserving configured definitions fresh.
- SQLite reset opens a fresh durable database, resets sequences, and survives an actual broker process restart without resurrecting old rows.
- Resetting one fixture/namespace leaves another fixture untouched.
