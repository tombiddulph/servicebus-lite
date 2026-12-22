# Isolated reset fixture

Test-only fixture for replacing a private broker generation with a fresh directory, SQLite store and loopback ports (`EnableReset` is opt-in and defaults to `false`). Most tests should simply start a fresh fixture/host instead; see [private-reset.md](../../docs/design/private-reset.md) for the safety contract, fail-closed rules and scope.

## Run

```sh
dotnet test tests/isolated-reset/ServiceBusLite.IsolatedReset.Tests.csproj -c Release
```

References the broker project directly (no running broker or installed tool required) and uses private temporary directories and ephemeral loopback ports.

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
    // Run SDK operations while holding the lease.
}

// Close clients and release leases before reset.
var next = await fixture.ResetAsync(expectedGenerationId: generation);
using var nextLease = fixture.AcquireLease();
```
