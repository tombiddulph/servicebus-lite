# ServiceBusLite.Aspire.Hosting.InProcess

Run ServiceBus Lite **in-process** inside a .NET 11 Aspire AppHost (`Aspire.Hosting` `17.0.2`) with zero container overhead, live Aspire Dashboard metrics/logs/commands, an optional companion Explorer UI, deterministic virtual time, and sub-10ms state resets for integration testing. For local development and testing with synthetic data only; see [SECURITY.md](../../SECURITY.md).

## Source-only consumption

`ServiceBusLite.Aspire.Hosting.InProcess` is a **source-only `.NET 11` project** in this repository (`IsPackable=false`) and is **not** published to NuGet.org because it hosts `ServiceBusLite.Native`, `ServiceBusLite.Broker`, `ServiceBusLite.Management`, and `ServiceBusLite.Explorer.Host` directly inside the AppHost process. Consume it via `<ProjectReference>` from a local checkout of this repository (for published in-process test hosting outside Aspire, use [`ServiceBusLite.Testing`](../../docs/testing.md)):

```xml
<ItemGroup>
  <ProjectReference Include="../../src/ServiceBusLite.Aspire.Hosting.InProcess/ServiceBusLite.Aspire.Hosting.InProcess.csproj" />
</ItemGroup>
```

## Quick start

```csharp
using Aspire.Hosting;

var builder = DistributedApplication.CreateBuilder(args);

var bus = builder.AddInProcessServiceBusLite("messaging")
    .WithManagementUi();

var orders = bus.AddQueue("orders", maxDeliveryCount: 3)
    .WithExplorerLink();

var events = bus.AddTopic("events");
events.AddSubscription("west")
    .WithSqlRule("western", "region = 'west'", "SET routed = 'yes'");

builder.AddDotnetProject("worker", "../Worker/Worker.csproj")
    .WithReference(orders)
    .WaitFor(orders);

builder.Build().Run();
```

`AddInProcessServiceBusLite` is run-mode only (rejects publish; guard with `builder.ExecutionContext.IsRunMode` in deployable AppHosts) and binds loopback (`127.0.0.1`), so container consumers are rejected at startup—use [`AddServiceBusLite`](../ServiceBusLite.Aspire.Hosting/README.md) when container clients connect to the broker.

## Features

- **No Docker required:** Runs `AmqpHost` and `NativeAdministrationServer` directly in-process on dynamic `127.0.0.1` ports, defaulting to pure in-memory storage (pass `databasePath` for SQLite or `initialTime` for manual virtual time).
- **Fluent topology & config:** `AddQueue`, `AddTopic`, `AddSubscription`, `WithSqlRule`, `WithCorrelationRule`, and `WithConfigFile`. Child resources expose `WaitFor` readiness and parent-child dashboard grouping.
- **Live Aspire Dashboard:** Streams entity counts (`ActiveMessages`, `DeadLetterMessages`, `ScheduledMessages`, `Status`), `Running`/`Suspended` state, and per-entity activity logs.
- **Dashboard commands:**
  - Broker: `sbl-reset`, plus `sbl-advance-1m` / `sbl-advance-1h` when `initialTime` is configured.
  - Queues & subscriptions: `sbl-purge-active`, `sbl-purge-dlq`, `sbl-redrive-dlq`, `sbl-pause-receives`, `sbl-resume`.
- **Companion Explorer UI:** `.WithManagementUi()` opens an instance-scoped local management channel (`LocalManagementChannel`) per in-process runtime, starts `ExplorerHostServer` in-process, and exposes clickable `Explorer` links (`/$explorer/` and `/$explorer/entities?...` via `.WithExplorerLink()`), allowing concurrent AppHost tests under the same OS user.
- **Integration testing helpers:**
  - `app.AdvanceServiceBusTime("messaging", TimeSpan.FromHours(2))`
  - `await app.ResetServiceBusAsync("messaging")`
  - `await app.GetServiceBusAdministrationConnectionStringAsync("messaging")`
