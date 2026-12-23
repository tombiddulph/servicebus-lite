# ServiceBusLite.Aspire.Hosting.InProcess

Run ServiceBus Lite **in-process** inside your .NET 11 Aspire AppHost (`Aspire.Hosting` 17.0.2) with zero container overhead, live Aspire Dashboard metrics/logs/commands, optional companion Explorer UI, deterministic virtual time, and sub-10ms state resets for integration testing.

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

builder.AddProject<Projects.Worker>("worker")
    .WithReference(orders)
    .WaitFor(orders);

builder.Build().Run();
```

## Features

- **No Docker required**: Runs `AmqpHost` and `NativeAdministrationServer` directly in-process on dynamic `127.0.0.1` ports.
- **Fluent topology & config**: `AddQueue`, `AddTopic`, `AddSubscription`, `WithSqlRule`, `WithCorrelationRule`, and `WithConfigFile`. Child resources expose `WaitFor` readiness and parent-child dashboard grouping.
- **Live Aspire Dashboard**: Streams entity counts (`ActiveMessages`, `DeadLetterMessages`, `ScheduledMessages`, `Status`), `Running`/`Suspended` state, and per-entity activity logs.
- **Dashboard commands**:
  - Broker: `sbl-reset`, plus `sbl-advance-1m` / `sbl-advance-1h` when `initialTime` is configured.
  - Queues & subscriptions: `sbl-purge-active`, `sbl-purge-dlq`, `sbl-redrive-dlq`, `sbl-pause-receives`, `sbl-resume`.
- **Companion Explorer UI**: `.WithManagementUi()` starts `ExplorerHostServer` in-process and exposes clickable `Explorer` links (`/$explorer/` and `/$explorer/entities?...` via `.WithExplorerLink()`).
- **Integration testing helpers**:
  - `app.AdvanceServiceBusTime("messaging", TimeSpan.FromHours(2))`
  - `await app.ResetServiceBusAsync("messaging")`
  - `await app.GetServiceBusAdministrationConnectionStringAsync("messaging")`
