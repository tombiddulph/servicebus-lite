# ServiceBusLite.Aspire.Hosting.Azure

Drop-in local emulator adapter for `Aspire.Hosting.Azure.ServiceBus` (`17.0.2`) powered by ServiceBus Lite. Replace `.RunAsEmulator()` with `.RunAsServiceBusLite()` to run locally without SQL Server while keeping publish-mode Azure Bicep/manifest output identical to a standard `AddAzureServiceBus` AppHost.

## Usage

```csharp
using Aspire.Hosting;
using Aspire.Hosting.Azure;

var builder = DistributedApplication.CreateBuilder(args);

var bus = builder.AddAzureServiceBus("bus")
    .RunAsServiceBusLite(emulator => emulator
        .WithServiceBusLiteDataVolume()
        .WithServiceBusLiteDiagnostics());

var orders = bus.AddServiceBusQueue("orders");
var events = bus.AddServiceBusTopic("events");
events.AddServiceBusSubscription("west")
    .WithServiceBusLiteSqlRule("western", "region = 'west'", "SET routed = 'yes'");

builder.AddDotnetProject("worker", "../Worker/Worker.csproj")
    .WithReference(bus)
    .WithEnvironment("SERVICEBUS_ADMIN", bus.GetAdministrationConnectionString())
    .WaitFor(bus, WaitBehavior.StopOnResourceUnavailable);

builder.Build().Run();
```

## Features

- **No SQL Server dependency:** Runs a single `ghcr.io/tombiddulph/servicebus-lite:0.1.0` container in Aspire run mode.
- **Zero publish impact:** In publish mode (`!IsRunMode`), `RunAsServiceBusLite()` is a no-op and never mutates annotations or invokes `configureContainer`.
- **Automatic `Config.json` export:** Exports queues, topics, subscriptions, Aspire correlation rules, and `WithServiceBusLiteSqlRule(...)` rules to `/app/Config.json` at startup.
- **Container helpers:**
  - `WithLocalImage(tag = "local")` — switches to a locally built `servicebus-lite:<tag>` image with `ImagePullPolicy.Never`.
  - `WithServiceBusLiteDataVolume(name?)` — mounts an exclusive `/data` SQLite volume with `SERVICEBUSLITE_METADATA_PATH=/data/broker.db`.
  - `WithServiceBusLiteDiagnostics()` — enables OTLP traces and metrics (`SERVICEBUSLITE_OTEL_ENABLED=true`).
  - `WithServiceBusLiteOperationLogs(enabled = true)` — enables structured JSON operation logs on stdout.
  - `WithServiceBusLiteConfigFile(path)` — mounts a read-only `Config.json` at `/app/Config.json` instead of generating one.
  - `GetAdministrationConnectionString()` — returns the HTTP administration connection string targeting the `admin` endpoint (`5300`) for `ServiceBusAdministrationClient`.
