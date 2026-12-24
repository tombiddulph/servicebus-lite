# ServiceBusLite.Aspire.Hosting.Azure

Drop-in local emulator adapter for `Aspire.Hosting.Azure.ServiceBus` (`17.0.2`) powered by ServiceBus Lite. Replace `.RunAsEmulator()` with `.RunAsServiceBusLite()` to run locally without SQL Server while keeping publish-mode Azure Bicep and manifest output identical to a standard `AddAzureServiceBus` AppHost. For local development and testing with synthetic data only; see [SECURITY.md](../../SECURITY.md).

## Source-only consumption

`ServiceBusLite.Aspire.Hosting.Azure` is a **source-only project** in this repository (`IsPackable=false`) and is **not** published to NuGet.org, keeping the published [`ServiceBusLite.Aspire.Hosting`](../ServiceBusLite.Aspire.Hosting/README.md) package free of an `Aspire.Hosting.Azure.ServiceBus` dependency. Consume it via `<ProjectReference>` from a local checkout of this repository (targets `net11.0` and `net10.0`):

```xml
<ItemGroup>
  <PackageReference Include="Aspire.Hosting.Azure.ServiceBus" Version="17.0.2" />
  <ProjectReference Include="../../src/ServiceBusLite.Aspire.Hosting.Azure/ServiceBusLite.Aspire.Hosting.Azure.csproj" />
</ItemGroup>
```

## Usage

```csharp
using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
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

- **No SQL Server dependency:** Runs a single headless `ghcr.io/tombiddulph/servicebus-lite:0.1.1` container (`ImagePullPolicy.Missing`) in Aspire run mode. Explorer is separate and cannot connect across the container boundary; see [Aspire hosting](../../docs/aspire.md).
- **Zero publish impact:** In publish mode (`!IsRunMode`), `RunAsServiceBusLite()` is a no-op and never mutates annotations or invokes `configureContainer`.
- **Automatic `Config.json` export:** Exports queues, topics, subscriptions, Aspire correlation rules, and `WithServiceBusLiteSqlRule(...)` rules to `/app/Config.json` at startup.
- **Container helpers:**
  - `WithLocalImage(tag = "local")` — switches to a locally built `servicebus-lite:<tag>` image with `ImagePullPolicy.Never` (use this instead of `WithImageTag(tag)` so the GHCR registry is cleared).
  - `WithServiceBusLiteDataVolume(name?)` — mounts an exclusive `/data` SQLite volume with `SERVICEBUSLITE_METADATA_PATH=/data/broker.db`.
  - `WithServiceBusLiteDiagnostics()` — enables OTLP traces and metrics (`SERVICEBUSLITE_OTEL_ENABLED=true`).
  - `WithServiceBusLiteOperationLogs(enabled = true)` — enables structured JSON operation logs on stdout.
  - `WithServiceBusLiteConfigFile(path)` — mounts a read-only `Config.json` at `/app/Config.json` instead of generating one.
  - `GetAdministrationConnectionString()` — returns the HTTP administration connection string targeting the `admin` endpoint (`5300`) in run mode (or the namespace connection string in publish mode) for `ServiceBusAdministrationClient`.
