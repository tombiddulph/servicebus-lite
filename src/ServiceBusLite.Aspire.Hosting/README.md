# ServiceBus Lite for Aspire

Run a local Azure Service Bus emulator from a .NET 11 Aspire 17.0.2 AppHost
(`Microsoft.NET.Sdk`, `Aspire.Hosting.AppHost` and `Aspire.Hosting.Dotnet`
17.0.2). For local development and testing only; see
[SECURITY.md](https://github.com/tombiddulph/servicebus-lite/blob/main/SECURITY.md).

## Quick start

Add the published package from NuGet.org to your AppHost project only:

```sh
dotnet add package ServiceBusLite.Aspire.Hosting --version 0.1.0-preview.2
```

Register the broker using the published multi-arch image (`ghcr.io/tombiddulph/servicebus-lite:0.1.0-preview.2`, also mirrored on Docker Hub as `tombiddulph/servicebus-lite:0.1.0-preview.2`) and wait for readiness:

```csharp
using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;

var builder = DistributedApplication.CreateBuilder(args);
var bus = builder.AddServiceBusLite("messaging")
    .WithImage("ghcr.io/tombiddulph/servicebus-lite", "0.1.0-preview.2")
    .WithImagePullPolicy(ImagePullPolicy.Missing)
    .WithManagementUi();
bus.AddQueue("orders").WithExplorerLink();
builder.AddDotnetProject("worker", "../Worker/Worker.csproj")
    .WithReference(bus)
    .WaitFor(bus, WaitBehavior.StopOnResourceUnavailable);
builder.Build().Run();
```

- `AddServiceBusLite` registers a local-only container and rejects publishing;
  guard local registrations with `builder.ExecutionContext.IsRunMode` in
  deployable AppHosts.
- By default `AddServiceBusLite` uses a locally built `servicebus-lite:local`
  image with `ImagePullPolicy.Never`; chain `.WithImage(...)` and
  `.WithImagePullPolicy(ImagePullPolicy.Missing)` as shown above to pull the
  published preview image instead, or build locally via
  [Docker](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/docker.md#build-from-source).
  For local NuGet feed and Aspire CLI setup, see
  [CLI discovery and TypeScript exports](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/aspire-exports.md).
- `WithManagementUi()` enables Explorer and pins its origin to the run's
  `http://localhost:<port>`; open **Resources → messaging → Explorer** in the
  Aspire dashboard. Omit it to keep Explorer off.
- `WaitFor(bus)` waits for HTTP 200 from `/health` (AMQP ready).
  `WaitBehavior.StopOnResourceUnavailable` fails dependent startup if the broker
  exits.

## Connection strings

`ServiceBusLiteResource` exposes `AmqpEndpoint` (`5672`) and `HttpEndpoint`
(`5300`) with Aspire-assigned host ports. Default reference injection works
directly with `Azure.Messaging.ServiceBus`:

```csharp
await using var client = new ServiceBusClient(configuration.GetConnectionString("messaging")!);
var admin = new ServiceBusAdministrationClient(configuration["MESSAGING_ADMIN_CONNECTION_STRING"]!);
```

| Configuration key / expression | Target (`UseDevelopmentEmulator=true`) |
| --- | --- |
| `ConnectionStrings__messaging`, `MESSAGING_CONNECTION_STRING`, `bus.Resource.ConnectionStringExpression` | AMQP messaging endpoint |
| `MESSAGING_ADMIN_CONNECTION_STRING`, `bus.Resource.AdministrationConnectionStringExpression` | HTTP administration endpoint |

Give each broker a distinct resource name for separate configuration keys.

## Guides and options

- [Orders walkthrough sample](https://github.com/tombiddulph/servicebus-lite/blob/main/samples/Aspire/README.md) — end-to-end .NET 11 API, worker and Explorer DLQ recovery tutorial
- [Topology and persistence](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/aspire-topology.md) — `AddQueue`, `AddTopic`, `AddSubscription`, SQL/correlation rules, `WithConfigFile` and SQLite `WithDataVolume()`
- [Dashboard and telemetry](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/aspire-dashboard.md) — `WithManagementUi()`, `WithExplorerLink()`, `WithDiagnostics()` and operation logs
- [Docker-free tool](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/aspire-tool.md) — `AddServiceBusLiteTool` for host processes without Docker
- [CLI discovery and TypeScript exports](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/aspire-exports.md) — local feed setup, `aspire add` and TypeScript AppHosts (`WithCorrelationRule` is C# only)
- [Migration guide](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/migration.md) — migrating from Microsoft's emulator
- *Unshipped prototype:* `RunAsServiceBusLite()` for Azure Service Bus resources is an unshipped design prototype; see [aspire-azure.md](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/design/proposals/aspire-azure.md).

## Package contents and licence

The package root contains `README.md`, `LICENSE` and `THIRD-PARTY-NOTICES.md`.
Service Bus Lite is licensed under the
[Apache License, Version 2.0](https://github.com/tombiddulph/servicebus-lite/blob/main/LICENSE);
see [THIRD-PARTY-NOTICES.md](https://github.com/tombiddulph/servicebus-lite/blob/main/THIRD-PARTY-NOTICES.md)
for bundled components.
