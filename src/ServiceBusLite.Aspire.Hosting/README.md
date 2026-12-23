# ServiceBus Lite for Aspire

Run a local headless Service Bus Lite broker from a .NET 11 Aspire 17.0.2 AppHost
(`Microsoft.NET.Sdk`, `Aspire.Hosting.AppHost` and `Aspire.Hosting.Dotnet`
17.0.2). For local development and testing only; see
[SECURITY.md](https://github.com/tombiddulph/servicebus-lite/blob/main/SECURITY.md).

## Quick start

Add the package to your AppHost project only, using a local feed or NuGet.org
after publication:

```sh
dotnet add package ServiceBusLite.Aspire.Hosting --version 0.1.0-preview.3
```

After publication, register the broker using the headless native image
(`ghcr.io/tombiddulph/servicebus-lite:0.1.0-preview.3`, or Docker
Hub as `tombiddulph/servicebus-lite:0.1.0-preview.3`) and wait for readiness:

```csharp
using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;

var builder = DistributedApplication.CreateBuilder(args);
var bus = builder.AddServiceBusLite("messaging")
    .WithImage("ghcr.io/tombiddulph/servicebus-lite", "0.1.0-preview.3")
    .WithImagePullPolicy(ImagePullPolicy.Missing);
bus.AddQueue("orders");
builder.AddDotnetProject("worker", "../Worker/Worker.csproj")
    .WithReference(bus)
    .WaitFor(bus, WaitBehavior.StopOnResourceUnavailable);
builder.Build().Run();
```

- `AddServiceBusLite` registers a local-only headless native broker container and
  rejects publishing; guard local registrations with
  `builder.ExecutionContext.IsRunMode` in deployable AppHosts.
- By default `AddServiceBusLite` uses a locally built `servicebus-lite:local`
  image with `ImagePullPolicy.Never`; chain `.WithImage(...)` and
  `.WithImagePullPolicy(ImagePullPolicy.Missing)` as shown above to pull the
  preview image after publication, or build locally via
  [Docker](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/docker.md#build-from-source).
  For local NuGet feed and Aspire CLI setup, see
  [CLI discovery and TypeScript exports](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/aspire-exports.md).
- The broker admin listener serves `/health` and SDK Atom administration only.
  Explorer is a separate managed application and is not hosted by this image.
  `.WithManagementUi()` opts into the broker's private per-user named-pipe
  channel via `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true`; it does not add UI
  links or serve Explorer. The channel cannot cross a container boundary. See
  [Aspire hosting](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/aspire.md).
- `WithExplorerLink()` is retained for source compatibility but adds no link.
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

- [Aspire hosting guide](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/aspire.md) — headless native broker, private management channel limits, topology, persistence and telemetry
- [Orders walkthrough sample](https://github.com/tombiddulph/servicebus-lite/blob/main/samples/Aspire/README.md) — end-to-end .NET 11 API and worker tutorial
- [Topology and persistence](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/aspire-topology.md) — `AddQueue`, `AddTopic`, `AddSubscription`, SQL/correlation rules, `WithConfigFile` and SQLite `WithDataVolume()`
- [Dashboard and telemetry](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/aspire-dashboard.md) — `WithDiagnostics()` and operation logs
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
