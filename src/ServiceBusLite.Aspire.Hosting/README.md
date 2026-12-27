# ServiceBus Lite for Aspire

Run a local headless Service Bus Lite broker from a .NET 11 Aspire 17.0.2 AppHost
(`Microsoft.NET.Sdk`, `Aspire.Hosting.AppHost` and `Aspire.Hosting.Dotnet`
17.0.2). For local development and testing only; see
[SECURITY.md](https://github.com/tombiddulph/servicebus-lite/blob/main/SECURITY.md).

## Quick start

Add the package to your AppHost project only, from NuGet.org (or a trusted
local feed):

```sh
dotnet add package ServiceBusLite.Aspire.Hosting --version 0.1.1
```

Register the broker using the published headless native image
(`ghcr.io/tombiddulph/servicebus-lite:0.1.1`, or Docker
Hub as `tombiddulph/servicebus-lite:0.1.1`) and wait for readiness:

```csharp
using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;

var builder = DistributedApplication.CreateBuilder(args);
var bus = builder.AddServiceBusLite("messaging");
var orders = bus.AddQueue("orders", resourceName: "orders");
builder.AddDotnetProject("worker", "../Worker/Worker.csproj")
    .WithReference(bus)
    .WaitFor(orders, WaitBehavior.StopOnResourceUnavailable);
builder.Build().Run();
```

- `AddServiceBusLite` registers a local-only headless native broker container and
  rejects publishing; guard local registrations with
  `builder.ExecutionContext.IsRunMode` in deployable AppHosts.
- By default `AddServiceBusLite` pulls `ghcr.io/tombiddulph/servicebus-lite:<package-version>`
  using the exact Aspire hosting package version, including any preview suffix,
  with `ImagePullPolicy.Missing`. Chain `.WithLocalImage()` (or `.WithLocalImage(tag)`)
  to run a locally built `servicebus-lite:local` (`servicebus-lite:<tag>`) image with
  `ImagePullPolicy.Never` instead (replace earlier `.WithImageTag(tag)` calls so
  Aspire clears the GHCR registry rather than attempting a remote pull); see
  [Docker](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/docker.md#build-from-source).
  For local NuGet feed and Aspire CLI setup, see
  [CLI discovery and TypeScript exports](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/aspire-exports.md).
- The broker admin listener serves `/health` and SDK Atom administration only.
  On container resources, `.WithManagementUi()` switches to the matching
  `ghcr.io/tombiddulph/servicebus-lite-explorer` image, starts the bundled
  Explorer over private in-container IPC, and adds an **Explorer** dashboard link.
  Aspire assigns a loopback host port for container port 5301; do not change it
  to a public binding. Other containers on the same network can reach the UI:
  use only trusted local workloads and synthetic data. With `.WithLocalImage(tag)`,
  the corresponding local image is `servicebus-lite-explorer:<tag>`.
  On host-process tool resources (`AddServiceBusLiteTool`), `.WithManagementUi(true, explorerPath)`
  scopes an isolated per-broker management channel (`SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE`)
  and can launch a companion `ServiceBusLite.Explorer.Host` resource. Each AppHost run
  uses a fresh instance identifier, shared only with its own companion. The companion
  waits up to 30 seconds for that authenticated management channel; messaging health
  remains independent. If startup fails, check that local management is enabled and
  the broker and Explorer versions are compatible, then restart the companion. See
  [Aspire hosting](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/aspire.md).
- Child queues and subscriptions report live Atom counts (`ActiveMessages`,
  `DeadLetterMessages`, `ScheduledMessages`, `Status`) and expose **Pause Receives** /
  **Resume** commands in the Aspire dashboard.
- `WaitFor(bus)` or `WaitFor(orders)` waits for HTTP 200 from `/health` (AMQP ready).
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

- [Aspire hosting guide](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/aspire.md) — broker, bundled Explorer, topology, persistence and telemetry
- [Orders walkthrough sample](https://github.com/tombiddulph/servicebus-lite/blob/main/samples/Aspire/README.md) — end-to-end .NET 11 API and worker tutorial
- [Topology and persistence](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/aspire-topology.md) — `AddQueue`, `AddTopic`, `AddSubscription`, SQL/correlation rules, `WithConfigFile` and SQLite `WithDataVolume()` / `WithDataBindMount()`
- [Dashboard and telemetry](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/aspire-dashboard.md) — `WithDiagnostics()` and `WithOperationLogs()`
- [Docker-free tool](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/aspire-tool.md) — `AddServiceBusLiteTool` for host processes without Docker, including companion Explorer launching
- [CLI discovery and TypeScript exports](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/aspire-exports.md) — local feed setup, `aspire add` and TypeScript AppHosts
- [Migration guide](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/migration.md) — migrating from Microsoft's emulator
- [Azure Service Bus adapter (`RunAsServiceBusLite`)](https://github.com/tombiddulph/servicebus-lite/blob/main/src/ServiceBusLite.Aspire.Hosting.Azure/README.md) and [in-process AppHost hosting](https://github.com/tombiddulph/servicebus-lite/blob/main/src/ServiceBusLite.Aspire.Hosting.InProcess/README.md) — **source-only** projects in this repository (`<ProjectReference>`, not published to NuGet.org) for `AddAzureServiceBus` run-mode substitution and in-process `AdvanceServiceBusTime` / `ResetServiceBusAsync` testing.

## Package contents and licence

The package root contains `README.md`, `LICENSE` and `THIRD-PARTY-NOTICES.md`.
Service Bus Lite is licensed under the
[Apache License, Version 2.0](https://github.com/tombiddulph/servicebus-lite/blob/main/LICENSE);
see [THIRD-PARTY-NOTICES.md](https://github.com/tombiddulph/servicebus-lite/blob/main/THIRD-PARTY-NOTICES.md)
for bundled components.
