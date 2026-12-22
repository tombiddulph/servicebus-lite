# ServiceBus Lite for Aspire

Run a local Service Bus emulator from an Aspire 17.0.2 AppHost. For a
[Docker, tool and Aspire migration walkthrough](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/migration.md), start
there. The
[orders walkthrough](https://github.com/tombiddulph/servicebus-lite/blob/main/samples/Aspire/README.md)
uses the packed integration and a .NET 11 API and worker. Open Explorer from
the dashboard, correct a failed order and verify that the worker completes
the copy while the original stays in the dead-letter queue.

## Add the container

Use a .NET 11 AppHost with `Microsoft.NET.Sdk`, `Aspire.Hosting.AppHost` and
`Aspire.Hosting.Dotnet` 17.0.2. The example uses a locally built
`ServiceBusLite.Aspire.Hosting.0.1.0-preview.1.nupkg` from a trusted local
feed and a matching local container image. From the
repository root, pack this preview and build the Linux container image:

```sh
dotnet pack src/ServiceBusLite.Aspire.Hosting -c Release -o samples/Aspire/obj/feed
docker build -t servicebus-lite:local .
```

Configure the AppHost's [local NuGet feed](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/aspire-exports.md)
to use that directory. Add this exact version reference to the AppHost only:

```xml
<ItemGroup>
  <PackageReference Include="ServiceBusLite.Aspire.Hosting" Version="[0.1.0-preview.1]" />
</ItemGroup>
```

Alternatively, with that feed configured alongside NuGet.org for the other
Aspire dependencies, run this in the AppHost project directory:

```sh
dotnet add package ServiceBusLite.Aspire.Hosting --version 0.1.0-preview.1
```

```csharp
using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;

var builder = DistributedApplication.CreateBuilder(args);
var bus = builder.AddServiceBusLite("messaging").WithManagementUi();
bus.AddQueue("orders").WithExplorerLink();
builder.AddDotnetProject("worker", "../Worker/Worker.csproj")
    .WithReference(bus)
    .WaitFor(bus, WaitBehavior.StopOnResourceUnavailable);
builder.Build().Run();
```

`AddServiceBusLite` registers a local container and rejects publishing. In a
deployable AppHost, guard the local registration and references with
`builder.ExecutionContext.IsRunMode`. The image must already exist locally;
use `.WithImage("my-local-image", "my-tag")` to override it. This preview is for
local development and testing only; do not publish or expose it. Traffic is
plaintext and credentials are unchecked. Keep the listeners on loopback and use
synthetic data only. Stop the broker before moving or backing up SQLite files,
and keep each database and its WAL sidecars together.

Open **Resources → messaging → Explorer** in the current dashboard, or follow
the queue's **Explorer** link. `WithManagementUi()` enables the UI and pins
its browser origin to the assigned `http://localhost:<port>`. Use the exact
link each run. Browser checks do not authenticate SDK clients. Omit
`WithManagementUi()` to leave the container UI off.

## Connect SDK clients

`ServiceBusLiteResource` exposes `AmqpEndpoint` (5672) and `HttpEndpoint` (5300).
Aspire assigns host ports and resolves both addresses for each consumer's network.
`WaitFor(bus)` waits for HTTP 200 from `/health`, which indicates AMQP readiness.
The option shown above fails the worker's startup if the broker exits; the default
allows the broker to restart while the worker waits.

With default reference injection, the worker can use `Azure.Messaging.ServiceBus`:

```csharp
await using var client = new ServiceBusClient(configuration.GetConnectionString("messaging")!);
var admin = new ServiceBusAdministrationClient(configuration["MESSAGING_ADMIN_CONNECTION_STRING"]!);
```

`ConnectionStrings__messaging` and `MESSAGING_CONNECTION_STRING` contain the
messaging connection string. `MESSAGING_ADMIN_CONNECTION_STRING` targets HTTP.
Both use `UseDevelopmentEmulator=true`. For explicit configuration mappings,
use `bus.Resource.ConnectionStringExpression` or
`bus.Resource.AdministrationConnectionStringExpression`. Give each broker a
distinct resource name to get separate configuration keys.

## Options and limits

- [Dashboard and telemetry](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/aspire-dashboard.md):
  `WithExplorerLink()` works on selected queues, topics and subscriptions.
  `WithDiagnostics()` independently opts the broker into Aspire's OTLP
  collector. Explorer works without telemetry.
- [Topology and storage](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/aspire-topology.md):
  use `AddQueue`, `AddTopic`, `AddSubscription`, `WithSqlRule` and
  `WithCorrelationRule`, or supply `WithConfigFile` as the sole topology
  source. The container defaults to in-memory storage; `WithDataVolume()`
  keeps SQLite state across restarts. Give each broker its own volume.
- [Docker-free tool](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/aspire-tool.md):
  `builder.AddServiceBusLiteTool("messaging", "../local feed")` launches the
  separately packed `ServiceBusLite.0.1.0-preview.1.nupkg` tool for host
  processes only. Use a trusted feed containing that exact version. The
  container extensions above do not apply to the tool.
- [CLI discovery and TypeScript exports](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/aspire-exports.md):
  Aspire 17.0.2 restores TypeScript integrations against .NET 10.
  `WithCorrelationRule` is C# only.
- [Azure integration](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/aspire-azure.md):
  `RunAsServiceBusLite()` is a prototype and is unavailable in this package.

## Package contents and license

The package root contains `README.md`, `LICENSE` and
`THIRD-PARTY-NOTICES.md`. Service Bus Lite is licensed under the
[Apache License, Version 2.0](https://github.com/tombiddulph/servicebus-lite/blob/main/LICENSE).
See the [third-party notices](https://github.com/tombiddulph/servicebus-lite/blob/main/THIRD-PARTY-NOTICES.md)
and [security policy](https://github.com/tombiddulph/servicebus-lite/blob/main/SECURITY.md)
for bundled components, dependency inventories and local safety limits.
