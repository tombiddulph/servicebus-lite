# Aspire overview

`ServiceBusLite.Aspire.Hosting` (`0.2.0`) runs a local **headless native broker** container in an Aspire 17.0.2 AppHost and injects official SDK connection strings. It is run-mode only and rejects publish — guard registrations with `builder.ExecutionContext.IsRunMode` in deployable AppHosts.

```csharp
using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;

var builder = DistributedApplication.CreateBuilder(args);
var bus = builder.AddServiceBusLite("messaging");
bus.AddQueue("orders");

builder.AddDotnetProject("worker", "../Worker/Worker.csproj")
    .WithReference(bus)
    .WaitFor(bus, WaitBehavior.StopOnResourceUnavailable);
builder.Build().Run();
```

`AddServiceBusLite` pulls `ghcr.io/tombiddulph/servicebus-lite:0.2.0` (`ImagePullPolicy.Missing`) by default. Chain `.WithLocalImage()` (or `.WithLocalImage(tag)`) to use a local `servicebus-lite:local` build with `ImagePullPolicy.Never`.

## Endpoints and connection strings

Aspire assigns dynamic loopback host ports and waits for HTTP 200 from `/health` before starting `WaitFor` dependents:

- `AmqpEndpoint` (`5672`): AMQP messaging listener.
- `HttpEndpoint` (`5300`): `/health` and SDK Atom administration (configured with `SERVICEBUSLITE_CONTAINER_BIND=true` and `SERVICEBUSLITE_ADMIN_ALIAS` for container-to-container SDK admin).

| Configuration key / expression | Target (`UseDevelopmentEmulator=true`) |
| --- | --- |
| `ConnectionStrings__messaging`, `MESSAGING_CONNECTION_STRING`, `bus.Resource.ConnectionStringExpression` | AMQP messaging endpoint |
| `MESSAGING_ADMIN_CONNECTION_STRING`, `bus.Resource.AdministrationConnectionStringExpression` | HTTP administration endpoint |

Child queues, topics, and subscriptions inherit their broker's connection string and add resource-prefixed `ENTITY_NAME` and `ENTITY_PATH` variables. Declared queues and subscriptions stream live Atom counts (`ActiveMessages`, `DeadLetterMessages`, `ScheduledMessages`, `Status`) and expose **Pause Receives** and **Resume** commands in the Aspire dashboard.

## Explorer in Aspire

- **Container broker:** Chain `.WithManagementUi()` to switch to the matching `ghcr.io/tombiddulph/servicebus-lite-explorer` image, publish container port `5301` on loopback with a pinned browser origin, and add an **Explorer** dashboard link. Pass `false` to stay headless. (A host Explorer cannot connect across container boundaries; see [Local management channel](configuration.md#local-management-channel).)
- **Docker-free host broker:** Use [`AddServiceBusLiteTool`](aspire-tool.md) with `.WithManagementUi(true, explorerPath)` to run the `.NET` tool and a companion Explorer host over an isolated management instance.
- **Legacy helper:** `WithExplorerLink()` remains exported for source compatibility as a no-op.

## Source-only modules

For `.NET 11` source checkouts (`<ProjectReference>` only, not published to NuGet.org):

- [`ServiceBusLite.Aspire.Hosting.Azure`](../src/ServiceBusLite.Aspire.Hosting.Azure/README.md) — `.RunAsServiceBusLite()` run-mode adapter for `AddAzureServiceBus`.
- [`ServiceBusLite.Aspire.Hosting.InProcess`](../src/ServiceBusLite.Aspire.Hosting.InProcess/README.md) — in-process AppHost broker with companion Explorer, `AdvanceServiceBusTime`, and sub-10ms `ResetServiceBusAsync`.

## Next steps

- [Aspire tool hosting](aspire-tool.md) — run without Docker using `AddServiceBusLiteTool`
- [Aspire topology](aspire-topology.md) — fluent queues, topics, rules, `WithConfigFile`, and SQLite persistence
- [Aspire dashboard](aspire-dashboard.md) — Explorer, OTLP `WithDiagnostics()`, and `WithOperationLogs()`
- [Aspire exports](aspire-exports.md) — `aspire add`, local feeds, and TypeScript AppHosts
