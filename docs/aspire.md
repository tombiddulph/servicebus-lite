# Aspire hosting

`ServiceBusLite.Aspire.Hosting` runs a local **headless native broker** container in
an Aspire 17.0.2 AppHost and injects the official SDK connection strings. It is for
local development and testing only; use synthetic data and see
[SECURITY.md](../SECURITY.md).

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

`AddServiceBusLite` is run-mode only and rejects publish. By default it pulls
`ghcr.io/tombiddulph/servicebus-lite:0.1.0` with `ImagePullPolicy.Missing`; chain
`.WithLocalImage()` (or `.WithLocalImage(tag)`) to use a locally built
`servicebus-lite:local` (`servicebus-lite:<tag>`) image with `ImagePullPolicy.Never`
instead—replace earlier `.WithImageTag(tag)` calls so Aspire clears the GHCR
registry rather than attempting a remote pull (see [Docker](docker.md)). The
image is headless: it contains the native broker, not the managed Explorer,
Razor, SignalR, a shell or `dotnet`.

## Broker endpoints and connections

Aspire assigns dynamic loopback host ports for both endpoints and waits for
HTTP 200 from `/health` before starting `WaitFor` dependents.

- `AmqpEndpoint` (`5672` in the container) is the SDK messaging listener.
- `HttpEndpoint` (`5300` in the container) serves `/health` and SDK Atom
  administration. It never serves Explorer or its management JSON API.
- `SERVICEBUSLITE_CONTAINER_BIND=true` binds inside the container and
  `SERVICEBUSLITE_ADMIN_ALIAS` permits SDK Atom requests from another container
  using the broker's DNS name. Browser-origin headers remain rejected.

`ServiceBusLiteResource` exposes:

| Configuration key / expression | Target (`UseDevelopmentEmulator=true`) |
| --- | --- |
| `ConnectionStrings__messaging`, `MESSAGING_CONNECTION_STRING`, `bus.Resource.ConnectionStringExpression` | AMQP messaging endpoint |
| `MESSAGING_ADMIN_CONNECTION_STRING`, `bus.Resource.AdministrationConnectionStringExpression` | HTTP administration endpoint |

Give each broker a distinct resource name. Child queues, topics and subscriptions
inherit their broker's namespace connection string and add resource-prefixed
`ENTITY_NAME` and `ENTITY_PATH` values. Both `WaitFor(bus)` and `WaitFor(orders)`
wait for broker `/health` readiness. Declared queues and subscriptions also
stream live Atom runtime counts (`ActiveMessages`, `DeadLetterMessages`,
`ScheduledMessages`, `Status`) and expose **Pause Receives** and **Resume**
commands in the Aspire dashboard.

## Explorer and the private management channel

Explorer is a **separate managed application** per the
[ADR](design/adr-native-aot.md). It is not hosted by the native broker image and
Aspire does not add Explorer routes, links or in-container UI environment
variables to the container broker.

`.WithManagementUi()` opts the broker into the private local management channel
by setting `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true` (pass `false` to
disable it). The channel is scoped to the current OS user, with optional
instance isolation via `SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE`:

- **Transport:** by default, the .NET named pipe
  `ServiceBusLite.Broker.Management.v1` created with `PipeOptions.CurrentUserOnly`
  (or `sbl.mgmt.v1.<instance>` when `SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE` is
  set to 1–24 ASCII letters, digits, or internal hyphens). Protocol version 1 is
  negotiated in the handshake, capabilities are bounded, and requests are
  validated and time-limited by the broker.
- **Discovery:** the broker writes a per-user descriptor
  `ServiceBusLite/local/management-v1.json` (or
  `ServiceBusLite/local/management-v1.<instance>.json` when instance-scoped)
  under the OS local application data directory (falling back to a user-specific
  temporary directory when that is unavailable). It contains only the protocol
  version, a server id and the current process capability; it is not a credential
  for other users.
- **Same user and OS namespace only:** another process must run as the same OS
  user, share the same named-pipe namespace and descriptor filesystem, and match
  the broker's `SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE` (or both leave it
  unset). The broker holds an exclusive lock per descriptor so one broker is
  active per channel instance at once, while distinct instance IDs allow
  multiple concurrent host-process brokers and Explorer instances per OS user.
- **Container limitation:** the broker container has its own filesystem, pipe
  namespace and user home. A separately managed Explorer running on the host, in
  another container, or in a sidecar **cannot connect across that container
  boundary**, even with `SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE`. Loopback port
  publishing does not bridge the private channel. `WithManagementUi()` on
  `AddServiceBusLite` therefore does not expose a dashboard URL or start
  Explorer, and `WithExplorerLink()` on queues, topics and subscriptions is a
  compatibility no-op. Enabling the flag in a container is useful only when a
  separately managed Explorer runs inside the same container/user namespace
  (for example via a custom image that bundles both processes). For local
  Explorer work in Aspire, use `AddServiceBusLiteTool` with
  `.WithManagementUi(true, explorerPath)` (or the source-only in-process host
  below), or run a host-process broker and Explorer host directly on the same
  machine.
- `/health`, AMQP and SDK Atom administration remain available with the channel
  disabled. The management JSON API is never mounted on the broker's
  administration listener, so there is no browser origin to trust or pin.

`WithExplorerLink()` remains exported for existing AppHost source compatibility,
but adds no Explorer URL.

## Topology and persistence

`AddQueue`, `AddTopic`, `AddSubscription`, `WithSqlRule` and
`WithCorrelationRule` declare startup entities; `WithConfigFile` mounts an
existing read-only `Config.json` instead. Names must be unique
(case-insensitively) across queues and topics, subscriptions and rules.
The heterogeneous `ServiceBusLiteCorrelationFilter` overload of
`WithCorrelationRule` is C# only; system-property correlation filters are also
exported as `withSimpleCorrelationRule`. Aspire generates `Config.json` under
`/app`; the broker validates declarations before `/health` reports healthy.
Mixing `WithConfigFile` with fluent declarations fails composition.

Brokers default to independent in-memory storage. `.WithDataVolume()` mounts an
AppHost-scoped named volume at `/data` and sets
`SERVICEBUSLITE_METADATA_PATH=/data/broker.db`; `.WithDataVolume("orders-data")`
uses a fixed name, or `.WithDataBindMount("./data")` mounts a host directory
writable by UID `1654`. Data mounts are validated and exclusive across brokers.
The native image has no `flock` or `dotnet`, so Aspire does not override its
entrypoint or arguments: the broker itself takes an exclusive file lock on the
configured SQLite metadata path at startup and refuses a second writer. Restart
with the same volume and configuration to recover messages; stored settings win
over new seed values. Use one volume or data directory per broker.

## Telemetry

`WithDiagnostics()` enables OTLP export to Aspire's collector
(`SERVICEBUSLITE_OTEL_ENABLED=true` and the standard `OTEL_*` exporter
variables). It is off by default. Add `.WithOperationLogs()` for JSON operation
lines in console logs without OTLP export. Dashboard links never include
credentials or the collector API key. See [telemetry](telemetry.md) and
[diagnostic workflows](diagnostic-workflows.md).

## Docker-free tool and source-only modules

`AddServiceBusLiteTool("messaging")` runs the `.NET` tool on dynamic direct
loopback ports (resolving from configured NuGet sources by default, or from an
explicit local `packageSource` folder) and rejects container consumers. Tool
resources support fluent topology (`AddQueue`, `AddTopic`), `WithConfigFile`,
`WithDataPath`, `WithDiagnostics`, `WithOperationLogs`, and `WithManagementUi`
with an instance-scoped pipe (`SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE`) and
optional companion `ServiceBusLite.Explorer.Host` launcher. See
[aspire-tool](aspire-tool.md) for setup and limits.

For `.NET 11` source-checkout integrations (`<ProjectReference>` only;
`IsPackable=false`, not published to NuGet.org), this repository also includes:

- [`ServiceBusLite.Aspire.Hosting.Azure`](../src/ServiceBusLite.Aspire.Hosting.Azure/README.md) — source-only `.RunAsServiceBusLite()` run-mode adapter for `AddAzureServiceBus`.
- [`ServiceBusLite.Aspire.Hosting.InProcess`](../src/ServiceBusLite.Aspire.Hosting.InProcess/README.md) — source-only in-process AppHost broker with companion `ExplorerHostServer`, `AdvanceServiceBusTime`, and sub-10ms `ResetServiceBusAsync`.

## CLI discovery and exports

The package targets `net11.0` and `net10.0` for C# and TypeScript AppHosts. See
[aspire-exports](aspire-exports.md) for local feeds, `aspire add`, and export
limits. `ServiceBusLite.Aspire.Hosting` is only for run mode; guard local
registrations with `builder.ExecutionContext.IsRunMode` in deployable AppHosts.
