# Private management channel and telemetry in Aspire

In an [Aspire 17.0.2 AppHost](../src/ServiceBusLite.Aspire.Hosting/README.md),
configure the broker's private local management channel and telemetry
independently:

```csharp
var bus = builder.AddServiceBusLite("messaging")
    .WithManagementUi()
    .WithDiagnostics();

bus.AddQueue("orders");
var events = bus.AddTopic("events");
events.AddSubscription("west");
```

## Explorer and the private management channel

- `WithManagementUi()` selects the matching `servicebus-lite-explorer` image
  and adds an **Explorer** dashboard link. The bundled processes communicate via
  private in-container IPC. Aspire maps port 5301 through a loopback endpoint
  and pins the browser origin to its allocated port. Pass `false` to return to
  the headless image. The broker still serves `/health`, AMQP and SDK Atom
  administration separately.
- Do not make the Explorer endpoint public. Other containers on the Aspire
  network can reach it; use trusted local workloads and synthetic data only.
  A separately managed Explorer cannot access the broker's private IPC across
  container boundaries. For Explorer in Aspire without Docker, use
  [`AddServiceBusLiteTool`](aspire-tool.md) with
  `.WithManagementUi(true, explorerPath)`, which assigns an isolated
  `SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE` channel and launches a companion
  `ServiceBusLite.Explorer.Host` resource with an **Explorer** dashboard link
  (or use the source-only
  [`ServiceBusLite.Aspire.Hosting.InProcess`](../src/ServiceBusLite.Aspire.Hosting.InProcess/README.md)
  project). Outside Aspire, start a host-process broker (the `.NET` tool or
  `dotnet run --project src/ServiceBusLite.Native`) with
  `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true` (and optional matching
  `SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE`) and run the portable Explorer host
  (`dotnet ServiceBusLite.Explorer.Host.dll`) or
  `dotnet run --project src/ServiceBusLite.Explorer.Host` as the same OS user.
- `WithExplorerLink()` on queues, topics, and subscriptions remains exported for
  AppHost source compatibility but adds no Explorer link.
- Every broker resource automatically displays its **Health** link (`/health`,
  where HTTP 200 means AMQP is ready), icon, and display name. Declared queues
  and subscriptions automatically stream live Atom runtime counts
  (`ActiveMessages`, `DeadLetterMessages`, `ScheduledMessages`, `Status`) and
  expose **Pause Receives** and **Resume** commands in the Aspire dashboard.
  Restarting an in-memory broker discards its messages; use `.WithDataVolume()`
  or [topology persistence](aspire-topology.md) to keep SQLite state. For origin
  enforcement and trust boundaries, see [browser safety](browser-safety.md).

## Traces, metrics and operation logs

- `WithDiagnostics()` sets `SERVICEBUSLITE_OTEL_ENABLED=true` and exports traces
  and metrics to Aspire's OTLP collector. Omit it to keep telemetry export off.
- Send and receive a message, then inspect `servicebuslite.*` spans in
  **Traces** and `servicebuslite.operations` in **Metrics**.
- For collector-free JSON operation lines in Aspire **Console logs**, call
  `.WithOperationLogs()` on the broker resource (works without
  `WithDiagnostics()`).
- See [telemetry](telemetry.md) for trace correlation, attributes and operation
  log fields, and [diagnostic workflows](diagnostic-workflows.md) for a retry
  walkthrough.
