# Aspire dashboard and telemetry

Configure Explorer and telemetry independently on any Aspire broker resource:

```csharp
var bus = builder.AddServiceBusLite("messaging")
    .WithManagementUi()
    .WithDiagnostics()
    .WithOperationLogs();

bus.AddQueue("orders");
var events = bus.AddTopic("events");
events.AddSubscription("west");
```

## Dashboard features

- **Health & entity counts:** Every broker displays a **Health** link (`/health`), and declared queues and subscriptions stream live Atom counts (`ActiveMessages`, `DeadLetterMessages`, `ScheduledMessages`, `Status`) with **Pause Receives** and **Resume** commands.
- **Explorer (`WithManagementUi`):** On container brokers, selects the bundled `servicebus-lite-explorer` image, maps port `5301` on loopback with a pinned browser origin, and adds an **Explorer** link (pass `false` to stay headless; keep the endpoint private on trusted local networks). On Docker-free [`AddServiceBusLiteTool`](aspire-tool.md) resources, `.WithManagementUi(true, explorerPath)` launches a companion Explorer process over an isolated management instance.
- `WithExplorerLink()` on child entities remains exported as a no-op for source compatibility.

## Traces, metrics, and operation logs

- **`WithDiagnostics()`:** Sets `SERVICEBUSLITE_OTEL_ENABLED=true` and exports `servicebuslite.*` spans and `servicebuslite.operations` metrics to Aspire's OTLP collector (off by default).
- **`WithOperationLogs()`:** Emits redacted JSON operation lines to Aspire **Console logs** without requiring OTLP export.

See [Telemetry](telemetry.md) for trace correlation and field definitions.
