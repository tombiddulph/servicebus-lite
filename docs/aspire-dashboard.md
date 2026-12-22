# Open Explorer and inspect broker telemetry in Aspire

In an [Aspire 17.0.2 AppHost](../src/ServiceBusLite.Aspire.Hosting/README.md),
enable Explorer and telemetry independently:

```csharp
var bus = builder.AddServiceBusLite("messaging")
    .WithManagementUi()
    .WithDiagnostics();

bus.AddQueue("orders").WithExplorerLink();
var events = bus.AddTopic("events");
events.AddSubscription("west").WithExplorerLink();
```

## Explorer and dashboard links

- `WithManagementUi()` sets `SERVICEBUSLITE_UI_ENABLED=true` and pins
  `SERVICEBUSLITE_UI_ORIGIN` to the run's assigned
  `http://localhost:<mapped-port>`. Omit it (or pass `false`) to keep Explorer
  off while leaving `/health` and SDK listeners active.
- Open **Resources → messaging → Explorer** (or **Health** for `/health`, where
  HTTP 200 means AMQP is ready). Always open the link from the current run, as
  host ports change on restart.
- `WithExplorerLink()` adds a direct Explorer link to the selected queue, topic
  or subscription when Explorer is enabled. For large topologies, open the
  broker's **Explorer** link and search **Entities**.
- Restarting an in-memory broker discards its messages. For origin enforcement
  and local trust boundaries, see [browser safety](browser-safety.md).

## Traces, metrics and operation logs

- `WithDiagnostics()` sets `SERVICEBUSLITE_OTEL_ENABLED=true` and exports traces
  and metrics to Aspire's OTLP collector. Omit it to keep telemetry export off.
- Send and receive a message, then inspect `servicebuslite.*` spans in
  **Traces** and `servicebuslite.operations` in **Metrics**.
- For collector-free JSON operation lines in Aspire **Console logs**, add
  `.WithEnvironment("SERVICEBUSLITE_OPERATION_LOGS", "true")` to the broker
  resource (works without `WithDiagnostics()`).
- See [telemetry](telemetry.md) for trace correlation, attributes and operation
  log fields, and [diagnostic workflows](diagnostic-workflows.md) for a retry
  walkthrough.
