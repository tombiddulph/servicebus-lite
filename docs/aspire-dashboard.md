# Open Explorer and inspect broker telemetry in Aspire

In a [.NET 11 AppHost with Aspire 17.0.2](../src/ServiceBusLite.Aspire.Hosting/README.md),
enable the browser UI and telemetry independently:

```csharp
var bus = builder.AddServiceBusLite("messaging")
    .WithManagementUi()
    .WithDiagnostics();

bus.AddQueue("orders").WithExplorerLink();
var events = bus.AddTopic("events");
events.AddSubscription("west").WithExplorerLink();
```

## Dashboard links

Open **Resources → messaging → Explorer**. Aspire assigns a host port each run.
Explorer uses `http://localhost:<mapped-port>/$explorer/` on the existing HTTP
administration listener. **Health** opens `/health` on the same port; HTTP 200
means AMQP is ready. Use Aspire's standard start, stop and restart controls.
Restarting a broker with in-memory storage loses its messages.

`WithManagementUi()` sets `SERVICEBUSLITE_UI_ENABLED=true` and pins
`SERVICEBUSLITE_UI_ORIGIN` to the exact `http://localhost:<mapped-port>` origin.
Use the link for the current AppHost. The dashboard origin, container name,
container port and other AppHosts' ports do not grant browser access.
Keep listeners local and use synthetic data. [Browser checks](browser-safety.md)
do not authenticate SDK clients.

Omit `WithManagementUi()` or pass `false` to keep Explorer off in the container.
The health check and SDK listeners remain available. `WithExplorerLink()` adds
a link only to the selected queue, topic or subscription when Explorer is on.
The link uses escaped entity names, so choose names suitable for browser history.
For large topologies, use the broker's **Explorer** link and search **Entities**.

## Traces and metrics

Omit `WithDiagnostics()` to leave broker telemetry off. With it enabled, Aspire
supplies the OTLP collector settings and `SERVICEBUSLITE_OTEL_ENABLED=true`
activates the broker's trace and metric exporters. Use an AppHost with an OTLP
collector configured. Keep collector credentials in Aspire's configuration;
avoid sharing environment dumps.

Send and receive a message, then look for `servicebuslite.*` spans in **Traces**
and `servicebuslite.operations` in **Metrics**. See [telemetry](telemetry.md)
for client-side correlation and the broker's exported attributes.

For collector-free **Console logs** in the Aspire dashboard, opt in separately with
`.WithEnvironment("SERVICEBUSLITE_OPERATION_LOGS", "true")` on the broker resource.
The broker writes one redacted JSON operation line per completed request or AMQP
operation; OTLP and `WithDiagnostics()` are not required. See
[operation logs](telemetry.md#operation-logs) and the
[Docker-native retry walkthrough](diagnostic-workflows.md#follow-a-retry-in-operation-logs).
