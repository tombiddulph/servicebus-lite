# servicebus-lite

A local, clean-room Azure Service Bus emulator for development and testing. Run a single process with in-memory storage or SQLite, then use your existing AMQP client or the built-in offline Explorer. No Azure subscription or SQL Server is required. This independent project is not affiliated with or endorsed by Microsoft.

![Service Bus Lite Explorer showing a synthetic orders queue with a selected JSON message](docs/images/explorer-orders.png)

**Status: development preview.** By default, AMQP listens on `127.0.0.1:5672` and HTTP administration on `127.0.0.1:5300` without credential validation. Use synthetic data only on a trusted local machine; see [SECURITY.md](SECURITY.md) for local safety limits.

## Requirements

- A stable [.NET 11 SDK](global.json) compatible with `global.json`.
- Optional: [Docker](docs/docker.md) to build and run the local container.
- No Azure account, SQL Server, or external collector is needed. Explorer loads no CDN assets.

## Quick start

Start the broker from the repository root:

```sh
dotnet run --project src/ServiceBusLite
```

Startup prints the local endpoints:

```text
AMQP ready on 127.0.0.1:5672. HTTP administration on 127.0.0.1:5300. Message storage: in-memory.
Explorer: http://127.0.0.1:5300/$explorer/
```

In another terminal, check readiness:

```sh
curl -fsS http://127.0.0.1:5300/health
```

It returns `{"ready":true}` (HTTP 200) once AMQP is listening. Open [Explorer](http://127.0.0.1:5300/$explorer/) with WebSockets enabled. Without a config file, startup creates the `orders` queue. Stop the broker with Ctrl+C; in-memory data is discarded on shutdown.

### Send and receive with the .NET SDK

Tested with .NET 11 and `Azure.Messaging.ServiceBus` 7.21.0 against a fresh broker. In a scratch directory outside the repository:

```sh
dotnet new console -n ServiceBusLiteDemo
cd ServiceBusLiteDemo
dotnet add package Azure.Messaging.ServiceBus --version 7.21.0
```

Replace `Program.cs` with:

```csharp
using Azure.Messaging.ServiceBus;

const string connectionString =
    "Endpoint=sb://localhost;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

await using var client = new ServiceBusClient(connectionString);
await using var sender = client.CreateSender("orders");

await sender.SendMessageAsync(new ServiceBusMessage(
    """{"orderId":"demo-1001","quantity":2,"status":"created"}""")
{
    MessageId = "demo-1001",
    ContentType = "application/json",
    Subject = "order-created",
    ApplicationProperties = { ["region"] = "west" }
});

await using var receiver = client.CreateReceiver("orders");
var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10))
    ?? throw new TimeoutException("No message received within 10 seconds.");

Console.WriteLine($"Received {message.MessageId}: {message.Body}");
await receiver.CompleteMessageAsync(message);
```

Run it with `dotnet run`:

```text
Received demo-1001: {"orderId":"demo-1001","quantity":2,"status":"created"}
```

The same development connection string works with other [tested SDKs](docs/compatibility.md#sdks). For HTTP administration clients, use `Endpoint=sb://localhost:5300;`.

## Explore messages in Explorer

Explorer is an offline Blazor app sharing the administration port with the [local JSON API](docs/management-api.md). It is enabled on loopback by default.

- **Peek & inspect:** select **Entities → orders** to browse messages without locking them and inspect bodies, properties, lifecycle state, or raw bytes.
- **Send & preview:** compose synthetic text, JSON, or XML messages with headers, typed properties, schedules, templates, and topic-routing previews.
- **Receive & recover:** lock and settle deliveries, inspect or redrive dead letters, and search, export, or delete selected rows.
- **Diagnostics:** open **Activity** for recent transitions and connections, or **Metrics** for local rates and depths.

Set `SERVICEBUSLITE_UI_ENABLED=false` to disable Explorer, its WebSocket endpoint, and the management API. See the [Explorer guide](docs/management-ui.md), [diagnostic workflows](docs/diagnostic-workflows.md) (including topic-routing previews with [samples/Config.json](samples/Config.json)), and [browser safety](docs/browser-safety.md).

## Configuration

| Environment variable | Default | Purpose |
|---|---|---|
| `SERVICEBUSLITE_METADATA_PATH` | *(in-memory)* | SQLite file path in an existing writable directory to persist entities, rules, messages, schedules, dead letters, and locks. Run one broker per file. |
| `SERVICEBUSLITE_CONFIG_PATH` | *(none)* | Startup topology file (see [samples/Config.json](samples/Config.json)). Adds missing queues; loads topics, subscriptions, and [rules](docs/filters.md) at every startup. |
| `SERVICEBUSLITE_AMQP_PORT` | `5672` | Loopback AMQP listener port (`127.0.0.1`). |
| `SERVICEBUSLITE_ADMIN_PORT` | `5300` | Loopback HTTP administration and Explorer port (`127.0.0.1`). |
| `SERVICEBUSLITE_ADMIN_HTTPS_PEM` | *(off)* | Serve [administration and Explorer over HTTPS](docs/https.md) on the same port using a PEM certificate and private key. |
| `SERVICEBUSLITE_UI_ENABLED` | `true` *(loopback)* | Set `false` to disable Explorer and `/$explorer/api/v1`. Defaults off on [container binds](docs/docker.md). |
| `SERVICEBUSLITE_TLS_CERT_PATH` | *(off)* | PEM certificate path to enable `amqps` (with optional `SERVICEBUSLITE_TLS_KEY_PATH` and `SERVICEBUSLITE_TLS_KEY_PASSWORD`). |
| `SERVICEBUSLITE_SAS_POLICIES_PATH` | *(off)* | JSON policy file for AMQP HMAC-SHA256 SAS validation; requires TLS and `SERVICEBUSLITE_SAS_NAMESPACE_HOST`. See [TLS and SAS](docs/tls-and-sas.md). |
| `SERVICEBUSLITE_OTEL_ENABLED` | `false` | Export traces and metrics via OTLP (`OTEL_EXPORTER_OTLP_ENDPOINT`). See [telemetry](docs/telemetry.md). |
| `SERVICEBUSLITE_OPERATION_LOGS` | `false` | Emit redacted JSON operation logs to stdout. See [operation logs](docs/telemetry.md#operation-logs). |
| `SERVICEBUSLITE_PROMETHEUS_ENABLED` | `false` | Expose Prometheus scraping at `/metrics` independently of OTLP. |

Entity settings (default TTL, lock duration, max delivery count, dead-lettering on expiry) apply at runtime; existing messages and locks keep their original deadlines after an update.

## Other ways to run locally

- **Embedded integration tests:** [ServiceBusLite.Testing](docs/testing.md) starts isolated brokers with dynamic loopback ports, real Azure SDK clients and optional SQLite persistence.
- **Local container:** build and run locally with [Docker](docs/docker.md) (no public image yet).
- **Local .NET tool:** pack and install from a local feed using the [.NET tool guide](docs/dotnet-tool.md).
- **Aspire:** use the [Aspire hosting resource](src/ServiceBusLite.Aspire.Hosting/README.md) or try the [Aspire orders sample](samples/Aspire/README.md).

## Why build this?

The official Azure Service Bus emulator imposes fixed quotas that get in the way of realistic tests and discards state on restart. `servicebus-lite` provides a drop-in local endpoint that:

- works with official SDKs (.NET, Python, JavaScript, Java, Go) over AMQP 1.0 TCP using `UseDevelopmentEmulator=true`
- declares entities via `Config.json` or manages them through official administration clients
- serves one local namespace with no fixed count limits on entities, subscriptions, filters, or connections
- persists state in SQLite or runs purely in memory as a single process with no external database

## Out of scope

- Production use, SLAs, high availability, geo-disaster recovery
- Partitioned entities, JMS, AMQP over WebSockets
- Microsoft Entra ID / RBAC, virtual networks, remote Azure namespaces, ARM management plane

See [docs/scope.md](docs/scope.md) for the full feature matrix and quota policy.

## Documentation

- [Compatibility matrix](docs/compatibility.md#sdks) — tested SDKs, frameworks, Azure differences, and protocol limits
- [Migration guide](docs/migration.md) — move from Microsoft's emulator and troubleshoot setup
- [Scope](docs/scope.md) and [Roadmap](docs/roadmap.md) — supported features, non-goals, and next steps
- [Explorer guide](docs/management-ui.md) and [Diagnostic workflows](docs/diagnostic-workflows.md) — UI inspection, routing previews, replay, and cleanup
- [Local JSON API](docs/management-api.md) and [Browser safety](docs/browser-safety.md) — scripted endpoints and trust boundaries
- [Filters](docs/filters.md), [Duplicate detection](docs/duplicate-detection.md), and [Local TLS and SAS](docs/tls-and-sas.md)
- [Telemetry](docs/telemetry.md) — redacted operation logs, OTLP, and Prometheus
- [Azure Functions](docs/functions.md) — isolated worker Service Bus trigger guide
- [Local Docker](docs/docker.md), [.NET tool](docs/dotnet-tool.md), and [Aspire hosting](src/ServiceBusLite.Aspire.Hosting/README.md)

## Contributing, security, and conduct

Run `dotnet test -c Release` from the repository root to verify the solution. See [CONTRIBUTING.md](CONTRIBUTING.md) for development checks, commit signing, and the [architecture and clean-room policy](docs/design/architecture.md). See [SECURITY.md](SECURITY.md) for vulnerability reporting and local safety limits, and [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md) for community expectations.

## Licence

Service Bus Lite is licensed under the [Apache License, Version 2.0](LICENSE). See [THIRD-PARTY-NOTICES.md](THIRD-PARTY-NOTICES.md) for bundled components and dependency inventories.
