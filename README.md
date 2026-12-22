# servicebus-lite

A local, clean-room Azure Service Bus emulator for development and testing.
Run a single process with in-memory storage or SQLite, then use your existing
AMQP client or the built-in offline Explorer. No Azure subscription or SQL
Server is required. This independent project is not affiliated with or endorsed by Microsoft.

![Service Bus Lite Explorer showing a synthetic orders queue with a selected JSON message](docs/images/explorer-orders.png)

**Status: development preview.** The executable serves AMQP on `127.0.0.1:5672` and HTTP administration on `127.0.0.1:5300`. It accepts development credentials without validating them. Use synthetic data only on a local, trusted machine.

## Requirements

- A stable [.NET 11 SDK](global.json) compatible with `global.json`.
- Optional: [Docker](docs/docker.md) to build and run the local container.
- No Azure account, SQL Server, or telemetry collector is needed. The Explorer loads no CDN assets.

## Quick start

From the repository root, start the broker:

```sh
dotnet run --project src/ServiceBusLite
```

When startup completes, it prints the local endpoints:

```text
AMQP ready on 127.0.0.1:5672. HTTP administration on 127.0.0.1:5300. Message storage: in-memory.
Explorer: http://127.0.0.1:5300/$explorer/
```

In another terminal, check readiness:

```sh
curl -fsS http://127.0.0.1:5300/health
```

It returns `{"ready":true}` (HTTP 200) when AMQP is listening. Open [Explorer](http://127.0.0.1:5300/$explorer/) with WebSockets enabled in your browser. Without a configuration file, startup creates the `orders` queue. Stop the broker with Ctrl+C; in-memory data is discarded on shutdown.

### Send and receive with the .NET SDK

This example was tested with .NET 11 and `Azure.Messaging.ServiceBus` 7.21.0 against a fresh broker. Keep the broker running. In another terminal, start in a scratch directory outside the repository:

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

Run it:

```sh
dotnet run
```

Expected output:

```text
Received demo-1001: {"orderId":"demo-1001","quantity":2,"status":"created"}
```

The example sends one JSON message to `orders`, receives the next available message in peek-lock mode, and completes it. Start from a fresh broker so no earlier message is received first. The same development connection string works with other [tested SDKs](docs/compatibility.md#sdks). For the HTTP administration client, use the same placeholder credentials with `Endpoint=sb://localhost:5300;`.

## Explore messages in Explorer

Explorer is an offline Blazor app that shares the administration port with the [local JSON API](docs/management-api.md). It is enabled on loopback by default and needs no CDN or Azure connection.

- Select **Entities → orders**. **Peek** lists messages without consuming or locking them. Choose a sequence number to inspect its body, system properties, application properties, lifecycle, or raw bytes.
- Choose **Send message** to compose synthetic text, JSON, or XML with headers, typed application properties, scheduling, templates, and batch options. **Preview** checks the generated message and simulates topic routing before publishing.
- Choose **Receive messages** to lock and settle deliveries. Dead letters can be inspected, copied, or moved with explicit confirmation. **Search and export messages** and **Delete messages** act on the checked rows with scoped confirmations.
- Open **Activity** for recent transitions and AMQP connections, or **Metrics** for local rates and depths. Diagnostic history is bounded, metadata-only by default, and lost on restart.

Explorer and the local JSON API use privileged broker operations and can change or delete data. Anyone who can reach the ports can use them. Keep the listeners on loopback and set `SERVICEBUSLITE_UI_ENABLED=false` to disable Explorer, its WebSocket endpoint, and the management API. See the [Explorer walkthrough](docs/management-ui.md) and [browser trust boundary](docs/browser-safety.md).

![Service Bus Lite Explorer showing a synthetic event routed to the events/west subscription with the added routed=yes property](docs/images/explorer-routing.png)

### Try topic routing

The [sample configuration](samples/Config.json) declares the `orders` queue and an `events` topic with `all` and `west` subscriptions. Stop the first broker and start it with the sample configuration:

```sh
SERVICEBUSLITE_CONFIG_PATH="$PWD/samples/Config.json" dotnet run --project src/ServiceBusLite
```

Open **Entities → events → Send message → Properties**, add a string application property named `region` with value `west`, and choose **Preview → Preview routing**. The preview predicts one copy for `all` and one for `west`; `west` also gets `routed = yes` from its SQL action. Send the message and inspect both subscriptions to compare. Topics, subscriptions, and rules loaded from `Config.json` are read-only for administration; messaging still works. See the [routing walkthrough](docs/management-ui.md#try-topic-routing) for details.

## Configuration

- **Storage:** In-memory by default. Set `SERVICEBUSLITE_METADATA_PATH` to a SQLite file in an existing writable directory to retain SDK-created entities, rules, messages, schedules, dead letters, and locks across restarts. Keep the database and its WAL sidecars together, and run one emulator per file.
- **Startup configuration:** Set `SERVICEBUSLITE_CONFIG_PATH` to a file like [samples/Config.json](samples/Config.json) to declare queues, topics, and subscriptions. Startup validates the file and adds missing queues in one transaction; existing queue definitions take precedence. Topics, subscriptions, and rules are loaded at every startup and support [correlation and SQL rules](docs/filters.md).
- **Ports:** Both listeners bind to `127.0.0.1` by default. `SERVICEBUSLITE_AMQP_PORT` and `SERVICEBUSLITE_ADMIN_PORT` choose different loopback ports. Container binds require [explicit opt-in](docs/docker.md).
- **Entity settings:** Default TTL, lock duration, maximum delivery count, and dead-lettering on expiration apply at runtime. Existing messages and locks retain their original deadlines after a settings update.
- **Local TLS and SAS validation:** Optional and off by default. Configure `SERVICEBUSLITE_TLS_CERT_PATH` (plus optional key path and password), `SERVICEBUSLITE_SAS_POLICIES_PATH`, and the expected `SERVICEBUSLITE_SAS_NAMESPACE_HOST` with synthetic credentials to require `amqps` and validate HMAC-SHA256 SAS tokens. See [local TLS and SAS validation](docs/compatibility.md#local-tls-and-sas-validation) for policy format, fail-closed rules, and limitations. HTTP administration remains plaintext and unauthenticated.
- **Telemetry and logs:** [OpenTelemetry](docs/telemetry.md) is off by default. Set `SERVICEBUSLITE_OTEL_ENABLED=true` to export traces and metrics to an OTLP collector, and set `OTEL_EXPORTER_OTLP_ENDPOINT` to choose the endpoint. For redacted JSON operation lines on stdout without a collector, set `SERVICEBUSLITE_OPERATION_LOGS=true`. See [operation logs](docs/telemetry.md#operation-logs).
- **Prometheus:** Set `SERVICEBUSLITE_PROMETHEUS_ENABLED=true` to enable scraping at `/metrics` independently of OTLP export.

## Other ways to run locally

- **Local container:** Follow the [local Docker build and run instructions](docs/docker.md). No public image is published yet; publish ports on loopback only.
- **Local .NET tool:** Follow the [.NET tool instructions](docs/dotnet-tool.md) to build, install, and run the package from a local feed.
- **Aspire:** Use the [Aspire hosting resource](src/ServiceBusLite.Aspire.Hosting/README.md) or the [Aspire orders sample](samples/Aspire/README.md) to trace and recover a failed order.

## Why build this?

The official Azure Service Bus emulator is a useful development tool, but it imposes quotas that get in the way of realistic tests and it does not persist state across restarts. `servicebus-lite` aims to be a drop-in local endpoint for day-to-day development that:

- works with the official SDKs (`.NET`, Python, JavaScript, Java, Go) over AMQP 1.0 TCP using `UseDevelopmentEmulator=true` connection strings
- lets you declare entities in a config file or manage them with the official administration clients
- supports one local namespace with no fixed count limits on entities, subscriptions, filters, or concurrent connections
- persists messages and entities across restarts with SQLite or runs purely in memory
- runs as a single process with no external database

## Out of scope

- production use, SLAs, high availability, geo-disaster recovery
- partitioned entities
- JMS
- AMQP over WebSockets
- Microsoft Entra ID / RBAC, virtual network, managing remote Azure namespaces
- management-plane Azure Resource Manager integration

See [docs/scope.md](docs/scope.md) for the detailed feature matrix.

## Documentation

- [Compatibility matrix](docs/compatibility.md#sdks) — tested SDK versions, scenarios, platforms, and limitations
- [Explorer walkthrough](docs/management-ui.md) — local UI workflows, diagnostics, and Aspire hosting
- [Local JSON API](docs/management-api.md) — scripted inspection, send, receive, and recovery
- [Migration guide](docs/migration.md) — move from Microsoft's emulator and troubleshoot setup
- [Filters](docs/filters.md) — supported correlation and SQL rule subset
- [Local Docker](docs/docker.md), [.NET tool](docs/dotnet-tool.md), and [Aspire hosting](src/ServiceBusLite.Aspire.Hosting/README.md)
- [Architecture](docs/architecture.md) — components and clean-room policy
- [Message lifecycle](docs/message-lifecycle.md) — delivery, settlement, and recovery contract
- [Scope](docs/scope.md) — in-scope features, explicit non-goals, and quota policy
- [Roadmap](docs/roadmap.md) — priorities, milestones, and release criteria
- [Telemetry](docs/telemetry.md) — redacted operation logs, OTLP, and Prometheus
- [Functions](docs/functions.md) — isolated Azure Functions Service Bus trigger probe

## Contributing, security, and conduct

Run `dotnet test -c Release` from the repository root to check the solution. See [Contributing](CONTRIBUTING.md) for SDK checks, signing, and clean-room requirements, [Security](SECURITY.md) for private vulnerability reporting and local safety limits, and the [Code of Conduct](CODE_OF_CONDUCT.md) for community expectations.

## License

Service Bus Lite is licensed under the [Apache License, Version 2.0](LICENSE). See [third-party notices](THIRD-PARTY-NOTICES.md) for bundled components and dependency inventories.
