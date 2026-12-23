# servicebus-lite

A lightweight, clean-room Azure Service Bus emulator for local development and testing. Run a single process with in-memory or SQLite storage, connect with official Azure Service Bus SDKs, and inspect traffic in the built-in offline Explorer — with no Azure subscription, SQL Server, or fixed entity quotas.

- **Drop-in official SDK support:** works over AMQP 1.0 TCP with .NET, Python, JavaScript, Java, Go, and Rust using standard `UseDevelopmentEmulator=true` connection strings.
- **No artificial quotas:** one local namespace with no fixed caps on queues, topics, subscriptions, filters, or concurrent connections.
- **Optional persistence:** run in memory for fast resets or point at a SQLite file to keep entities, rules, messages, schedules, and dead letters across restarts.
- **Offline Explorer & API:** browse, send, settle, preview topic routing, and recover dead letters locally with zero CDN assets.
- **Flexible local hosting:** run from source, as a [.NET tool](dotnet-tool.md), in [Docker](docker.md), with [Aspire](aspire-tool.md), or in-process in tests via [ServiceBusLite.Testing](testing.md).

![Service Bus Lite Explorer showing a synthetic orders queue with a selected JSON message](images/explorer-orders.png)

> [!WARNING]
> **Development preview:** By default, AMQP (`127.0.0.1:5672`) and HTTP administration (`127.0.0.1:5300`) bind to loopback without credential validation. Use synthetic data only on a trusted local machine — see [SECURITY.md](../SECURITY.md). This independent project is not affiliated with or endorsed by Microsoft.

## Quick start

Start the broker using the published `0.1.0-preview.2` .NET tool or container image (no Azure account or external database needed).

### 1. Start the broker

**Option A — .NET tool (NuGet.org, requires the [.NET 11 SDK](../global.json)):**

```sh
dnx ServiceBusLite@0.1.0-preview.2
```

Or install globally:

```sh
dotnet tool install -g ServiceBusLite --version 0.1.0-preview.2
servicebus-lite
```

**Option B — Docker (Linux AMD64 and ARM64):**

```sh
docker run --rm --name servicebus-lite \
  -e SERVICEBUSLITE_CONTAINER_BIND=true \
  -e SERVICEBUSLITE_UI_ENABLED=true \
  -p 127.0.0.1:5672:5672 -p 127.0.0.1:5300:5300 \
  ghcr.io/tombiddulph/servicebus-lite:0.1.0-preview.2
```

Also mirrored on Docker Hub as `tombiddulph/servicebus-lite:0.1.0-preview.2`. Omit `-e SERVICEBUSLITE_UI_ENABLED=true` to run without Explorer.

**Option C — From source:**

```sh
dotnet run --project src/ServiceBusLite
```

```text
AMQP ready on 127.0.0.1:5672. HTTP administration on 127.0.0.1:5300. Message storage: in-memory.
Explorer: http://127.0.0.1:5300/$explorer/
```

Startup creates a default `orders` queue when no config file is specified, and `/health` returns `{"ready":true}` (HTTP 200) once AMQP is listening:

```sh
curl -fsS http://127.0.0.1:5300/health
```

Open `http://127.0.0.1:5300/$explorer/` in a browser with WebSockets enabled, or connect an SDK client. Press `Ctrl+C` to stop (in-memory state is discarded on shutdown).

### 2. Send and receive with the .NET SDK

In a scratch directory outside this repository:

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

Run `dotnet run`:

```text
Received demo-1001: {"orderId":"demo-1001","quantity":2,"status":"created"}
```

The same connection string works across all [tested SDKs](compatibility.md#sdks). For HTTP administration clients, use `Endpoint=sb://localhost:5300;`.

## Published packages and images

All prebuilt artefacts for `0.1.0-preview.2` are published from the same commit (checksum manifests are on the [GitHub release](https://github.com/tombiddulph/servicebus-lite/releases)):

| Artefact | Where to get it | Guide |
| --- | --- | --- |
| **.NET tool** | `dnx ServiceBusLite@0.1.0-preview.2` · `dotnet tool install -g ServiceBusLite --version 0.1.0-preview.2` | [.NET tool](dotnet-tool.md) |
| **Docker image** | `ghcr.io/tombiddulph/servicebus-lite:0.1.0-preview.2` · `tombiddulph/servicebus-lite:0.1.0-preview.2` | [Docker](docker.md) |
| **In-process test host** | `dotnet add package ServiceBusLite.Testing --version 0.1.0-preview.2` | [In-process testing](testing.md) |
| **Aspire hosting** | `dotnet add package ServiceBusLite.Aspire.Hosting --version 0.1.0-preview.2` | [Aspire hosting](../src/ServiceBusLite.Aspire.Hosting/README.md) |

## Documentation map

| Area | Guides |
| --- | --- |
| **Compatibility & migration** | [SDK compatibility](compatibility.md) · [Migration & troubleshooting](migration.md) · [Scope](scope.md) · [Roadmap](roadmap.md) |
| **Explorer & API** | [Explorer guide](management-ui.md) · [Diagnostic workflows](diagnostic-workflows.md) · [Local JSON API](management-api.md) · [Browser safety](browser-safety.md) |
| **Broker features** | [Filters & SQL rules](filters.md) · [Duplicate detection](duplicate-detection.md) · [Local TLS & SAS](tls-and-sas.md) · [HTTPS administration](https.md) · [Synthetic managed identity](managed-identity.md) · [Telemetry](telemetry.md) |
| **Hosting & frameworks** | [In-process testing](testing.md) · [.NET tool](dotnet-tool.md) · [Docker](docker.md) · [Aspire hosting](aspire-tool.md) · [Azure Functions](functions.md) |
| **Design & maintainers** | [Architecture](design/architecture.md) · [Message lifecycle](design/message-lifecycle.md) · [Native ARM64 verification](maintainers/arm64.md) · [Release runbook](maintainers/release-runbook.md) |
