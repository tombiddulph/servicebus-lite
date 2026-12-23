# servicebus-lite

[![Test](https://github.com/tombiddulph/servicebus-lite/actions/workflows/test.yml/badge.svg)](https://github.com/tombiddulph/servicebus-lite/actions/workflows/test.yml)
[![Docs](https://github.com/tombiddulph/servicebus-lite/actions/workflows/docs.yml/badge.svg)](https://github.com/tombiddulph/servicebus-lite/actions/workflows/docs.yml)
[![Release](https://img.shields.io/github/v/release/tombiddulph/servicebus-lite?include_prereleases&label=release)](https://github.com/tombiddulph/servicebus-lite/releases)
[![NuGet](https://img.shields.io/nuget/vpre/ServiceBusLite?label=nuget)](https://www.nuget.org/packages/ServiceBusLite)
[![Docker Hub](https://img.shields.io/docker/v/tombiddulph/servicebus-lite?sort=semver&label=docker)](https://hub.docker.com/r/tombiddulph/servicebus-lite)
[![License](https://img.shields.io/github/license/tombiddulph/servicebus-lite)](LICENSE)

A lightweight, clean-room Azure Service Bus emulator for local development and testing. Run a single process with in-memory or SQLite storage, connect with official Azure Service Bus SDKs, and inspect traffic in the built-in offline Explorer — with no Azure subscription, SQL Server, or fixed entity quotas.

- **Drop-in official SDK support:** works over AMQP 1.0 TCP with .NET, Python, JavaScript, Java, Go, and Rust using standard `UseDevelopmentEmulator=true` connection strings.
- **No artificial quotas:** one local namespace with no fixed caps on queues, topics, subscriptions, filters, or concurrent connections.
- **Optional persistence:** run in memory for fast resets or point at a SQLite file to keep entities, rules, messages, schedules, and dead letters across restarts.
- **Offline Explorer & API:** browse, send, settle, preview topic routing, and recover dead letters locally with zero CDN assets.
- **Flexible local hosting:** run from source, as a [.NET tool](docs/dotnet-tool.md), in [Docker](docs/docker.md), with [Aspire](src/ServiceBusLite.Aspire.Hosting/README.md), or in-process in tests via [ServiceBusLite.Testing](docs/testing.md).

![Service Bus Lite Explorer showing a synthetic orders queue with a selected JSON message](docs/images/explorer-orders.png)

> **Development preview:** By default, AMQP (`127.0.0.1:5672`) and HTTP administration (`127.0.0.1:5300`) bind to loopback without credential validation. Use synthetic data only on a trusted local machine — see [SECURITY.md](SECURITY.md). This independent project is not affiliated with or endorsed by Microsoft.

## Quick start

Start the broker using the published `0.1.0-preview.2` .NET tool or container image (no Azure account or external database needed).

### 1. Start the broker

**Option A — .NET tool (NuGet.org, requires the [.NET 11 SDK](global.json)):**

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

Open [Explorer](http://127.0.0.1:5300/$explorer/) in a browser with WebSockets enabled, or connect an SDK client. Press `Ctrl+C` to stop (in-memory state is discarded on shutdown).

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

The same connection string works across all [tested SDKs](docs/compatibility.md#sdks). For HTTP administration clients, use `Endpoint=sb://localhost:5300;`.

## Published packages and ways to run

| Mode | Package / image (`0.1.0-preview.2`) | Best for | Guide |
|---|---|---|---|
| **.NET tool** | `ServiceBusLite` on NuGet.org (`dnx ServiceBusLite@0.1.0-preview.2`) | Running locally without Docker | [.NET tool guide](docs/dotnet-tool.md) |
| **Docker container** | `ghcr.io/tombiddulph/servicebus-lite:0.1.0-preview.2` · `tombiddulph/servicebus-lite:0.1.0-preview.2` | Linux AMD64/ARM64 local dev and CI | [Docker guide](docs/docker.md) |
| **In-process test host** | `ServiceBusLite.Testing` on NuGet.org | Fast, isolated .NET integration tests with dynamic ports and virtual time | [ServiceBusLite.Testing](docs/testing.md) |
| **Aspire hosting** | `ServiceBusLite.Aspire.Hosting` on NuGet.org | Wiring the broker into a local Aspire AppHost and dashboard | [Aspire hosting](src/ServiceBusLite.Aspire.Hosting/README.md) · [Orders sample](samples/Aspire/README.md) |

Checksum manifests (`SHA256SUMS`, `multiarch.json`) are attached to each [GitHub release](https://github.com/tombiddulph/servicebus-lite/releases).

## Built-in Explorer

Explorer is an offline Blazor UI served alongside the [local JSON API](docs/management-api.md) on the administration port (enabled on loopback by default):

- **Peek & inspect:** browse messages without locking them and view bodies, properties, lifecycle state, or raw bytes.
- **Send & preview:** compose text, JSON, or XML messages with typed properties, schedules, templates, and topic-routing previews.
- **Receive & recover:** lock and settle deliveries, redrive dead letters, and search, export, or delete selected rows.
- **Diagnostics:** monitor recent transitions and connections in **Activity**, or local rates and queue depths in **Metrics**.

Set `SERVICEBUSLITE_UI_ENABLED=false` to disable Explorer, its WebSocket endpoint, and the JSON API. See the [Explorer guide](docs/management-ui.md), [diagnostic workflows](docs/diagnostic-workflows.md) (including topic-routing previews with [samples/Config.json](samples/Config.json)), and [browser safety](docs/browser-safety.md).

## Configuration

| Environment variable | Default | Purpose |
|---|---|---|
| `SERVICEBUSLITE_METADATA_PATH` | *(in-memory)* | SQLite file path in an existing writable directory to persist entities, rules, messages, schedules, dead letters, and locks. Run one broker per file. |
| `SERVICEBUSLITE_SQLITE_SYNCHRONOUS` | `NORMAL` | WAL sync mode for SQLite: `NORMAL` syncs at checkpoints (may lose recent commits after an OS crash or power loss); `FULL` syncs every commit. |
| `SERVICEBUSLITE_CONFIG_PATH` | *(none)* | Startup topology file (see [samples/Config.json](samples/Config.json)). Seeds missing queues; loads topics, subscriptions, and [rules](docs/filters.md) on every startup. |
| `SERVICEBUSLITE_AMQP_PORT` | `5672` | Loopback AMQP listener port (`127.0.0.1`). |
| `SERVICEBUSLITE_ADMIN_PORT` | `5300` | Loopback HTTP administration and Explorer port (`127.0.0.1`). |
| `SERVICEBUSLITE_ADMIN_HTTPS_PEM` | *(off)* | Serve [administration and Explorer over HTTPS](docs/https.md) on the admin port using a PEM certificate and key. |
| `SERVICEBUSLITE_UI_ENABLED` | `true` *(loopback)* | Set `false` to disable Explorer and `/$explorer/api/v1`. Defaults off on [container binds](docs/docker.md). |
| `SERVICEBUSLITE_TLS_CERT_PATH` | *(off)* | PEM certificate path to enable `amqps` (with optional `SERVICEBUSLITE_TLS_KEY_PATH` and `SERVICEBUSLITE_TLS_KEY_PASSWORD`). |
| `SERVICEBUSLITE_SAS_POLICIES_PATH` | *(off)* | JSON policy file for AMQP HMAC-SHA256 SAS validation; requires TLS and `SERVICEBUSLITE_SAS_NAMESPACE_HOST`. See [TLS and SAS](docs/tls-and-sas.md). |
| `SERVICEBUSLITE_IDENTITY_PORT` and `SERVICEBUSLITE_IDENTITY_HEADER` | *(off)* | Experimental [synthetic managed identity](docs/managed-identity.md) for local .NET messaging. Requires loopback AMQPS and excludes SAS policies. |
| `SERVICEBUSLITE_OTEL_ENABLED` | `false` | Export traces and metrics via OTLP (`OTEL_EXPORTER_OTLP_ENDPOINT`). See [telemetry](docs/telemetry.md). |
| `SERVICEBUSLITE_OPERATION_LOGS` | `false` | Emit redacted JSON operation logs to stdout. See [operation logs](docs/telemetry.md#operation-logs). |
| `SERVICEBUSLITE_PROMETHEUS_ENABLED` | `false` | Expose Prometheus scraping at `/metrics` independently of OTLP. |

Runtime entity setting changes (default TTL, lock duration, max delivery count, dead-lettering on expiry) apply to new messages and locks; existing deadlines stay unchanged.

## Out of scope

- Production use, SLAs, high availability, or geo-disaster recovery
- Partitioned entities, JMS, and AMQP over WebSockets
- Microsoft Entra ID / RBAC, virtual networks, remote Azure namespaces, and ARM management plane

See [docs/scope.md](docs/scope.md) for the full feature matrix and quota policy.

## Documentation

Browse the hosted documentation site at [tombiddulph.github.io/servicebus-lite](https://tombiddulph.github.io/servicebus-lite/), or jump straight to a guide:

| Area | Guides |
|---|---|
| **Compatibility & migration** | [Compatibility matrix](docs/compatibility.md#sdks) · [Migration guide](docs/migration.md) · [Scope](docs/scope.md) · [Roadmap](docs/roadmap.md) |
| **Explorer & API** | [Explorer guide](docs/management-ui.md) · [Diagnostic workflows](docs/diagnostic-workflows.md) · [Local JSON API](docs/management-api.md) · [Browser safety](docs/browser-safety.md) |
| **Broker features** | [Filters](docs/filters.md) · [Duplicate detection](docs/duplicate-detection.md) · [Local TLS and SAS](docs/tls-and-sas.md) · [HTTPS administration](docs/https.md) · [Synthetic managed identity](docs/managed-identity.md) · [Telemetry](docs/telemetry.md) |
| **Hosting & frameworks** | [In-process testing](docs/testing.md) · [Docker](docs/docker.md) · [.NET tool](docs/dotnet-tool.md) · [Aspire hosting](src/ServiceBusLite.Aspire.Hosting/README.md) · [Azure Functions](docs/functions.md) |

## Contributing, security, and licence

Run `dotnet test -c Release` from the repository root to verify the solution. See [CONTRIBUTING.md](CONTRIBUTING.md) for development checks, commit signing, and the [architecture and clean-room policy](docs/design/architecture.md). Report vulnerabilities privately via [SECURITY.md](SECURITY.md) and follow [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md).

Licensed under the [Apache License, Version 2.0](LICENSE). See [THIRD-PARTY-NOTICES.md](THIRD-PARTY-NOTICES.md) for bundled components and dependency inventories.
