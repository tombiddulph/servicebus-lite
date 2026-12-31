# servicebus-lite

> **[Service Bus Lite 0.2.0](https://github.com/tombiddulph/servicebus-lite/releases/tag/v0.2.0)** — [Download the native broker](docs/native-binaries.md) for Windows, Linux, or Apple Silicon macOS, or read the [release notes](docs/release-notes/0.2.0.md).

[![Test](https://github.com/tombiddulph/servicebus-lite/actions/workflows/test.yml/badge.svg)](https://github.com/tombiddulph/servicebus-lite/actions/workflows/test.yml)
[![Docs](https://github.com/tombiddulph/servicebus-lite/actions/workflows/docs.yml/badge.svg)](https://github.com/tombiddulph/servicebus-lite/actions/workflows/docs.yml)
[![Release](https://img.shields.io/github/v/release/tombiddulph/servicebus-lite?label=release)](https://github.com/tombiddulph/servicebus-lite/releases/latest)
[![NuGet](https://img.shields.io/nuget/v/ServiceBusLite?label=nuget)](https://www.nuget.org/packages/ServiceBusLite)
[![Docker Hub](https://img.shields.io/docker/v/tombiddulph/servicebus-lite?sort=semver&label=docker)](https://hub.docker.com/r/tombiddulph/servicebus-lite)
[![License](https://img.shields.io/github/license/tombiddulph/servicebus-lite)](LICENSE)

A lightweight, clean-room Azure Service Bus emulator for local development and testing. Run a headless broker with in-memory or SQLite storage, connect with official Azure Service Bus SDKs, and inspect traffic in a separate offline Blazor Explorer — with no Azure subscription, SQL Server, or fixed entity quotas.

- **Official SDKs:** AMQP 1.0 TCP support for .NET, Python, JavaScript, Java, Go, and Rust using standard `UseDevelopmentEmulator=true` connection strings.
- **No artificial quotas:** One local namespace without fixed caps on queues, topics, subscriptions, filters, or connections.
- **In-memory or SQLite:** Instant resets in memory, or point at a SQLite file to keep entities, rules, messages, schedules, and dead letters across restarts.
- **Offline Explorer & JSON API:** Separate Blazor UI to browse, send, settle, preview routing, inspect [dependencies](docs/dependencies.md), and recover dead letters with zero CDN assets.
- **Read-only [MCP server](docs/mcp.md):** Let a coding agent inspect queues, explain SQL routing rules, and diagnose dead letters without consuming messages.
- **Flexible hosting:** [Native downloads](docs/native-binaries.md), [Docker](docs/docker.md), [.NET tool](docs/dotnet-tool.md), [Aspire](docs/aspire.md), [Testcontainers](docs/testcontainers.md), or in-process tests with [ServiceBusLite.Testing](docs/testing.md).

![Service Bus Lite Explorer showing a synthetic orders queue with a selected JSON message](docs/images/explorer-orders.png)

> **Local development only:** Listeners bind to loopback (`127.0.0.1:5672` AMQP, `127.0.0.1:5300` HTTP admin) without credential validation. Use synthetic data on a trusted local machine — see [SECURITY.md](SECURITY.md). This independent project is not affiliated with or endorsed by Microsoft.

## Quick start

### 1. Start the broker

Pick one option:

- **.NET tool** (requires the [.NET 11 SDK](global.json)):

  ```bash
  dnx ServiceBusLite@0.2.0
  ```

  Using `0.3.0-preview.2`? The [.NET tool's terminal dashboard](docs/dotnet-tool.md#terminal-dashboard) shows live counts and lets you inspect messages and dead letters.

- **Docker** (Linux AMD64 and ARM64; also on Docker Hub as `tombiddulph/servicebus-lite:0.2.0`):

  **Bash**

  ```bash
  docker run --rm --name servicebus-lite \
    -e SERVICEBUSLITE_CONTAINER_BIND=true \
    -p 127.0.0.1:5672:5672 -p 127.0.0.1:5300:5300 \
    ghcr.io/tombiddulph/servicebus-lite:0.2.0
  ```

  **PowerShell**

  ```pwsh
  docker run --rm --name servicebus-lite `
    -e SERVICEBUSLITE_CONTAINER_BIND=true `
    -p 127.0.0.1:5672:5672 -p 127.0.0.1:5300:5300 `
    ghcr.io/tombiddulph/servicebus-lite:0.2.0
  ```

- **Native binary** (no .NET or Docker required): download the Windows, Linux, or Apple Silicon macOS archive from the [native downloads guide](docs/native-binaries.md).
- **From source:** `dotnet run --project src/ServiceBusLite.Native`

Startup creates a default `orders` queue when no config file is set. Check readiness:

**Bash**

```bash
curl -fsS http://127.0.0.1:5300/health
```

**PowerShell**

```pwsh
Invoke-RestMethod http://127.0.0.1:5300/health
```

### 2. Send and receive (.NET SDK)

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

See [Getting started](docs/index.md) for the full walkthrough, starting [Explorer](docs/management-ui.md), and connecting [MCP](docs/mcp.md).

## Packages and images

| Mode | Package / image (`0.2.0`) | Guide |
| --- | --- | --- |
| **.NET tool** | `ServiceBusLite` on NuGet.org (`dnx ServiceBusLite@0.2.0`) | [.NET tool](docs/dotnet-tool.md) |
| **Docker** | `ghcr.io/tombiddulph/servicebus-lite:0.2.0` · `tombiddulph/servicebus-lite:0.2.0` | [Docker](docs/docker.md) |
| **Native binary** | Windows, Linux, and Apple Silicon macOS archives | [Native downloads](docs/native-binaries.md) |
| **Explorer** | Portable Explorer ZIP · `ghcr.io/tombiddulph/servicebus-lite-explorer:0.2.0` | [Explorer guide](docs/management-ui.md) |
| **MCP server** | `ServiceBusLite.Mcp` on NuGet.org | [MCP guide](docs/mcp.md) |
| **In-process tests** | `ServiceBusLite.Testing` on NuGet.org | [Testing guide](docs/testing.md) |
| **Testcontainers** | `ServiceBusLite.Testcontainers` (next release; pack from source until published) | [Testcontainers guide](docs/testcontainers.md) |
| **Aspire** | `ServiceBusLite.Aspire.Hosting` on NuGet.org | [Aspire guide](docs/aspire.md) |

## Documentation

Browse the hosted site at [tombiddulph.github.io/servicebus-lite](https://tombiddulph.github.io/servicebus-lite/) or jump straight to a guide:

| Area | Guides |
| --- | --- |
| **Setup & config** | [Getting started](docs/index.md) · [Configuration](docs/configuration.md) · [Migration & troubleshooting](docs/migration.md) · [Scope](docs/scope.md) · [Roadmap](docs/roadmap.md) |
| **Explorer, MCP & API** | [Explorer guide](docs/management-ui.md) · [Dependencies](docs/dependencies.md) · [Diagnostic workflows](docs/diagnostic-workflows.md) · [Local JSON API](docs/management-api.md) · [MCP server](docs/mcp.md) · [Browser safety](docs/browser-safety.md) |
| **Broker features** | [Filters & SQL rules](docs/filters.md) · [Duplicate detection](docs/duplicate-detection.md) · [Config validation](docs/config-validation.md) · [Manual clock](docs/manual-clock.md) · [Local TLS & SAS](docs/tls-and-sas.md) · [HTTPS admin](docs/https.md) · [Synthetic managed identity](docs/managed-identity.md) · [Telemetry](docs/telemetry.md) · [Local recovery](docs/local-recovery.md) |
| **Hosting & testing** | [Native downloads](docs/native-binaries.md) · [.NET tool](docs/dotnet-tool.md) · [Docker](docs/docker.md) · [Testcontainers](docs/testcontainers.md) · [In-process testing](docs/testing.md) · [Aspire](docs/aspire.md) · [Azure Functions](docs/functions.md) |
| **Compatibility** | [SDK compatibility](docs/compatibility.md) · [.NET messaging frameworks](docs/integrations/index.md) ([MassTransit](docs/integrations/masstransit.md), [Wolverine](docs/integrations/wolverine.md), [NServiceBus](docs/integrations/nservicebus.md)) |

## Contributing, security, and licence

Run `dotnet test -c Release` from the repository root to verify the solution. See [CONTRIBUTING.md](CONTRIBUTING.md) and the [architecture and clean-room policy](docs/design/architecture.md). Report vulnerabilities privately via [SECURITY.md](SECURITY.md) and follow [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md).

Licensed under the [Apache License, Version 2.0](LICENSE). See [THIRD-PARTY-NOTICES.md](THIRD-PARTY-NOTICES.md) for bundled components.
