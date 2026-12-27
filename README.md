# servicebus-lite

> **[Service Bus Lite 0.2.0](https://github.com/tombiddulph/servicebus-lite/releases/tag/v0.2.0) is the current stable release.**
> [Download the native broker](docs/native-binaries.md) for Windows, Linux, or Apple Silicon macOS, or read the [release and upgrade notes](docs/release-notes/0.2.0.md).

[![Test](https://github.com/tombiddulph/servicebus-lite/actions/workflows/test.yml/badge.svg)](https://github.com/tombiddulph/servicebus-lite/actions/workflows/test.yml)
[![Docs](https://github.com/tombiddulph/servicebus-lite/actions/workflows/docs.yml/badge.svg)](https://github.com/tombiddulph/servicebus-lite/actions/workflows/docs.yml)
[![Release](https://img.shields.io/github/v/release/tombiddulph/servicebus-lite?label=release)](https://github.com/tombiddulph/servicebus-lite/releases/latest)
[![NuGet](https://img.shields.io/nuget/v/ServiceBusLite?label=nuget)](https://www.nuget.org/packages/ServiceBusLite)
[![Docker Hub](https://img.shields.io/docker/v/tombiddulph/servicebus-lite?sort=semver&label=docker)](https://hub.docker.com/r/tombiddulph/servicebus-lite)
[![License](https://img.shields.io/github/license/tombiddulph/servicebus-lite)](LICENSE)

A lightweight, clean-room Azure Service Bus emulator for local development and testing. Run a headless broker with in-memory or SQLite storage, connect with official Azure Service Bus SDKs, and inspect traffic in a separate offline Blazor Explorer — with no Azure subscription, SQL Server, or fixed entity quotas.

- **Drop-in official SDK support:** works over AMQP 1.0 TCP with .NET, Python, JavaScript, Java, Go, and Rust using standard `UseDevelopmentEmulator=true` connection strings.
- **No artificial quotas:** one local namespace with no fixed caps on queues, topics, subscriptions, filters, or concurrent connections.
- **Optional persistence:** run in memory for fast resets or point at a SQLite file to keep entities, rules, messages, schedules, and dead letters across restarts.
- **Separate offline Explorer & API:** browse, send, settle, preview topic routing, and recover dead letters in a managed Blazor host with zero CDN assets, distributed as a portable ZIP or optional bundled container image.
- **[Read-only MCP server](docs/mcp.md):** let a coding agent inspect queues, explain routing rules and sample dead-letter reasons without consuming messages.
- **Flexible local hosting:** run the headless broker from a [standalone native download](docs/native-binaries.md), a Native AOT [Docker](docs/docker.md) image, a [.NET tool](docs/dotnet-tool.md), or from source via `src/ServiceBusLite.Native` for managed debugging; use [Aspire](src/ServiceBusLite.Aspire.Hosting/README.md) or in-process tests via [ServiceBusLite.Testing](docs/testing.md).

![Service Bus Lite Explorer showing a synthetic orders queue with a selected JSON message](docs/images/explorer-orders.png)

> **Local development only:** By default, AMQP (`127.0.0.1:5672`) and HTTP administration (`127.0.0.1:5300`) bind to loopback without credential validation. Use synthetic data only on a trusted local machine — see [SECURITY.md](SECURITY.md). This independent project is not affiliated with or endorsed by Microsoft.

## Quick start

Choose one way to run the `0.2.0` broker. To skip installing Docker or .NET, go straight to the [native downloads](docs/native-binaries.md).

### 1. Start the broker

**Option A — .NET tool (NuGet.org, requires the [.NET 11 SDK](global.json)):**

```sh
dnx ServiceBusLite@0.2.0
```

Or install globally:

```sh
dotnet tool install -g ServiceBusLite --version 0.2.0
servicebus-lite
```

The tool runs the headless broker only; it does not include Explorer or its JSON API.

**Option B — Docker (headless Native AOT image, Linux AMD64 and ARM64):**

```sh
docker run --rm --name servicebus-lite \
  -e SERVICEBUSLITE_CONTAINER_BIND=true \
  -p 127.0.0.1:5672:5672 -p 127.0.0.1:5300:5300 \
  ghcr.io/tombiddulph/servicebus-lite:0.2.0
```

Also mirrored on Docker Hub as `tombiddulph/servicebus-lite:0.2.0`. The image contains the native headless broker, not Explorer, Blazor, a shell, or `dotnet`. The administration port serves `/health` and SDK Atom administration only; see the [Docker guide](docs/docker.md).

**Option C — Native download (no .NET runtime required):**

| Platform | x64 | Arm64 | Run after extraction |
|---|---|---|---|
| Windows | [ZIP](https://github.com/tombiddulph/servicebus-lite/releases/download/v0.2.0/servicebus-lite-0.2.0-win-x64.zip) | [ZIP](https://github.com/tombiddulph/servicebus-lite/releases/download/v0.2.0/servicebus-lite-0.2.0-win-arm64.zip) | `.\ServiceBusLite.Native.exe` |
| Linux | [tar.gz](https://github.com/tombiddulph/servicebus-lite/releases/download/v0.2.0/servicebus-lite-0.2.0-linux-x64.tar.gz) | [tar.gz](https://github.com/tombiddulph/servicebus-lite/releases/download/v0.2.0/servicebus-lite-0.2.0-linux-arm64.tar.gz) | `./ServiceBusLite.Native` |
| macOS | — | [tar.gz](https://github.com/tombiddulph/servicebus-lite/releases/download/v0.2.0/servicebus-lite-0.2.0-osx-arm64.tar.gz) | `./ServiceBusLite.Native` |

The macOS archive is Apple Silicon (`arm64`) only; on an Intel Mac use the .NET tool or Docker. Verify the archive against [SHA256SUMS](https://github.com/tombiddulph/servicebus-lite/releases/download/v0.2.0/SHA256SUMS) and extract it into a fresh directory. Keep the SQLite library beside the executable. If macOS quarantines a browser download, allow the broker on first launch. See the [PowerShell and Bash instructions](docs/native-binaries.md).

**Upgrading from 0.1.0, 0.1.1, or a 0.2.0 preview:** Stop clients and the broker, back up the SQLite database with its WAL sidecars, and upgrade the broker, Explorer, MCP and libraries together. Install the new archive, update your image tag, or run `dotnet tool update -g ServiceBusLite --version 0.2.0`. For the UI or JSON API, start the matching Explorer separately on port `5301` or use the bundled Explorer image. Aspire assigns a new management instance on each run; replace saved instance names with `--apphost "/absolute/path/to/AppHost" --resource bus` (or `--instance` for a live run). Remove any legacy setting of `SERVICEBUSLITE_UI_ENABLED=true`.

**Option D — From source for managed debugging:**

```sh
dotnet run --project src/ServiceBusLite.Native
```

```text
AMQP ready on 127.0.0.1:5672. Administration port: 5300.
```

`src/ServiceBusLite.Native` is the same broker host used for Native AOT publishing and the `.NET` tool. Startup creates a default `orders` queue when no config file is specified, and `/health` returns `{"ready":true}` (HTTP 200) once AMQP is listening:

```sh
curl -fsS http://127.0.0.1:5300/health
```

Connect an SDK client, or start the separate offline Explorer below. Press `Ctrl+C` to stop (in-memory state is discarded on shutdown).

To use Explorer, set `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true` before starting the loopback broker as your OS user. In another terminal, run `dotnet ServiceBusLite.Explorer.Host.dll` from the extracted [Explorer 0.2.0 ZIP](https://github.com/tombiddulph/servicebus-lite/releases/download/v0.2.0/servicebus-lite-0.2.0-explorer.zip) (requires the ASP.NET Core 11 runtime), or run from the repository root:

```sh
dotnet run --project src/ServiceBusLite.Explorer.Host
```

Open `http://127.0.0.1:5301/$explorer/` in a browser with WebSockets enabled. Explorer connects over a private per-user named-pipe channel and cannot cross a container boundary.

The read-only [Dependencies view](docs/dependencies.md) shows configured routes and currently attached AMQP data links alongside an accessible table.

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

The same connection string works across all [tested SDKs](docs/compatibility.md#sdks). For HTTP administration clients, use `Endpoint=sb://localhost:5300;`. The broker and tool ship no AMQPNetLite dependency.

## Packages, images, and ways to run

| Mode | Package / image (`0.2.0`) | Best for | Guide |
|---|---|---|---|
| **.NET tool** | `ServiceBusLite` on NuGet.org (`dnx ServiceBusLite@0.2.0`) | Headless broker without Docker | [.NET tool guide](docs/dotnet-tool.md) |
| **Docker container** | `ghcr.io/tombiddulph/servicebus-lite:0.2.0` · `tombiddulph/servicebus-lite:0.2.0` | Headless Native AOT broker on Linux AMD64/ARM64 | [Docker guide](docs/docker.md) |
| **Native broker** | Windows, Linux, and Apple Silicon macOS archives | Headless broker without Docker or .NET | [Native downloads](docs/native-binaries.md) |
| **Explorer host** | `0.2.0` portable Explorer ZIP · `ghcr.io/tombiddulph/servicebus-lite-explorer:0.2.0` bundled image or source | Separate offline Blazor UI over the per-user local management channel | [Explorer guide](docs/management-ui.md) |
| **MCP server** | `ServiceBusLite.Mcp` .NET 11 tool on NuGet.org (`dotnet tool install -g ServiceBusLite.Mcp --version 0.2.0`) | Read-only messaging diagnostics for MCP clients over stdio | [MCP guide](docs/mcp.md) |
| **In-process test host** | `ServiceBusLite.Testing` on NuGet.org | Fast, isolated .NET integration tests with dynamic ports and virtual time | [ServiceBusLite.Testing](docs/testing.md) |
| **Aspire hosting** | `ServiceBusLite.Aspire.Hosting` on NuGet.org | Headless broker in a local Aspire AppHost | [Aspire hosting](src/ServiceBusLite.Aspire.Hosting/README.md) · [Orders sample](samples/Aspire/README.md) |

Checksum manifests (`SHA256SUMS`, `multiarch.json`) are attached to each [GitHub release](https://github.com/tombiddulph/servicebus-lite/releases).

## Diagnose messaging with MCP

Ask your agent: *“Would `region=west` and `region=east` reach the same subscriptions
on `events`? Show me the matching rules and verify that the counts stayed the same.”*

The optional `ServiceBusLite.Mcp` .NET 11 tool exposes fourteen read-only diagnostics over
stdio. It connects directly to a local broker with `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true`.
Explorer is optional. Use synthetic data: your client may send metadata to a remote model.

The [MCP guide](docs/mcp.md) walks through installing the tool, connecting
Claude Code, VS Code, Cursor or OpenCode, and trying the example with [samples/Config.json](samples/Config.json).
Install the MCP server as a separate .NET 11 tool and keep its version aligned with the broker.

## Offline Explorer (separate managed host)

Explorer is a separate managed Blazor Interactive Server application. Start it from the extracted ZIP or source against a loopback broker running as the same OS user with `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true`, then open `http://127.0.0.1:5301/$explorer/` in a browser with WebSockets enabled (see the [Explorer guide](docs/management-ui.md) for startup and workflows):

- **Peek & inspect:** browse messages without locking them and view bodies, properties, lifecycle state, or raw bytes.
- **Send & preview:** compose text, JSON, or XML messages with typed properties, schedules, templates, and topic-routing previews.
- **Receive & recover:** lock and settle deliveries, redrive dead letters, and search, export, or delete selected rows.
- **Diagnostics:** monitor recent transitions and connections in **Activity**, or local rates and queue depths in **Metrics**.

Explorer serves the [local JSON API](docs/management-api.md) on its own listener (`http://127.0.0.1:5301/$explorer/api/v1`). The broker always returns `404` for `/$explorer` and rejects `SERVICEBUSLITE_UI_ENABLED=true`. Explorer and MCP can share one broker's opt-in local management channel. Both clients must run as the same OS user in the same named-pipe namespace as the broker. The channel cannot cross Docker container boundaries. Stop the Explorer host to stop serving the UI and API. See the [Explorer guide](docs/management-ui.md), [diagnostic workflows](docs/diagnostic-workflows.md) (including topic-routing previews with [samples/Config.json](samples/Config.json)), and [browser safety](docs/browser-safety.md).

## Configuration

| Environment variable | Default | Purpose |
|---|---|---|
| `SERVICEBUSLITE_METADATA_PATH` | *(in-memory)* | SQLite file path in an existing writable directory to persist entities, rules, messages, schedules, dead letters, and locks. Run one broker per file; the broker holds an exclusive file lock. |
| `SERVICEBUSLITE_SQLITE_SYNCHRONOUS` | `NORMAL` | WAL sync mode for SQLite: `NORMAL` syncs at checkpoints (may lose recent commits after an OS crash or power loss); `FULL` syncs every commit. |
| `SERVICEBUSLITE_CONFIG_PATH` | *(none)* | Startup topology file (see [samples/Config.json](samples/Config.json) and [offline validation](docs/config-validation.md)). Seeds missing queues; loads topics, subscriptions, and [rules](docs/filters.md) on every startup. |
| `SERVICEBUSLITE_AMQP_PORT` | `5672` | Loopback AMQP listener port (`127.0.0.1`). |
| `SERVICEBUSLITE_ADMIN_PORT` | `5300` | Loopback HTTP administration, `/health`, Atom, and optional `/metrics` port (`127.0.0.1`). Never serves Explorer or `/$explorer/api/v1`. |
| `SERVICEBUSLITE_ADMIN_HTTPS_PEM` | *(off)* | Serve broker HTTP administration over HTTPS on the admin port using a PEM certificate and key; see [HTTPS administration](docs/https.md). |
| `SERVICEBUSLITE_CONTAINER_BIND` | `false` | In containers, bind listeners to `0.0.0.0` instead of loopback; map published ports to host loopback only. See [Docker](docs/docker.md). |
| `SERVICEBUSLITE_ADMIN_ALIAS` | *(off)* | With `SERVICEBUSLITE_CONTAINER_BIND=true`, permit SDK Atom requests from another container using this exact DNS name. Browser-origin requests and Explorer remain rejected. |
| `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED` | `false` | Opt into the private per-user channel for Explorer and [MCP](docs/mcp.md). Same OS user and namespace only; one broker per named instance. |
| `SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE` | *(unset)* | Select the same instance on the broker and its clients. Use 1–24 ASCII letters, digits or internal hyphens. Omit on all sides for the default instance. |
| `SERVICEBUSLITE_UI_ENABLED` | `false` | The broker is headless; `true` fails startup. Start the separate Explorer host instead. |
| `SERVICEBUSLITE_TLS_CERT_PATH` | *(off)* | PEM certificate path to enable `amqps` (with optional `SERVICEBUSLITE_TLS_KEY_PATH` and `SERVICEBUSLITE_TLS_KEY_PASSWORD`). |
| `SERVICEBUSLITE_SAS_POLICIES_PATH` | *(off)* | JSON policy file for AMQP HMAC-SHA256 SAS validation; requires TLS and `SERVICEBUSLITE_SAS_NAMESPACE_HOST`. See [TLS and SAS](docs/tls-and-sas.md). |
| `SERVICEBUSLITE_IDENTITY_PORT` and `SERVICEBUSLITE_IDENTITY_HEADER` | *(off)* | Experimental [synthetic managed identity](docs/managed-identity.md) for local .NET messaging. Requires loopback AMQPS and excludes SAS policies. |
| `SERVICEBUSLITE_OTEL_ENABLED` | `false` | Export traces and metrics via OTLP (`OTEL_EXPORTER_OTLP_ENDPOINT`). See [telemetry](docs/telemetry.md). |
| `SERVICEBUSLITE_OPERATION_LOGS` | `false` | Emit redacted JSON operation logs to stdout. See [operation logs](docs/telemetry.md#operation-logs). |
| `SERVICEBUSLITE_PROMETHEUS_ENABLED` | `false` | Expose Prometheus scraping at `/metrics` independently of OTLP. |

Runtime entity setting changes (default TTL, lock duration, max delivery count, dead-lettering on expiry) apply to new messages and locks; existing deadlines stay unchanged.

The separate Explorer host reads its own settings:

| Environment variable | Default | Purpose |
|---|---|---|
| `SERVICEBUSLITE_EXPLORER_PORT` | `5301` | Loopback HTTP/HTTPS port for Explorer, its JSON API, and `/health`. |
| `SERVICEBUSLITE_EXPLORER_ORIGIN` | *(off)* | Pin the browser origin to `http(s)://localhost:<port>` or `http(s)://127.0.0.1:<port>` matching the Explorer listener; falls back to `SERVICEBUSLITE_UI_ORIGIN` when unset. |
| `SERVICEBUSLITE_EXPLORER_HTTPS_PEM` | *(off)* | Serve Explorer over HTTPS using a PEM certificate and key; falls back to `SERVICEBUSLITE_ADMIN_HTTPS_PEM` when unset. |

## Out of scope

- Production use, SLAs, high availability, or geo-disaster recovery
- Partitioned entities (no partitioning is simulated; `EnablePartitioning` and `PartitionKey` are accepted as compatibility metadata) and JMS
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
| **.NET messaging** | [Framework compatibility](docs/integrations/index.md) · [MassTransit](docs/integrations/masstransit.md) · [Wolverine](docs/integrations/wolverine.md) · [NServiceBus prerequisites](docs/integrations/nservicebus.md) |

## Contributing, security, and licence

Run `dotnet test -c Release` from the repository root to verify the solution. See [CONTRIBUTING.md](CONTRIBUTING.md) for development checks and the [architecture and clean-room policy](docs/design/architecture.md). Report vulnerabilities privately via [SECURITY.md](SECURITY.md) and follow [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md).

Licensed under the [Apache License, Version 2.0](LICENSE). See [THIRD-PARTY-NOTICES.md](THIRD-PARTY-NOTICES.md) for bundled components and dependency inventories.
