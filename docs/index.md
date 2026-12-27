# servicebus-lite

> **[Service Bus Lite 0.2.0](https://github.com/tombiddulph/servicebus-lite/releases/tag/v0.2.0) is the current stable release.**
> [Download the native broker](native-binaries.md) for Windows, Linux, or Apple Silicon macOS, or read the [release and upgrade notes](release-notes/0.2.0.md).

A lightweight, clean-room Azure Service Bus emulator for local development and testing. Run a headless broker with in-memory or SQLite storage, connect with official Azure Service Bus SDKs, and inspect traffic in a separate offline Blazor Explorer — with no Azure subscription, SQL Server, or fixed entity quotas.

- **Drop-in official SDK support:** works over AMQP 1.0 TCP with .NET, Python, JavaScript, Java, Go, and Rust using standard `UseDevelopmentEmulator=true` connection strings.
- **No artificial quotas:** one local namespace with no fixed caps on queues, topics, subscriptions, filters, or concurrent connections.
- **Optional persistence:** run in memory for fast resets or point at a SQLite file to keep entities, rules, messages, schedules, and dead letters across restarts.
- **Separate offline Explorer & API:** browse, send, settle, preview topic routing, and recover dead letters in a managed Blazor host with zero CDN assets, distributed as a portable ZIP or optional bundled container image.
- **[Read-only MCP server](mcp.md):** inspect message counts, preview routing and investigate dead letters from a coding agent.
- **Flexible local hosting:** run the headless broker from a [standalone native download](native-binaries.md), a Native AOT [Docker](docker.md) image, a [.NET tool](dotnet-tool.md), or from source via `src/ServiceBusLite.Native` for managed debugging; use [Aspire](aspire.md) or in-process tests via [ServiceBusLite.Testing](testing.md).
- **[Local recovery guide](local-recovery.md):** expected behavior after worker, management client, and broker interruptions.

![Service Bus Lite Explorer showing a synthetic orders queue with a selected JSON message](images/explorer-orders.png)

> [!WARNING]
> **Local development only:** By default, AMQP (`127.0.0.1:5672`) and HTTP administration (`127.0.0.1:5300`) bind to loopback without credential validation. Use synthetic data only on a trusted local machine — see [SECURITY.md](../SECURITY.md). This independent project is not affiliated with or endorsed by Microsoft.

## Quick start

Choose one way to run the `0.2.0` broker. To skip installing Docker or .NET, go straight to the [native downloads](native-binaries.md).

### 1. Start the broker

**Option A — .NET tool (NuGet.org, requires the [.NET 11 SDK](../global.json)):**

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

Also mirrored on Docker Hub as `tombiddulph/servicebus-lite:0.2.0`. The image contains the native headless broker, not Explorer, Blazor, a shell, or `dotnet`. The administration port serves `/health` and SDK Atom administration only; see the [Docker guide](docker.md).

**Option C — Native download (no .NET runtime required):**

Follow the [native broker guide](native-binaries.md) to download and verify the Windows ZIP, Linux tarball, or Apple Silicon macOS tarball for x64 or Arm64. Extract the whole archive, keeping SQLite beside the executable. Run `.\ServiceBusLite.Native.exe` on Windows or `./ServiceBusLite.Native` on Linux and macOS.

The macOS archive is Apple Silicon (`arm64`) only; on an Intel Mac use the .NET tool or Docker. If macOS quarantines a browser download, allow the broker on first launch.

**Upgrading from 0.1.1 or a 0.2.0 preview:** Stop clients and the broker, back up the SQLite database with its WAL sidecars, and upgrade the broker, Explorer, MCP and libraries together. Install the new archive, update your image tag, or run `dotnet tool update -g ServiceBusLite --version 0.2.0`. For the UI or JSON API, start the matching Explorer separately on port `5301` or use the bundled Explorer image. Aspire assigns a new management instance on each run; replace saved instance names with `--apphost "/absolute/path/to/AppHost" --resource bus` (or `--instance` for a live run). Remove any legacy setting of `SERVICEBUSLITE_UI_ENABLED=true`.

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

Open `http://127.0.0.1:5301/$explorer/` in a browser with WebSockets enabled. Explorer connects over a private per-user named-pipe channel (set matching `SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE` and distinct ports to run multiple host brokers and Explorers concurrently) and cannot cross a container boundary.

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

The same connection string works across all [tested SDKs](compatibility.md#sdks). For HTTP administration clients, use `Endpoint=sb://localhost:5300;`. The broker and tool ship no AMQPNetLite dependency.

## Packages, images, and ways to run

See the [0.2.0 release](https://github.com/tombiddulph/servicebus-lite/releases/tag/v0.2.0) for downloads and checksums.

| Artefact | Where to get it | Guide |
| --- | --- | --- |
| **.NET tool** | `dnx ServiceBusLite@0.2.0` · `dotnet tool install -g ServiceBusLite --version 0.2.0` | [.NET tool](dotnet-tool.md) |
| **Docker image** | `ghcr.io/tombiddulph/servicebus-lite:0.2.0` · `tombiddulph/servicebus-lite:0.2.0` (headless Native AOT broker) | [Docker](docker.md) |
| **Native broker** | Five Windows, Linux, and Apple Silicon macOS archives | [Native downloads](native-binaries.md) |
| **Explorer host** | Portable Explorer ZIP · `ghcr.io/tombiddulph/servicebus-lite-explorer:0.2.0` (bundled broker and Explorer) or source | [Explorer guide](management-ui.md) |
| **MCP server** | `dotnet tool install --global ServiceBusLite.Mcp --version 0.2.0` (separate .NET 11 tool) | [MCP setup and tool reference](mcp.md) |
| **In-process test host** | `dotnet add package ServiceBusLite.Testing --version 0.2.0` | [In-process testing](testing.md) |
| **Aspire hosting** | `dotnet add package ServiceBusLite.Aspire.Hosting --version 0.2.0` | [Aspire hosting](aspire.md) |

## Documentation map

| Area | Guides |
| --- | --- |
| **Compatibility & migration** | [SDK compatibility](compatibility.md) · [Migration & troubleshooting](migration.md) · [Scope](scope.md) · [Roadmap](roadmap.md) |
| **Explorer & API** | [Explorer guide](management-ui.md) · [Diagnostic workflows](diagnostic-workflows.md) · [Local JSON API](management-api.md) · [Browser safety](browser-safety.md) |
| **Broker features** | [Filters & SQL rules](filters.md) · [Duplicate detection](duplicate-detection.md) · [Local TLS & SAS](tls-and-sas.md) · [HTTPS administration](https.md) · [Synthetic managed identity](managed-identity.md) · [Telemetry](telemetry.md) |
| **Hosting & frameworks** | [In-process testing](testing.md) · [.NET tool](dotnet-tool.md) · [Docker](docker.md) · [Aspire hosting](aspire.md) · [Aspire tool](aspire-tool.md) · [Explorer host](management-ui.md) · [Azure Functions](functions.md) |
| **.NET messaging** | [Framework compatibility](integrations/index.md) · [MassTransit](integrations/masstransit.md) · [Wolverine](integrations/wolverine.md) · [NServiceBus prerequisites](integrations/nservicebus.md) |
| **Design & maintainers** | [Architecture](design/architecture.md) · [Message lifecycle](design/message-lifecycle.md) · [Native ARM64 verification](maintainers/arm64.md) · [Release runbook](maintainers/release-runbook.md) |
