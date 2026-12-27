# Getting started

Service Bus Lite is a lightweight, clean-room Azure Service Bus emulator for local development and testing. Run a headless broker in memory or backed by SQLite, connect with official Azure Service Bus SDKs, and inspect messages with the separate offline Explorer — no Azure subscription, SQL Server, or entity quotas required.

![Service Bus Lite Explorer showing a synthetic orders queue with a selected JSON message](images/explorer-orders.png)

> [!WARNING]
> **Local development only:** AMQP (`127.0.0.1:5672`) and HTTP administration (`127.0.0.1:5300`) bind to loopback without credential validation. Use synthetic data on a trusted local machine — see [SECURITY.md](../SECURITY.md). This independent project is not affiliated with or endorsed by Microsoft.

## 1. Start the broker

Choose how you want to run the `0.2.0` broker:

### Option A — .NET tool

Requires the [.NET 11 SDK](../global.json). Run directly with `dnx` or install globally:

**Bash**

```bash
dnx ServiceBusLite@0.2.0
# or install globally:
dotnet tool install -g ServiceBusLite --version 0.2.0
servicebus-lite
```

**PowerShell**

```pwsh
dnx ServiceBusLite@0.2.0
# or install globally:
dotnet tool install -g ServiceBusLite --version 0.2.0
servicebus-lite
```

See the [.NET tool guide](dotnet-tool.md) for local tool manifests and multi-instance setups.

### Option B — Docker

Headless Native AOT image for Linux AMD64 and ARM64 (also mirrored on Docker Hub as `tombiddulph/servicebus-lite:0.2.0`):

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

See the [Docker guide](docker.md) for SQLite persistence and the bundled Explorer container.

### Option C — Native download (no Docker or .NET)

Download and verify the standalone binary for Windows, Linux, or Apple Silicon macOS in the [native downloads guide](native-binaries.md).

### Option D — From source

**Bash**

```bash
dotnet run --project src/ServiceBusLite.Native
```

**PowerShell**

```pwsh
dotnet run --project src/ServiceBusLite.Native
```

## 2. Check readiness

Startup creates a default `orders` queue when no config file is set. `/health` returns `{"ready":true}` (HTTP 200) once AMQP is listening:

**Bash**

```bash
curl -fsS http://127.0.0.1:5300/health
```

**PowerShell**

```pwsh
Invoke-RestMethod http://127.0.0.1:5300/health
```

Press `Ctrl+C` to stop (in-memory state is discarded on exit). Set `SERVICEBUSLITE_METADATA_PATH` to persist state in SQLite; see [Configuration](configuration.md).

## 3. Send and receive with the .NET SDK

In a scratch directory outside the repository:

**Bash**

```bash
dotnet new console -n ServiceBusLiteDemo
cd ServiceBusLiteDemo
dotnet add package Azure.Messaging.ServiceBus --version 7.21.0
```

**PowerShell**

```pwsh
dotnet new console -n ServiceBusLiteDemo
Set-Location ServiceBusLiteDemo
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

## 4. Optional: open Explorer or connect MCP

Explorer is a separate offline Blazor app that connects over the [local management channel](configuration.md#local-management-channel). Enable the channel on a host-process broker, then start Explorer from the [portable ZIP](https://github.com/tombiddulph/servicebus-lite/releases/download/v0.2.0/servicebus-lite-0.2.0-explorer.zip) (requires the ASP.NET Core 11 runtime) or from source:

**Bash**

```bash
# Terminal 1: broker
SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true servicebus-lite

# Terminal 2: Explorer (from source, or `dotnet ServiceBusLite.Explorer.Host.dll` from the ZIP)
dotnet run --project src/ServiceBusLite.Explorer.Host
```

**PowerShell**

```pwsh
# Terminal 1: broker
$env:SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED = 'true'
servicebus-lite

# Terminal 2: Explorer (from source, or `dotnet ServiceBusLite.Explorer.Host.dll` from the ZIP)
dotnet run --project src/ServiceBusLite.Explorer.Host
```

Open `http://127.0.0.1:5301/$explorer/`. See the [Explorer guide](management-ui.md) for workflows, or the [MCP guide](mcp.md) to attach a read-only coding agent.

## Next steps

| Goal | Guide |
| --- | --- |
| Configure ports, SQLite, TLS, or telemetry | [Configuration](configuration.md) |
| Run isolated .NET integration tests with virtual time | [In-process testing](testing.md) |
| Wire into an Aspire AppHost | [Aspire overview](aspire.md) |
| Use with MassTransit, Wolverine, or NServiceBus | [.NET messaging frameworks](integrations/index.md) |
| Migrate from Microsoft's emulator or upgrade from `0.1.x` | [Migration & troubleshooting](migration.md) · [0.2.0 release notes](release-notes/0.2.0.md) |
