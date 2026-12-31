# Run as a .NET tool

The `ServiceBusLite` .NET tool runs the broker without Docker as a framework-dependent .NET 11 application (requires the [.NET 11 SDK](../global.json)).

## Run from NuGet.org

Run directly with `dnx`, install globally, or pin in a local tool manifest:

**Bash**

```bash
# Run without installing
dnx ServiceBusLite@0.2.0

# Or install globally
dotnet tool install -g ServiceBusLite --version 0.2.0
servicebus-lite

# Or pin in a repo manifest
dotnet new tool-manifest
dotnet tool install ServiceBusLite --version 0.2.0
dotnet tool run servicebus-lite
```

**PowerShell**

```pwsh
# Run without installing
dnx ServiceBusLite@0.2.0

# Or install globally
dotnet tool install -g ServiceBusLite --version 0.2.0
servicebus-lite

# Or pin in a repo manifest
dotnet new tool-manifest
dotnet tool install ServiceBusLite --version 0.2.0
dotnet tool run servicebus-lite
```

Wait for `http://127.0.0.1:5300/health` to return HTTP 200 (`{"ready":true}`) before connecting. Stop with `Ctrl+C` or `SIGTERM` and wait for exit before reusing the ports or SQLite file. See [Configuration](configuration.md) for environment variables.

## Terminal dashboard

Run `dnx ServiceBusLite@0.3.0-preview.2 --tui` in an interactive terminal to try the dashboard. To run from source, use the repository root.

**Bash**

```bash
dotnet run --project src/ServiceBusLite.Tool -- --tui
```

**PowerShell**

```pwsh
dotnet run --project src/ServiceBusLite.Tool -- --tui
```

With a [locally installed build](#pack-and-install-from-a-local-feed), append `--tui` to the launch command. Running `servicebus-lite --tui` starts a new broker and a read-only dashboard in the same process. It works without Explorer or the local management channel. You can pass [manual clock options](manual-clock.md) after `--tui`.

Send a message to `orders` from your application and watch the active count. Counts and recent activity refresh about once a second. If the queue has messages and no attached receivers, check that your worker is running. Polling workers can disconnect between receives.

| Key | Action |
| --- | --- |
| Up / Down | Select a row |
| Tab | Switch between queues and topics |
| Enter | Browse subscriptions, open a queue or subscription, or inspect the selected message |
| `d` | Switch between main and dead-letter messages |
| `n` / `p` | Next / previous page |
| Esc | Go back |
| `q` or Ctrl+C | Stop the dashboard **and the broker** |

Inspection leaves locks and delivery counts unchanged. Open a message to preview up to 4 KiB of text. Binary messages show their size. Use synthetic data, as anyone viewing the terminal can see the preview.

Omit `--tui` when redirecting input or output or using [JSON operation logs](telemetry.md#operation-logs). Combining these with the dashboard exits with code 2 before the broker starts.

## Use with Explorer

The tool runs headless by default. To use [Explorer](management-ui.md), enable the [local management channel](configuration.md#local-management-channel) and start the Explorer host in another terminal as the same OS user (from the [portable Explorer ZIP](https://github.com/tombiddulph/servicebus-lite/releases/download/v0.2.0/servicebus-lite-0.2.0-explorer.zip) or repository source):

**Bash**

```bash
# Terminal 1: broker
SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true servicebus-lite

# Terminal 2: Explorer
dotnet ServiceBusLite.Explorer.Host.dll
# or from repo source: dotnet run --project src/ServiceBusLite.Explorer.Host
```

**PowerShell**

```pwsh
# Terminal 1: broker
$env:SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED = 'true'
servicebus-lite

# Terminal 2: Explorer
dotnet ServiceBusLite.Explorer.Host.dll
# or from repo source: dotnet run --project src/ServiceBusLite.Explorer.Host
```

Open `http://127.0.0.1:5301/$explorer/`. To run multiple tool brokers and Explorers concurrently, set a matching `SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE` and distinct ports on each pair.

## Run from source

For managed debugging without packing the tool:

**Bash**

```bash
dotnet run --project src/ServiceBusLite.Tool
```

**PowerShell**

```pwsh
dotnet run --project src/ServiceBusLite.Tool
```

## Pack and install from a local feed

From the repository root, using a trusted local folder:

**Bash**

```bash
dotnet pack src/ServiceBusLite.Tool/ServiceBusLite.Tool.csproj -c Release -o "./local feed"
version=$(dotnet msbuild src/ServiceBusLite.Tool -getProperty:PackageVersion)
dotnet tool install ServiceBusLite --version "$version" \
  --source "./local feed" --tool-path "./local tools"
"./local tools/servicebus-lite"
```

**PowerShell**

```pwsh
dotnet pack src/ServiceBusLite.Tool/ServiceBusLite.Tool.csproj -c Release -o ".\local feed"
$version = dotnet msbuild src/ServiceBusLite.Tool -getProperty:PackageVersion
dotnet tool install ServiceBusLite --version $version `
  --source ".\local feed" --tool-path ".\local tools"
& ".\local tools\servicebus-lite.exe"
```

## Verify a local build

**Bash**

```bash
dotnet test tests/ServiceBusLite.Conformance -c Release --filter "FullyQualifiedName~PackagedToolTests|FullyQualifiedName~DashboardTests"
```

**PowerShell**

```pwsh
dotnet test tests/ServiceBusLite.Conformance -c Release --filter "FullyQualifiedName~PackagedToolTests|FullyQualifiedName~DashboardTests"
```
