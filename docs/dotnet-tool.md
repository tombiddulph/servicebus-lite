# Run as a .NET tool

The `ServiceBusLite` .NET tool runs the headless broker without Docker as a framework-dependent .NET 11 application (requires the [.NET 11 SDK](../global.json)).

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

## Use with Explorer

The tool is headless. To use [Explorer](management-ui.md), enable the [local management channel](configuration.md#local-management-channel) and start the Explorer host in another terminal as the same OS user (from the [portable Explorer ZIP](https://github.com/tombiddulph/servicebus-lite/releases/download/v0.2.0/servicebus-lite-0.2.0-explorer.zip) or repository source):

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
dotnet run --project src/ServiceBusLite.Native
```

**PowerShell**

```pwsh
dotnet run --project src/ServiceBusLite.Native
```

## Pack and install from a local feed

From the repository root, using a trusted local folder:

**Bash**

```bash
dotnet pack src/ServiceBusLite.Tool/ServiceBusLite.Tool.csproj -c Release -o "./local feed"
dotnet tool install ServiceBusLite --version 0.2.0 \
  --source "./local feed" --tool-path "./local tools"
"./local tools/servicebus-lite"
```

**PowerShell**

```pwsh
dotnet pack src/ServiceBusLite.Tool/ServiceBusLite.Tool.csproj -c Release -o ".\local feed"
dotnet tool install ServiceBusLite --version 0.2.0 `
  --source ".\local feed" --tool-path ".\local tools"
& ".\local tools\servicebus-lite.exe"
```

## Verify a local build

**Bash**

```bash
dotnet test tests/ServiceBusLite.Conformance -c Release --filter FullyQualifiedName~PackagedToolTests
```

**PowerShell**

```pwsh
dotnet test tests/ServiceBusLite.Conformance -c Release --filter FullyQualifiedName~PackagedToolTests
```
