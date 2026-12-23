# Run as a .NET tool

Run the `ServiceBusLite` .NET tool directly from NuGet.org without Docker.
Requires the .NET 11 SDK (which includes the .NET 11 and ASP.NET Core 11 shared
runtimes). For endpoints, client connection strings, multi-instance ports and
general configuration, see the [package README](../src/ServiceBusLite/README.md)
and [repository README](../README.md). Migrating from Microsoft's emulator? See
[migration and troubleshooting](migration.md).

## Run from NuGet.org

Run without a separate install step using `dnx` (included with the .NET 11 SDK):

```sh
dnx ServiceBusLite@0.1.0-preview.2
```

Or install globally:

```sh
dotnet tool install -g ServiceBusLite --version 0.1.0-preview.2
servicebus-lite
```

Or pin it in a repository tool manifest:

```sh
dotnet new tool-manifest
dotnet tool install ServiceBusLite --version 0.1.0-preview.2
dotnet tool run servicebus-lite
```

Wait for `http://127.0.0.1:5300/health` to return HTTP 200 (`{"ready":true}`)
before sending. Stop with `Ctrl+C` or `SIGTERM` and wait for exit before
reusing the ports or a SQLite database file.

Listeners stay on loopback unless `SERVICEBUSLITE_CONTAINER_BIND=true` is set
for [Docker](docker.md). For safety limits and optional features, see
[SECURITY.md](../SECURITY.md), [local TLS and SAS](tls-and-sas.md),
[Explorer](management-ui.md) and [telemetry](telemetry.md).

## Build and install from a local feed

To pack and install from source instead of NuGet.org, run from the repository
root:

```sh
dotnet pack src/ServiceBusLite/ServiceBusLite.csproj -c Release -o ./src/ServiceBusLite/bin/tool-packages
```

Copy `ServiceBusLite.0.1.0-preview.2.nupkg` from `tool-packages` to a trusted
local folder, then install the exact version into a private tool directory:

```sh
dotnet tool install ServiceBusLite --version 0.1.0-preview.2 \
  --source "/path/to/local feed" --tool-path "./local tools"
"./local tools/servicebus-lite"
```

In PowerShell, launch with `& ".\local tools\servicebus-lite.exe"`. You can
also invoke the installed command by absolute path from any directory.

## Verify a local build

From the repository root:

```sh
dotnet test tests/ServiceBusLite.Conformance -c Release --filter FullyQualifiedName~PackagedToolTests
```

This packs to a temporary feed, installs into an isolated directory and tests
two concurrent instances with the official SDK.
