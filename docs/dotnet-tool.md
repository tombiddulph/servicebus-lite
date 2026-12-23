# Run as a .NET tool

Build the `ServiceBusLite` .NET tool package from source and run it locally
without Docker. For endpoints, client connection strings, multi-instance ports
and general configuration, see the [package README](../src/ServiceBusLite/README.md)
and [repository README](../README.md). Migrating from Microsoft's emulator? See
[migration and troubleshooting](migration.md).

## Build from source

Requires the .NET 11 SDK (which includes the .NET 11 and ASP.NET Core 11 shared
runtimes) and access to the project's NuGet dependencies (online or cached).
From the repository root:

```sh
dotnet pack src/ServiceBusLite/ServiceBusLite.csproj -c Release -o ./src/ServiceBusLite/bin/tool-packages
```

## Install and run from a local feed

Copy `ServiceBusLite.0.1.0-preview.2.nupkg` from `tool-packages` to a trusted
local folder, then install the exact version into a private tool directory:

```sh
dotnet tool install ServiceBusLite --version 0.1.0-preview.2 \
  --source "/path/to/local feed" --tool-path "./local tools"
"./local tools/servicebus-lite"
```

In PowerShell, launch with `& ".\local tools\servicebus-lite.exe"`. You can
also invoke the installed command by absolute path from any directory.

Wait for `http://127.0.0.1:5300/health` to return HTTP 200 (`{"ready":true}`)
before sending. Stop with `Ctrl+C` or `SIGTERM` and wait for exit before
reusing the ports or a SQLite database file.

Listeners stay on loopback unless `SERVICEBUSLITE_CONTAINER_BIND=true` is set
for [Docker](docker.md). For safety limits and optional features, see
[SECURITY.md](../SECURITY.md), [local TLS and SAS](tls-and-sas.md),
[Explorer](management-ui.md) and [telemetry](telemetry.md).

## Verify a local build

From the repository root:

```sh
dotnet test tests/ServiceBusLite.Conformance -c Release --filter FullyQualifiedName~PackagedToolTests
```

This packs to a temporary feed, installs into an isolated directory and tests
two concurrent instances with the official SDK.
