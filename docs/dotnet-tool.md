# Run as a .NET tool

Run the `ServiceBusLite` .NET tool without Docker.
The tool is packed from `src/ServiceBusLite.Tool` and runs the same headless
broker host as the Docker image and `src/ServiceBusLite.Native`, as a
framework-dependent .NET application. It requires the .NET 11 SDK (which
includes the .NET 11 and ASP.NET Core 11 shared runtimes). For endpoints, client
connection strings, multi-instance ports and general configuration, see the
[repository README](../README.md). Migrating from Microsoft's emulator? See
[migration and troubleshooting](migration.md).

The tool is headless: it serves AMQP, `/health`, SDK Atom administration, and
optional `/metrics`, but not Explorer or `/$explorer/api/v1`. It contains no
Explorer assets or AMQPNetLite dependency.

## Run from NuGet.org

Run without a separate install step using `dnx` (included with the .NET 11 SDK):

```sh
dnx ServiceBusLite@0.2.0
```

Or install globally:

```sh
dotnet tool install -g ServiceBusLite --version 0.2.0
servicebus-lite
```

Or pin it in a repository tool manifest:

```sh
dotnet new tool-manifest
dotnet tool install ServiceBusLite --version 0.2.0
dotnet tool run servicebus-lite
```

Wait for `http://127.0.0.1:5300/health` to return HTTP 200 (`{"ready":true}`)
before sending. Stop with `Ctrl+C` or `SIGTERM` and wait for exit before
reusing the ports or a SQLite database file.

Listeners stay on loopback unless `SERVICEBUSLITE_CONTAINER_BIND=true` is set
for [Docker](docker.md). For safety limits and optional features, see
[SECURITY.md](../SECURITY.md), [local TLS and SAS](tls-and-sas.md), and
[telemetry](telemetry.md).

## Explorer with the tool

The offline Explorer is a separate managed application, not part of the tool
package. Download the [portable Explorer 0.2.0 ZIP](https://github.com/tombiddulph/servicebus-lite/releases/download/v0.2.0/servicebus-lite-0.2.0-explorer.zip)
(requires the ASP.NET Core 11 runtime) or run it from the repository root. To use
it, start the broker from your OS user on loopback with the private local
management channel enabled, then in another terminal start the Explorer host from
the extracted ZIP or repository root:

```sh
SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true servicebus-lite
```

```sh
dotnet ServiceBusLite.Explorer.Host.dll   # from the extracted Explorer ZIP
# or: dotnet run --project src/ServiceBusLite.Explorer.Host
```

Open `http://127.0.0.1:5301/$explorer/`. The channel is limited to the same OS
user and OS namespace and cannot connect across Docker containers. Each channel
instance allows one active broker per user; set matching
`SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE` (1–24 ASCII letters, digits, or
internal hyphens) plus distinct `SERVICEBUSLITE_AMQP_PORT`,
`SERVICEBUSLITE_ADMIN_PORT`, and `SERVICEBUSLITE_EXPLORER_PORT` ports to run
multiple tool brokers and Explorer hosts concurrently. See the
[Explorer guide](management-ui.md) and [browser safety](browser-safety.md).

## Managed debugging from source

To run the same broker host from source under the managed runtime (without
packing the tool), use the Native project entry point:

```sh
dotnet run --project src/ServiceBusLite.Native
```

## Build and install from a local feed

To pack and install from source instead of NuGet.org, run from the repository
root:

```sh
dotnet pack src/ServiceBusLite.Tool/ServiceBusLite.Tool.csproj -c Release -o "./local feed"
```

Use only a trusted local folder. Install the exact version into a private tool
directory:

```sh
dotnet tool install ServiceBusLite --version 0.2.0 \
  --source "./local feed" --tool-path "./local tools"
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
