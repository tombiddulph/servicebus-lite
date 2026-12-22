# Run as a .NET tool

Migrating from Microsoft's emulator? See the
[migration and troubleshooting guide](migration.md).

Build the existing `ServiceBusLite` tool package with the .NET 11 SDK. From the repository root:

```sh
dotnet pack src/ServiceBusLite/ServiceBusLite.csproj -c Release -o ./src/ServiceBusLite/bin/tool-packages
```

For an offline install, copy `ServiceBusLite.0.1.0-preview.1.nupkg` from `tool-packages` to a trusted local folder. The destination needs the .NET 11 SDK for `dotnet tool install`. The tool uses the .NET 11 and ASP.NET Core 11 shared runtimes included with that SDK. Building from source also requires the project's NuGet dependencies in a local cache or an accessible feed.

From any directory, point `--source` at the folder containing the package. Pin `--version` to the package you copied and install into a private tool directory:

```sh
dotnet tool install ServiceBusLite --version 0.1.0-preview.1 --source "/path/to/local feed" --tool-path "./local tools"
"./local tools/servicebus-lite"
```

In PowerShell, launch with `& ".\local tools\servicebus-lite.exe"`. You can also run the installed command by absolute path from another directory.

## Endpoints and storage

The broker starts on `127.0.0.1:5672` with the `orders` queue. HTTP administration and `/health` use `127.0.0.1:5300`. Use the AMQP port with `ServiceBusClient` and the HTTP port with `ServiceBusAdministrationClient`:

```text
Endpoint=sb://127.0.0.1:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
```

Open [Explorer](management-ui.md) at `http://127.0.0.1:5300/$explorer/` or set `SERVICEBUSLITE_UI_ENABLED=false` to disable the UI, its WebSocket endpoint and the local management API.

To run a second instance alongside the defaults, choose two unused, distinct decimal ports from 1 to 65535:

```sh
SERVICEBUSLITE_AMQP_PORT=15672 SERVICEBUSLITE_ADMIN_PORT=15300 \
  SERVICEBUSLITE_METADATA_PATH="second broker.db" "./local tools/servicebus-lite"
```

Wait for `http://127.0.0.1:15300/health` to return HTTP 200 with `{"ready":true}` before sending. During startup the connection may be refused or health may return 503. Port overrides keep both listeners on loopback. Only `SERVICEBUSLITE_CONTAINER_BIND=true` opts into all interfaces for [Docker](docker.md). By default development credentials are accepted without validation; use synthetic data only. Optional [local TLS and SAS policy validation](compatibility.md#local-tls-and-sas-validation) is configured with `SERVICEBUSLITE_TLS_CERT_PATH`, optional key variables, `SERVICEBUSLITE_SAS_POLICIES_PATH` and the required `SERVICEBUSLITE_SAS_NAMESPACE_HOST`; HTTP administration remains unauthenticated.

Set `SERVICEBUSLITE_CONFIG_PATH` to a readable [Config.json](../samples/Config.json) to declare entities. Storage defaults to memory. For persistence, use a separate SQLite file per instance in an existing writable directory. Relative paths resolve from the working directory. Stop with Ctrl+C or SIGTERM and wait for exit before reusing the ports and file. Keep the database and its WAL sidecars together. Restart with the same paths to recover messages.

To verify a build from the repository root, run `dotnet test tests/ServiceBusLite.Conformance -c Release --filter FullyQualifiedName~PackagedToolTests`. It packs to a temporary feed, installs to an isolated directory and exercises both instances with the official SDK.
