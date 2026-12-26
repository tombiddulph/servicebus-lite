# ServiceBusLite.Mcp

`ServiceBusLite.Mcp` is an optional, read-only [Model Context Protocol](https://modelcontextprotocol.io/)
(MCP) server for diagnosing a local Service Bus Lite emulator over stdio. It
uses the local management channel to inspect broker state without consuming
messages or changing entities. This independent project is not affiliated with
or endorsed by Microsoft.

[Setup and diagnostic examples](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/mcp.md).

## Requirements

- The .NET 11 SDK (which includes the .NET 11 runtime). No Docker or Azure
  subscription is required; the broker and this tool run as local processes.
- A local Service Bus Lite broker started by the same OS user with
  `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true`.
- An MCP client that can launch a local stdio command (for example, a coding
  agent configured with a versioned `servicebus-lite-mcp` entry).

The tool uses stdio only: stdout carries MCP protocol messages, so do not print
or wrap its standard output. It connects lazily on the first tool call and
never accepts endpoints or credentials from tool arguments.

## Install and configure

Pin the tool to the same version as your broker. For example:

```sh
dotnet tool install ServiceBusLite.Mcp --version 0.2.0-preview.2 --tool-path "./local tools"
```

Alternatively, from the repository root, pack and install a local build:

```sh
dotnet pack src/ServiceBusLite.Mcp/ServiceBusLite.Mcp.csproj -c Release -o "./local feed" -p:Version=0.1.1-local.1
dotnet tool install ServiceBusLite.Mcp --version 0.1.1-local.1 \
  --source "./local feed" --tool-path "./local tools"
```

In PowerShell, launch a `--tool-path` install with
`& ".\local tools\servicebus-lite-mcp.exe"`. Point your MCP client's stdio
command at the installed `servicebus-lite-mcp` executable (or `.exe` on
Windows), with no endpoint or credential arguments.

Start the broker with local management enabled in another terminal:

```sh
SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true servicebus-lite
```

The broker must run as the same OS user and in the same OS namespace. The
private local management channel cannot connect across Windows sessions,
containers or Docker boundaries. To run a second isolated broker and MCP server
pair, set the same `SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE` (1-24 ASCII
letters, digits, or internal hyphens) on the broker and on the MCP process,
alongside distinct broker AMQP and administration ports.

## Safety and data

Service Bus Lite is intended for local development and testing with **synthetic
data only**. Do not point this tool at production namespaces or real customer
payloads. MCP clients and the models or services behind them can forward tool
outputs to remote locations. Review your client's data-handling settings before
connecting, and never include credentials in tool arguments or documents.

The server is read-only and fails closed when local management is disabled,
unavailable or on an incompatible protocol version. It reconnects on the next
call after a broker restart; outstanding requests fail rather than replay.

## Troubleshooting and uninstallation

- **Unavailable endpoint:** confirm the broker is running with
  `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true` and that the MCP client launches
  the tool as the broker's OS user.
- **Named instance mismatch:** confirm the broker and MCP process have the same
  `SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE` value.
- **Invalid instance name:** use 1-24 ASCII letters, digits, or internal
  hyphens, or unset the variable.
- **Docker:** local management is intentionally unavailable from a separate
  container; run both processes on the same host and user.
- **Uninstall:** remove the client entry, then run
  `dotnet tool uninstall ServiceBusLite.Mcp --tool-path "./local tools"`.

See the [MCP guide](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/mcp.md)
for versioned client configuration examples and the full troubleshooting
guide.

## Documentation and licence

The package root contains `README.md`, `LICENSE` and `THIRD-PARTY-NOTICES.md`.
Service Bus Lite is licensed under the
[Apache License, Version 2.0](https://github.com/tombiddulph/servicebus-lite/blob/main/LICENSE);
see [THIRD-PARTY-NOTICES.md](https://github.com/tombiddulph/servicebus-lite/blob/main/THIRD-PARTY-NOTICES.md)
for bundled components.
