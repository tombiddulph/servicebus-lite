# ServiceBusLite

`ServiceBusLite` is a local Azure Service Bus emulator for development and
testing, packaged as a .NET tool. It runs as a single process with in-memory or
SQLite storage and supports a separate offline Explorer, with no Azure subscription or
SQL Server required. This independent project is not affiliated with or endorsed
by Microsoft.

**Version:** [0.2.0 on NuGet.org](https://www.nuget.org/packages/ServiceBusLite/0.2.0).
For Windows, Linux or Apple Silicon macOS without .NET, see the [native downloads](https://github.com/tombiddulph/servicebus-lite/releases/tag/v0.2.0).

## Install and quick start

Requires the .NET 11 SDK (which includes the .NET 11 and ASP.NET Core 11 shared
runtimes).

Run in one command with `dnx`:

```sh
dnx ServiceBusLite@0.2.0
```

Or install globally:

```sh
dotnet tool install -g ServiceBusLite --version 0.2.0
servicebus-lite
```

To install into a private local tool directory from an offline feed instead:

```sh
dotnet tool install ServiceBusLite --version 0.2.0 \
  --source "/path/to/local feed" --tool-path "./local tools"
"./local tools/servicebus-lite"
```

In PowerShell, launch a `--tool-path` install with `& ".\local tools\servicebus-lite.exe"`.

Check readiness (returns HTTP 200 and `{"ready":true}` once AMQP is ready):

```sh
curl -fsS http://127.0.0.1:5300/health
```

## Terminal dashboard

With `0.3.0-preview.2` installed, run `servicebus-lite --tui` in an interactive terminal to
start the broker with a read-only dashboard. Leave JSON operation logs off.
Press `q` or Ctrl+C to stop both the dashboard and the broker.

Use Tab to switch between queues and topics, the arrow keys to select a row,
Enter to open it and Esc to go back. Press `n` or `p` to change pages and `d`
to switch between main and dead-letter messages. Opening a message previews up
to 4 KiB of text or shows the size of a binary body.

## Endpoints and clients

The broker starts on loopback with a default `orders` queue:

- **AMQP (`ServiceBusClient`)**: `127.0.0.1:5672`
- **HTTP administration & `/health` (`ServiceBusAdministrationClient`)**: `127.0.0.1:5300`
- **Optional Explorer**: set `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true` on the broker and run the separate Explorer host under the same OS user. Its default address is `http://127.0.0.1:5301/$explorer/`.

Messaging connection string:

```text
Endpoint=sb://127.0.0.1:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
```

For `ServiceBusAdministrationClient`, use `Endpoint=sb://127.0.0.1:5300;` with
the same placeholder credentials.

## Second instance and storage

Storage defaults to in-memory. Set `SERVICEBUSLITE_METADATA_PATH` for SQLite
persistence (one emulator per file; stop with `Ctrl+C` or `SIGTERM` and wait
for exit before reusing ports or database files) and `SERVICEBUSLITE_CONFIG_PATH`
for a `Config.json` entity file (see the
[sample configuration](https://github.com/tombiddulph/servicebus-lite/blob/main/samples/Config.json)).

Validate a topology offline with `servicebus-lite validate Config.json`, or add
`--json` for machine-readable diagnostics. Exit status is 0 for valid or
warning-only configurations, 1 for validation or read errors, and 2 for usage
errors. See the [validation guide](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/config-validation.md)
for diagnostic codes and limitations.

To run a second instance alongside the defaults, choose two unused distinct
ports (`1`–`65535`):

```sh
SERVICEBUSLITE_AMQP_PORT=15672 SERVICEBUSLITE_ADMIN_PORT=15300 \
  SERVICEBUSLITE_METADATA_PATH="second broker.db" servicebus-lite
```

## Local safety

For local development and testing only with synthetic data: listeners default to
plaintext loopback without credential validation, and Explorer and HTTP
administration are unauthenticated. Install only packages from trusted feeds
and review [SECURITY.md](https://github.com/tombiddulph/servicebus-lite/blob/main/SECURITY.md)
before changing bind settings.

## Documentation and licence

- [Repository README](https://github.com/tombiddulph/servicebus-lite/blob/main/README.md) — configuration and environment variables
- [Local TLS and SAS validation](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/tls-and-sas.md) — optional AMQP TLS and SAS policy checks
- [Telemetry](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/telemetry.md) — OTLP export, Prometheus `/metrics` and operation logs
- [Tool guide](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/dotnet-tool.md), [compatibility matrix](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/compatibility.md) and [migration guide](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/migration.md)

The package root contains `README.md`, `LICENSE` and `THIRD-PARTY-NOTICES.md`.
Service Bus Lite is licensed under the
[Apache License, Version 2.0](https://github.com/tombiddulph/servicebus-lite/blob/main/LICENSE);
see [THIRD-PARTY-NOTICES.md](https://github.com/tombiddulph/servicebus-lite/blob/main/THIRD-PARTY-NOTICES.md)
for bundled components.
