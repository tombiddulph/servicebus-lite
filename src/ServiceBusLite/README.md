# ServiceBusLite

`ServiceBusLite` is a local Azure Service Bus emulator for development and
testing, packaged as a .NET tool. It runs as a single process with in-memory
storage or SQLite and includes an offline Explorer. No Azure subscription or SQL
Server is required. This independent project is not affiliated with or endorsed
by Microsoft.

**Preview version: `0.1.0-preview.1`.** The examples below use a local feed
containing `ServiceBusLite.0.1.0-preview.1.nupkg`.

## Local safety

This preview is for local development and testing only. Do not use it in
production or expose its listeners on a public interface.

- Install only the exact package you built or obtained from a trusted local
  feed. Do not add an untrusted feed to install this package.
- The AMQP listener on `127.0.0.1:5672` and HTTP administration listener on
  `127.0.0.1:5300` are loopback-only by default. They use plaintext and accept
  development credentials without validating them; use synthetic data only.
- `SERVICEBUSLITE_CONTAINER_BIND=true` opts into all interfaces and is intended
  for container networking only. Keep published ports on loopback and do not
  expose them publicly.
- Explorer and the HTTP administration API are privileged and unauthenticated.
  Set `SERVICEBUSLITE_UI_ENABLED=false` to disable both. Optional AMQP TLS and
  SAS validation are off by default; HTTP administration remains plaintext and
  unauthenticated. See [local TLS and SAS validation](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/compatibility.md#local-tls-and-sas-validation).
- Stop the broker before moving or backing up a SQLite database. Keep the
  database and its WAL sidecars together, and run one emulator per file.

## Install from a trusted local feed

Use the .NET 11 SDK (it includes the .NET 11 and ASP.NET Core 11 shared
runtimes). Copy `ServiceBusLite.0.1.0-preview.1.nupkg` to a trusted local folder
and install the exact version into a private tool directory:

```sh
dotnet tool install ServiceBusLite --version 0.1.0-preview.1 \
  --source "/path/to/local feed" --tool-path "./local tools"
"./local tools/servicebus-lite"
```

In PowerShell, launch with `& ".\local tools\servicebus-lite.exe"`. You can also
run the installed command by absolute path from another directory.

## Run locally

The broker starts on `127.0.0.1:5672` with the `orders` queue. HTTP
administration and `/health` use `127.0.0.1:5300`. Check readiness:

```sh
curl -fsS http://127.0.0.1:5300/health
```

It returns `{"ready":true}` with HTTP 200 after AMQP is ready. Open
[Explorer](http://127.0.0.1:5300/$explorer/) with WebSockets enabled, or set
`SERVICEBUSLITE_UI_ENABLED=false` to disable the UI, its WebSocket endpoint and
the local management API.

Use the AMQP port with `ServiceBusClient` and the HTTP port with
`ServiceBusAdministrationClient`:

```text
Endpoint=sb://127.0.0.1:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
```

For HTTP administration, use `Endpoint=sb://127.0.0.1:5300;` with the same
placeholder credentials.

To run a second instance alongside the defaults, choose two unused, distinct
ports from 1 to 65535 and a separate SQLite file:

```sh
SERVICEBUSLITE_AMQP_PORT=15672 SERVICEBUSLITE_ADMIN_PORT=15300 \
  SERVICEBUSLITE_METADATA_PATH="second broker.db" "./local tools/servicebus-lite"
```

Storage defaults to memory. Set `SERVICEBUSLITE_METADATA_PATH` to persist data;
relative paths resolve from the working directory. Set
`SERVICEBUSLITE_CONFIG_PATH` to a readable `Config.json` to declare queues,
topics, subscriptions and rules. The [sample configuration](https://github.com/tombiddulph/servicebus-lite/blob/main/samples/Config.json)
declares an `orders` queue and an `events` topic with `all` and `west`
subscriptions. Stop the broker with Ctrl+C or SIGTERM and wait for exit before
reusing its ports or SQLite file.

Optional settings include `SERVICEBUSLITE_TLS_CERT_PATH`,
`SERVICEBUSLITE_SAS_POLICIES_PATH` and `SERVICEBUSLITE_SAS_NAMESPACE_HOST` for
local TLS and SAS validation, `SERVICEBUSLITE_OTEL_ENABLED=true` for OTLP
telemetry, `SERVICEBUSLITE_PROMETHEUS_ENABLED=true` for `/metrics`, and
`SERVICEBUSLITE_OPERATION_LOGS=true` for redacted operation logs.

## Package contents and license

The package root contains `README.md`, `LICENSE` and
`THIRD-PARTY-NOTICES.md`. Service Bus Lite is licensed under the
[Apache License, Version 2.0](https://github.com/tombiddulph/servicebus-lite/blob/main/LICENSE).
See the [third-party notices](https://github.com/tombiddulph/servicebus-lite/blob/main/THIRD-PARTY-NOTICES.md)
for bundled components and dependency inventories.

See the [tool guide](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/dotnet-tool.md),
[compatibility matrix](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/compatibility.md),
[migration guide](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/migration.md),
and [security policy](https://github.com/tombiddulph/servicebus-lite/blob/main/SECURITY.md)
for more details.
