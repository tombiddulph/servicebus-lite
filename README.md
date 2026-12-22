# servicebus-lite

A local, clean-room Azure Service Bus emulator for development and testing.
Run a single process with in-memory storage or SQLite, then use your existing
AMQP client or the built-in offline Explorer. No Azure subscription or SQL
Server is required. This independent project is not affiliated with or endorsed by Microsoft.

**Status: development preview.** The executable serves AMQP on `127.0.0.1:5672` and queue administration on `127.0.0.1:5300`. It accepts development credentials without validating them. Use synthetic data only.

## Quick start

From the repository root with the [.NET 11 SDK](global.json), run:

```sh
dotnet run --project src/ServiceBusLite
```

Open [Explorer](http://127.0.0.1:5300/$explorer/) and select **Entities → orders → Send message**. Enter a test body, send it, then choose its sequence number to inspect it without consuming it. Use **Receive messages** to lock and settle deliveries. [Explorer](docs/management-ui.md) works offline and shares the administration port with the [local JSON API](docs/management-api.md). Both can change or delete data. Set `SERVICEBUSLITE_UI_ENABLED=false` to disable them. Container binds require [explicit opt-in](docs/docker.md).

Connect a local messaging client with this development connection string:

```text
Endpoint=sb://localhost;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
```

See [tested SDK versions and limitations](docs/compatibility.md#sdks).
For containers, follow the [local Docker build and run instructions](docs/docker.md).
Stop the broker with Ctrl+C. In-memory data is discarded on shutdown.

## Configuration

TLS and SAS policy validation are optional and off by default. Configure `SERVICEBUSLITE_TLS_CERT_PATH` (plus optional key path/password), `SERVICEBUSLITE_SAS_POLICIES_PATH` and the expected `SERVICEBUSLITE_SAS_NAMESPACE_HOST` with synthetic credentials to require `amqps` and validate HMAC-SHA256 SAS tokens; see [local TLS and SAS validation](docs/compatibility.md#local-tls-and-sas-validation) for policy format, fail-closed rules and limitations. HTTP administration remains plaintext and unauthenticated.

With no configuration file, startup creates the `orders` queue. Set `SERVICEBUSLITE_CONFIG_PATH` to a file like [samples/Config.json](samples/Config.json) to declare queues, topics and subscriptions. Startup validates the file and adds missing queues in one transaction; existing queue definitions take precedence. Topics and subscriptions are loaded from the file at every startup and support [correlation and SQL rules](docs/filters.md).

Use the administration client with `Endpoint=sb://localhost:5300;` and the same credentials to manage queues, topics, subscriptions, and rules. Topics and subscriptions loaded from `Config.json` are read-only in the client. Default TTL, lock duration, maximum delivery count, and dead-lettering on expiration are applied at runtime. Existing messages and locks retain their original deadlines after a settings update.

Storage is in memory by default. Set `SERVICEBUSLITE_METADATA_PATH` to a SQLite file in an existing directory to retain SDK-created entities, rules, and messages, including schedules and dead letters, across restarts. Keep the file and its SQLite WAL sidecars together and use one running emulator per file. Keep the same `Config.json` to recover configured subscription messages.

`GET http://127.0.0.1:5300/health` returns `{"ready":true}` (200) when AMQP is listening and `{"ready":false}` (503) while the HTTP server is running without a ready AMQP listener.

[OpenTelemetry](docs/telemetry.md) is off by default. Set `SERVICEBUSLITE_OTEL_ENABLED=true` to export traces and metrics to an OTLP collector. Set `OTEL_EXPORTER_OTLP_ENDPOINT` to choose the endpoint. For redacted JSON operation lines on stdout without a collector, set `SERVICEBUSLITE_OPERATION_LOGS=true`; see [operation logs](docs/telemetry.md#operation-logs).

Set `SERVICEBUSLITE_PROMETHEUS_ENABLED=true` to enable Prometheus scraping at `/metrics` independently of OTLP export.

## Why build this?

The official Azure Service Bus emulator is a useful development tool, but it imposes quotas that get in the way of realistic tests and it does not persist state across restarts. `servicebus-lite` aims to be a drop-in local endpoint for day-to-day development that:

- works with the official SDKs (`.NET`, Python, JavaScript, Java, Go) over AMQP 1.0 TCP using `UseDevelopmentEmulator=true` connection strings
- lets you declare entities in a config file or manage them with the official administration clients
- supports one local namespace with no fixed count limits on entities, subscriptions, filters or concurrent connections
- persists messages and entities across restarts (SQLite) with an optional pure in-memory mode
- runs as a single process with no external database

## Out of scope

- production use, SLAs, high availability, geo-disaster recovery
- partitioned entities
- JMS
- AMQP over WebSockets
- Microsoft Entra ID / RBAC, virtual network, managing remote Azure namespaces
- management-plane Azure Resource Manager integration

See [docs/scope.md](docs/scope.md) for the detailed feature matrix.

## Documentation

- [docs/scope.md](docs/scope.md) — in-scope features, explicit non-goals, quota policy
- [docs/architecture.md](docs/architecture.md) — proposed components, tech choices, clean-room policy
- [docs/message-lifecycle.md](docs/message-lifecycle.md) — delivery, settlement and recovery contract
- [Compatibility matrix](docs/compatibility.md#sdks) — messaging, administration, framework and platform results with runnable checks
- [Roadmap](docs/roadmap.md) — priorities, milestones and release criteria
- [docs/management-ui.md](docs/management-ui.md) — local Explorer, diagnostics and Aspire hosting: scope and implementation status
- [Aspire hosting](src/ServiceBusLite.Aspire.Hosting/README.md) — start a local broker from a .NET 11 AppHost using Aspire 17
- [Aspire orders sample](samples/Aspire/README.md) — trace a failed order and send a corrected copy from Explorer
- [docs/docker.md](docs/docker.md) — build and run the non-root container
- [docs/arm64.md](docs/arm64.md) — native ARM64 status, architecture guard and checklist
- [docs/functions.md](docs/functions.md) — isolated Azure Functions Service Bus trigger Docker probe
- [docs/migration.md](docs/migration.md) — migrate from Microsoft's emulator, choose a runtime and troubleshoot setup failures

## Contributing and security

Run `dotnet test -c Release` to check the solution. See [Contributing](CONTRIBUTING.md)
for SDK checks and clean-room requirements, and [Security](SECURITY.md) for
private vulnerability reporting and local safety limits.

## License

Service Bus Lite is licensed under the [Apache License, Version 2.0](LICENSE).
See [third-party notices](THIRD-PARTY-NOTICES.md)
for bundled components and dependency inventories.
