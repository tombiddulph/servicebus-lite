# ServiceBus Lite for Testcontainers

Run a single-container Azure Service Bus emulator in your .NET 10 (LTS) or .NET 11 integration tests with [Testcontainers for .NET](https://dotnet.testcontainers.org/) — no SQL Server sidecar, no EULA acceptance, and no fixed entity quotas. Backed by the headless native image `ghcr.io/tombiddulph/servicebus-lite:0.3.0-preview.1` (also on Docker Hub as `tombiddulph/servicebus-lite:0.3.0-preview.1`).

> For local development and testing only with synthetic data on a trusted machine; see [SECURITY.md](https://github.com/tombiddulph/servicebus-lite/blob/main/SECURITY.md). This independent project is not affiliated with or endorsed by Microsoft.

## Install

Depends only on `Testcontainers` — bring your own test framework (xUnit, NUnit, MSTest, or TUnit) and Service Bus client SDK.

```bash
dotnet add package ServiceBusLite.Testcontainers --version 0.3.0-preview.1
dotnet add package Azure.Messaging.ServiceBus --version 7.21.0
```

## Quick start

```csharp
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using ServiceBusLite.Testcontainers;

await using var container = new ServiceBusLiteBuilder().Build();
await container.StartAsync();

var admin = new ServiceBusAdministrationClient(container.GetAdministrationConnectionString());
await admin.CreateQueueAsync("invoices");

await using var client = new ServiceBusClient(container.GetConnectionString());
await using var sender = client.CreateSender("invoices");
await sender.SendMessageAsync(new ServiceBusMessage("hello"));
```

By default `ServiceBusLiteBuilder` pulls `ghcr.io/tombiddulph/servicebus-lite:0.3.0-preview.1`, sets `SERVICEBUSLITE_CONTAINER_BIND=true`, binds dynamic loopback (`127.0.0.1`) host ports for AMQP (`5672`) and HTTP administration (`5300`) on local Docker daemons, and waits until `GET /health` returns HTTP `200` with `{"ready":true}`. Standard Testcontainers `Hostname` resolution and the default Resource Reaper (Ryuk) apply, and the broker creates a default `orders` queue when no `Config.json` is supplied.

## Key methods

| Member | Purpose |
| --- | --- |
| `WithConfigFile(string filePath)` | Copies a host `Config.json` snapshot to `/app/Config.json` and sets `SERVICEBUSLITE_CONFIG_PATH`. |
| `WithConfigJson(string configJson)` | Copies inline `Config.json` content to `/app/Config.json` and sets `SERVICEBUSLITE_CONFIG_PATH`. |
| `WithLocalImage(string tag = "local")` | Uses a locally built `servicebus-lite:<tag>` image with `PullPolicy.Never`. |
| `GetConnectionString()` | Returns the AMQP messaging connection string (`UseDevelopmentEmulator=true`). |
| `GetAdministrationConnectionString()` | Returns the HTTP administration connection string targeting the mapped port `5300`. |
| `GetAmqpPort()` / `GetAdministrationPort()` | Returns the mapped host ports (`ushort`). |

Standard `Testcontainers` methods — including `.WithEnvironment(...)`, `.WithVolumeMount(...)`, and `.WithNetwork(...)` — remain directly available, for example to persist state in SQLite across container restarts.

## Guides and licence

- [Testcontainers guide](https://github.com/tombiddulph/servicebus-lite/blob/main/docs/testcontainers.md) — xUnit, NUnit, and MSTest examples, topology seeding, SQLite persistence, MassTransit/Wolverine notes, local images, and migrating from Microsoft's `Testcontainers.ServiceBus`
- [Security policy](https://github.com/tombiddulph/servicebus-lite/blob/main/SECURITY.md) — local-only defaults and vulnerability reporting
- [Third-party notices](https://github.com/tombiddulph/servicebus-lite/blob/main/THIRD-PARTY-NOTICES.md) — bundled components

The package root contains `README.md`, `LICENSE` and `THIRD-PARTY-NOTICES.md`. Service Bus Lite is licensed under the [Apache License, Version 2.0](https://github.com/tombiddulph/servicebus-lite/blob/main/LICENSE).
