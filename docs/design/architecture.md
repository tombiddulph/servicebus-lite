# Architecture

For the planned transport replacement and Explorer process split, see
[ADR: Native AOT broker and separate Explorer](adr-native-aot.md).

## Clean-room policy

This repository uses public, legitimate sources only:

- OASIS AMQP 1.0 specification and AMQP management extension
- Microsoft's public Azure Service Bus documentation (protocol guidance, quotas, error codes, connection strings)
- Official open-source Azure Service Bus SDKs (such as `Azure.Messaging.ServiceBus` and `azure-servicebus`)
- Black-box observation of Microsoft's published emulator container or a development Azure Service Bus namespace

No proprietary binaries or artefacts are used, stored, or referenced.

## Projects and components

```text
Client SDKs (AMQP 1.0, TCP 5672)       Admin SDKs & Browser (HTTP 5300)
          |                                          |
  +-------v------------------------+     +-----------v--------------------+
  | ServiceBusLite                 |     | ServiceBusLite.Administration  |
  | - AmqpHost, TopicEndpoint      |<--->| - Kestrel HTTP/Atom XML API    |
  | - TransactionCoordinator       |     | - /health, /$explorer/api/v1   |
  | - Diagnostics, Security        |     | - ServiceBusLite.Explorer      |
  +-------+------------------------+     +-----------+--------------------+
          |                                          |
          +--------------------+---------------------+
                               |
                +--------------v--------------+
                | ServiceBusLite.Broker       |
                | - Queues, metadata, filters |
                | - InMemory / SQLite stores  |
                +-----------------------------+
```

- **`ServiceBusLite`** — Standalone host executable and .NET tool:
  - `AmqpHost`: AMQP 1.0 connections, sessions, links, credit, drain, settlement, CBS handshake, and `$management` operations.
  - `TopicEndpoint`: topic fan-out and local forwarding chains.
  - `TransactionCoordinator`: bounded AMQP local transactions.
  - `Administration`: in-process Kestrel server for HTTP/Atom administration, `/health`, `/$explorer/api/v1`, and optional Explorer hosting, sharing live state with `Config.json` seeding.
  - `Diagnostics`: connection tracking, operation history, OpenTelemetry activities, local metrics, and Prometheus output.
  - `Security`: optional local TLS and SAS policies.
- **`ServiceBusLite.Broker`** — Protocol-independent broker core: queues, lifecycle transitions, metadata store, correlation/SQL filters and actions, duplicate detection, and in-memory or SQLite write-through persistence.
- **`ServiceBusLite.Management`** — Dependency-free read/command contracts shared by the JSON API and Explorer, keeping HTTP, AMQP, and SQLite types out of management contracts.
- **`ServiceBusLite.Explorer`** — Offline Blazor Razor Class Library mounted at `/$explorer` ([management UI](../management-ui.md)).
- **`ServiceBusLite.Aspire.Hosting`** — Optional AppHost package that starts the broker and supplies SDK connection strings. The standalone host starts without Aspire, network access, or telemetry collectors.
- **`ServiceBusLite.Testing`** — Embedded in-process test host (`ServiceBusLiteHost`) that starts isolated brokers on dynamic loopback ports with optional SQLite storage, `Config.json` seeding, and deterministic manual broker time ([testing guide](../testing.md)).

## Safety, overload, and recovery

- **Local safety:** Loopback-bound by default with development credentials unless local TLS/SAS policies are configured; see [SECURITY.md](../../SECURITY.md) and [browser safety](../browser-safety.md).
- **Backpressure:** AMQP link credit and frame/message limits bound buffered work. Failed storage writes return errors without acknowledging client operations.
- **Startup and SQLite recovery:** Configuration is validated before applying changes; unsupported enabled features fail startup. Missing entities seed atomically, stored settings win on conflicts with a warning, and deleted entities still listed in `Config.json` recreate empty on restart. SQLite uses WAL mode with `synchronous=NORMAL` by default ([configurable](../migration.md#runtime-administration-and-storage)), short transactions, prepared statements, lifecycle-only updates, and indexed deadline queries, recovering state before `/health` reports ready ([message lifecycle](message-lifecycle.md)).

## Technology choices

- **.NET 11 (C#)** — single executable, no external services
- **AMQPNetLite** — AMQP 1.0 framing, link state machines, CBS handshake, GUID delivery tags, and drain
- **Microsoft.Data.Sqlite** — durable local storage
- **xUnit** — unit and official-SDK conformance suites
