# Architecture

For the rationale behind the transport and Explorer process split, see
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
AMQP clients (5672)    Atom SDKs (5300)       Browser (5301)
      |                       |                    |
      +-----------+-----------+             Explorer.Host
                  |                                |
         ServiceBusLite.Native <-- authenticated local pipe (opt-in)
                  |
         ServiceBusLite.Broker
                  |
           Memory or SQLite
```

- **`ServiceBusLite.Native`** — Headless Native AOT broker. `ServiceBusLite.Tool` calls the same entry point under the managed runtime.
  - `AmqpHost`: AMQP 1.0 connections, sessions, links, credit, drain, settlement, CBS handshake, and `$management` operations.
  - `NativeRouting`: topic fan-out, scheduling and forwarding chains.
  - `NativeTransactions`: bounded AMQP local transactions.
  - `Administration`: Kestrel HTTP/Atom administration and `/health`, sharing live state with `Config.json` seeding.
  - `Diagnostics`: connection tracking, operation history, OpenTelemetry activities, local metrics, and Prometheus output.
  - `Security`: optional local TLS and SAS policies.
- **`ServiceBusLite.Broker`** — Protocol-independent broker core: queues, lifecycle transitions, metadata store, correlation/SQL filters and actions, duplicate detection, and in-memory or SQLite write-through persistence.
- **`ServiceBusLite.Management`** — Dependency-free read/command contracts shared by the JSON API and Explorer, keeping HTTP, AMQP, and SQLite types out of management contracts.
- **`ServiceBusLite.Explorer.Host`** — Separate managed process serving the offline `ServiceBusLite.Explorer` Razor Class Library and JSON API under `/$explorer`. The broker owns the storage, locks and receive sessions. See [management UI](../management-ui.md).
- **`ServiceBusLite.Aspire.Hosting`** — Optional AppHost package that starts the container or `.NET` tool broker, monitors entity counts, and supplies SDK connection strings. Source-only repository modules (`ServiceBusLite.Aspire.Hosting.Azure` and `ServiceBusLite.Aspire.Hosting.InProcess`) add `AddAzureServiceBus` run-mode substitution and in-process AppHost testing via `<ProjectReference>`. The standalone host starts without Aspire, network access, or telemetry collectors.
- **`ServiceBusLite.Testing`** — Embedded in-process test host (`ServiceBusLiteHost`) that starts isolated brokers on dynamic loopback ports with optional SQLite storage, `Config.json` seeding, and deterministic manual broker time ([testing guide](../testing.md)).

## Safety, overload, and recovery

- **Local safety:** Loopback-bound by default with development credentials unless local TLS/SAS policies are configured; see [SECURITY.md](../../SECURITY.md) and [browser safety](../browser-safety.md).
- **Backpressure:** AMQP link credit and frame/message limits bound buffered work. Failed storage writes return errors without acknowledging client operations.
- **Startup and SQLite recovery:** Configuration is validated before applying changes; unsupported enabled features fail startup. Missing entities seed atomically, stored settings win on conflicts with a warning, and deleted entities still listed in `Config.json` recreate empty on restart. SQLite uses WAL mode with `synchronous=NORMAL` by default ([configurable](../migration.md#runtime-administration-and-storage)), short transactions, prepared statements, lifecycle-only updates, and indexed deadline queries, recovering state before `/health` reports ready ([message lifecycle](message-lifecycle.md)).

## Technology choices

- **.NET 11 (C#)** — single executable, no external services
- **Microsoft.Azure.Amqp 2.7.5** — AMQP 1.0 transport, framing, session and link state machines. The host implements CBS, settlement and drain.
- **Microsoft.Data.Sqlite** — durable local storage
- **xUnit** — unit and official-SDK conformance suites
