# Architecture

## Clean-room policy

Everything in this repository is built from public, legitimate sources only:

- OASIS AMQP 1.0 specification and the AMQP management extension
- Microsoft's public Azure Service Bus documentation (protocol guidance, quotas, error codes, connection strings)
- The official open-source Azure Service Bus client SDKs (for example `Azure.Messaging.ServiceBus` for .NET and `azure-servicebus` for Python)
- Black-box observation of the published Azure Service Bus emulator container and/or a development instance of Azure Service Bus

No proprietary binaries, decompiled output, or reverse-engineered artifacts are used, stored, or referenced here.

## Components

```
Client SDKs (AMQP 1.0, TCP 5672)
            |
        +---v-----------------------------+
        |  AmqpGateway (AMQP listener)   |
        |  - connection / session / link |
        |  - SAS / CBS handshake         |
        |  - $management request handling|
        +---+-----------------------------+
            |
        +---v-----------------------------+
        |  Broker                        |
        |  - EntityManager (queues,      |
        |    topics, subscriptions,      |
        |    rules)                      |
        |  - Router (fan-out, filters)   |
        |  - QueueEngine (locks, TTL,    |
        |    scheduled, DLQ, delivery)   |
        +---+-----------------------------+
            |
        +---v-----------------------------+
        |  Store                         |
        |  - InMemory                    |
        |  - Sqlite (write-through)      |
        +--------------------------------+
```

- **AmqpGateway** — hosts the AMQP 1.0 listener. Handles link attach, credit/flow, delivery settlement, and the AMQP management node (`$management`) that the SDKs use for entity operations. Also exposes the small HTTP surface management clients require, if any.
- **Broker** — protocol-independent domain logic: entity model, routing, subscriptions, rule evaluation, message lifecycle (enqueue, lock, renew, complete, abandon, defer, dead-letter, expire), scheduled messages.
- **Filters** — correlation filter evaluation and a SQL filter/action parser limited to the documented supported subset.
- **Store** — pluggable persistence. In-memory for tests, SQLite for durability across restarts.
- **Admin** — `Config.json` loader (same shape as the vendor emulator) plus management API handlers for the official administration clients.

## Tech choices

- **.NET 10 (LTS)**, C#
- **AmqpNetLite** (MIT) or **Microsoft.Azure.Amqp** (MIT) for AMQP 1.0 framing and link state machines
- **Microsoft.Data.Sqlite** for persistence
- **xUnit** for unit tests; integration/conformance tests drive the official SDKs against a running instance
- Single executable, no external services

## Quality gates

- Unit tests per component
- Conformance suite using the official .NET SDK first, then Python/JavaScript
- `dotnet format` / analyzers clean
- Each issue has acceptance criteria; issues in the MVP milestone map to test cases
