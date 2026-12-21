# Architecture

## Clean-room policy

Everything in this repository is built from public, legitimate sources only:

- OASIS AMQP 1.0 specification and the AMQP management extension
- Microsoft's public Azure Service Bus documentation (protocol guidance, quotas, error codes, connection strings)
- The official open-source Azure Service Bus client SDKs (for example `Azure.Messaging.ServiceBus` for .NET and `azure-servicebus` for Python)
- Black-box observation of the published Azure Service Bus emulator container and/or a development instance of Azure Service Bus

No proprietary binaries or proprietary artifacts are used, stored, or referenced here.

## Components

```
Client SDKs (AMQP 1.0, TCP 5672)
            |
        +---v-----------------------------+   Admin SDKs (HTTP 5300)
        |  AmqpGateway (AMQP listener)   |
        |  - connection / session / link |
        |  - SAS / CBS handshake         |
        |  - $management messaging calls  |        |
        +---+-----------------------------+   +----v----------+
            |                                 | Admin API     |
            |                                 | REST/Atom XML |
            |<--------------------------------+---------------+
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

- **AmqpGateway** — handles link attach, credit, drain, delivery settlement and AMQP `$management` messaging operations such as peek, scheduling, deferred retrieval and lock renewal.
- **Broker** — protocol-independent domain logic: entity model, routing, subscriptions, rule evaluation, message lifecycle (enqueue, lock, renew, complete, abandon, defer, dead-letter, expire), scheduled messages.
- **Filters** — correlation filter evaluation and a SQL filter/action parser limited to the documented supported subset.
- **Store** — pluggable persistence. In-memory for tests, SQLite for durability across restarts.
- **Admin** — Kestrel in the same process serves HTTP entity administration and health checks. Both protocols and the `Config.json` loader share the broker's entity state.

## Local management and Aspire (post-MVP)

The [management specification](management-ui.md) tracks implementation separately from SDK compatibility.
`ServiceBusLite.Management` defines the read contracts. It has no project dependencies.
`AmqpHost.CreateManagementReader()` resolves the live entities and takes bounded snapshots.
The offline `ServiceBusLite.Explorer` Razor library consumes the reader directly. The planned
JSON API will use the same reader. Keep HTTP, AMQP decoding and SQLite types out of the contracts.
Queue state transitions, synchronization and commit boundaries stay in the broker.

Aspire hosting belongs in a separate AppHost package. It starts the broker as a resource and
supplies connection information to applications using the official SDKs. The standalone
executable must start without Aspire, an internet connection or a telemetry collector.

## Local safety and overload

Bind both listeners to loopback by default. External binding requires explicit opt-in and a warning: development authentication accepts placeholder credentials. Publish container ports on the host's loopback interface. Never log credentials, CBS tokens or message bodies by default.

Bound buffered work with AMQP credit and frame/message size checks. Slow consumers and busy storage must apply backpressure. Report a failed write to the client without acknowledging the operation. Test oversized input, stalled consumers and a full disk.

## Startup and recovery

Validate the entire configuration before making changes. Reject enabled unsupported features. Apply missing entities and rules atomically. Preserve stored settings on conflicts and warn; removing an entry from config leaves its stored data intact. An entity deleted through the admin client and still in config will be recreated empty at startup. Data removal requires an explicit operation.

In SQLite mode use WAL, short transactions and indexed availability and deadline queries. Recover outstanding work before reporting ready. See [message lifecycle](message-lifecycle.md) for transaction boundaries and recovery tests.

## Tech choices

- **.NET 11**, C#
- **AMQPNetLite** for AMQP 1.0 framing and link state machines. Its listener supports the SDK's CBS handshake, GUID delivery tags and receiver drain.
- **Microsoft.Data.Sqlite** for persistence
- **xUnit** for unit tests; integration/conformance tests drive the official SDKs against a running instance
- Single executable, no external services

## Quality gates

- Unit tests per component
- Conformance suite using the official .NET SDK first, then Python/JavaScript
- `dotnet format` / analyzers clean
- Each issue has acceptance criteria; issues in the MVP milestone map to test cases
