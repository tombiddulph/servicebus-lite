# Scope and feature matrix

`servicebus-lite` implements the documented local feature surface of the Azure
Service Bus emulator without fixed entity-count quotas, adding durable SQLite
persistence and local developer tooling.

## Supported features

| Area | Feature | Notes |
|---|---|---|
| Transport & auth | AMQP 1.0 over TCP (`5672`) with `UseDevelopmentEmulator=true` | Plaintext and unvalidated by default; [optional TLS and local SAS policies](tls-and-sas.md) for AMQP only |
| WebSockets | [AMQP 1.0 over WebSockets](compatibility.md#amqp-over-websockets) | Opt-in on the HTTP or HTTPS administration listener; disabled by default |
| Local identity testing | [Synthetic managed identity](managed-identity.md) (experimental) | Opt-in loopback endpoint for .NET SDK messaging over AMQPS |
| Entities | Queues, topics, and subscriptions | Single/batch send, peek-lock and receive-and-delete, basic prefetch, peek, settle, defer/retrieve, lock renewal, entity suspension |
| Rules | Correlation and SQL filters and actions | See [filters](filters.md) for the supported syntax and parser limits |
| Messaging | TTL, dead-letter on expiry, max delivery count, scheduled delivery + cancel | Applied at runtime |
| Sessions | Exclusive ordered receivers on queues and subscriptions | Session locks, renewal, state, listing, deferred retrieval, and transactional settlement ([details](compatibility.md#sessions)) |
| Duplicate detection | Per-queue and per-topic `MessageId` window | Shared across sessions ([details](duplicate-detection.md)) |
| Transactions | Local AMQP `TransactionScope` | Bounded atomic sends and settlements on one connection, including cross-entity and topic fan-out ([details](compatibility.md#transactions)) |
| Auto-forwarding | Local `ForwardTo` and `ForwardDeadLetteredMessagesTo` | Ordered chains from queues and subscriptions to local queues and topics ([details](compatibility.md#local-auto-forwarding)) |
| Administration | `Config.json` + broker HTTP/HTTPS administration (`5300`) | Create/get/update/delete/list queues, topics, subscriptions, and rules; [opt-in HTTPS](https.md) via `SERVICEBUSLITE_ADMIN_HTTPS_PEM`. The listener never serves Explorer or `/$explorer/api/v1`. `EnablePartitioning` is accepted as immutable compatibility metadata on queues and topics. |
| Persistence | In-memory (default) and SQLite | Messages, locks, schedules, dead letters, sessions, duplicate history, and dynamic topology survive restarts in SQLite mode; the broker takes an exclusive file lock per metadata path |
| Packaging & tools | Headless Native AOT Docker image, five native broker archives, headless `ServiceBusLite` .NET tool (packed from `src/ServiceBusLite.Tool`), separate managed [Explorer host](management-ui.md) (portable ZIP, optional bundled `servicebus-lite-explorer` image, or source), read-only `ServiceBusLite.Mcp` .NET tool, [Aspire hosting](../src/ServiceBusLite.Aspire.Hosting/README.md) package (with source-only Azure and InProcess modules), [ServiceBusLite.Testing](testing.md) | Broker and tool ship no AMQPNetLite dependency. Explorer is a separate offline Blazor host on `127.0.0.1:5301` with `/$explorer/api/v1` over the same-OS-user local management channel; the channel cannot cross container boundaries. The bundled image runs both processes in one container. `ServiceBusLite.Testing` is an in-process .NET test host with optional manual broker time, non-consuming message/dead-letter assertions, and message flow tracing of routing and forwarding hops. |
| Diagnostics | `/health`, [operation logs, OTLP, and Prometheus](telemetry.md) | All telemetry exports are opt-in and independent; Explorer views are supplied by the separate host |

See the [compatibility matrix](compatibility.md#sdks) for tested SDK versions
and [roadmap](roadmap.md) for open verification items. Advanced prefetch tuning
is not yet implemented.

## Out of scope

- Production use, SLAs, high availability, autoscale, multi-tenancy, and geo-disaster recovery
- Partitioned entities (no partitioning or partition routing is simulated). `EnablePartitioning` on queues/topics and message `PartitionKey` / `ViaPartitionKey` are accepted as compatibility metadata: descriptions round-trip the setting, messages preserve the properties, `PartitionKey` follows Azure's 128-character and `SessionId` match rules, and a startup or creation warning is emitted when partitioning is enabled.
- JMS
- Encoded AMQP messages larger than 256 KiB
- Microsoft Entra ID / RBAC, Azure Resource Manager (ARM), and Azure Activity Logs
- Managing remote Azure namespaces or long-term message archives
- Remote or cross-container Explorer/private management-channel access; the channel is local to one OS user and OS namespace

## Quota policy

Each process serves one namespace with no fixed caps on queues, topics,
subscriptions, rules, connections, or concurrent receives. Capacity depends on
available memory (in-memory mode) or disk space (SQLite mode).

The conformance suite exercises 55 queues, 5 topics, 15 subscriptions, 20 rules,
and 20 concurrent SDK AMQP connections as tested scale points, not hard limits.
[Protocol and storage limits](compatibility.md#listener-and-storage-limits) and
[SQL parser limits](filters.md#sql-parser-limits) still apply.
