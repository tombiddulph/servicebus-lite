# Project scope

Service Bus Lite implements the local Azure Service Bus emulator feature surface without fixed entity quotas, adding optional SQLite persistence and offline developer tooling.

## Supported features

| Area | Feature | Notes |
| --- | --- | --- |
| Transport & auth | AMQP 1.0 over TCP (`5672`) with `UseDevelopmentEmulator=true` | Plaintext by default; opt-in [TLS & local SAS](tls-and-sas.md) and [AMQP over WebSockets](compatibility.md#amqp-over-websockets) |
| Local identity | [Synthetic managed identity](managed-identity.md) (experimental) | Opt-in loopback endpoint for .NET AMQPS messaging |
| Entities | Queues, topics, subscriptions | Single/batch send, peek-lock & receive-and-delete, basic prefetch, peek, settle, defer/retrieve, lock renewal, [entity suspension](compatibility.md#entity-suspension) |
| Rules | Correlation and [SQL filters & actions](filters.md) | Configurable parser limits |
| Messaging | TTL, dead-letter on expiry, max delivery count, scheduled delivery & cancel | Runtime enforcement |
| Sessions | Exclusive ordered receivers on queues & subscriptions | Locks, renewal, state, listing, deferred retrieval, transactional settlement ([details](compatibility.md#sessions)) |
| Duplicate detection | Per-queue and per-topic `MessageId` window | Entity-wide across sessions ([details](duplicate-detection.md)) |
| Transactions | Local AMQP `TransactionScope` | Bounded atomic sends and settlements on one connection, including cross-entity and fan-out ([details](compatibility.md#transactions)) |
| Auto-forwarding | Local `ForwardTo` and `ForwardDeadLetteredMessagesTo` | Ordered chains to local queues and topics ([details](compatibility.md#local-auto-forwarding)) |
| Administration | `Config.json` + HTTP/HTTPS Atom API (`5300`) | Queue, topic, subscription, and rule CRUD; [offline validation](config-validation.md); optional [HTTPS](https.md) |
| Persistence | In-memory (default) and SQLite | Persists topology, rules, messages, schedules, locks, sessions, duplicate history, and dead letters |
| Packaging & tools | Native AOT binaries & Docker image, `.NET` tool, separate [Explorer](management-ui.md) (ZIP & bundled image), read-only [MCP](mcp.md), [Aspire](aspire.md), [`ServiceBusLite.Testing`](testing.md) | Zero AMQPNetLite dependency; Explorer and MCP share the per-user local management channel |
| Diagnostics | `/health`, [Explorer Activity/Metrics/Dependencies](telemetry.md), stdout operation logs, OTLP, Prometheus `/metrics` | External exports opt-in and redacted |

See [SDK compatibility](compatibility.md#sdks) for tested versions and [Roadmap](roadmap.md) for ongoing work. Advanced prefetch tuning is not yet implemented.

## Out of scope

- Production use, SLAs, high availability, autoscale, multi-tenancy, and geo-disaster recovery
- Simulated partitioning (`EnablePartitioning`, `PartitionKey`, and `ViaPartitionKey` round-trip as compatibility metadata only)
- JMS
- Encoded AMQP messages larger than `256 KiB`
- Microsoft Entra ID / RBAC, Azure Resource Manager (ARM), and Azure Activity Logs
- Remote Azure namespaces or cross-container/remote access to the local management channel

## Quota policy

Each broker serves one namespace with no fixed caps on queues, topics, subscriptions, rules, connections, or concurrent receives — capacity is bounded by available memory or disk space. The conformance suite exercises 55 queues, 5 topics, 15 subscriptions, 20 rules, and 20 concurrent AMQP connections as tested scale points. [Protocol/storage limits](compatibility.md#listener-and-storage-limits) and [SQL parser limits](filters.md#sql-parser-limits) still apply.
