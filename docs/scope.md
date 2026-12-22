# Scope and feature matrix

Target: match the **documented feature surface of the official Azure Service Bus emulator**, with no arbitrary quota ceilings, and add durable local persistence. Anything beyond that is explicitly post-MVP.

## In scope — MVP

| Area | Feature | Notes |
|---|---|---|
| Transport | AMQP 1.0 over plain TCP on port 5672 | No TLS required for local dev; optional TLS listener can be configured with a PEM certificate |
| Auth | Accept `UseDevelopmentEmulator=true` connection strings with the documented shared-access placeholder key | No SAS validation by default; optional local SAS policies require TLS and synthetic credentials |
| Entities | Queues | Single and batch send, receive (peek-lock and receive-and-delete), basic prefetch, peek, complete, abandon, dead-letter, defer, retrieve deferred, renew lock |
| Entities | Topics and subscriptions | Fan-out to all subscriptions; per-subscription rules |
| Entities | Sessions | Session-enabled queues and subscriptions, exclusive ordered session receivers, session lock renewal and expiry, session state, deferred retrieval, session-aware management checks, and session IDs preserved through transactions and forwarding |
| Rules | Correlation filters | Match system and application properties |
| Rules | SQL filter and action expressions | Supported subset documented in code; unsupported syntax returns a clear error |
| Message features | TTL, dead-letter on expiration, max delivery count, scheduled messages + cancel | |
| Message features | [Duplicate detection](duplicate-detection.md) | Optional per-queue and per-topic MessageId windows |
| Message features | Local auto-forwarding | Queue and subscription `ForwardTo` and `ForwardDeadLetteredMessagesTo` to local queues/topics, ordered chains, duplicate checks, transactional staging bounds and rollback; cross-namespace and subscription targets unsupported |
| Transactions | Local AMQP transactions | Atomic send and settlement commit, including cross-entity, topic fan-out and local forwarding, with rollback in memory and SQLite and documented per-connection/transaction staging limits |
| Admin | Config file (`Config.json` compatible shape) | Entities declared at startup; no practical entity-count cap |
| Admin | Official administration client over HTTP (default port 5300) | Create/get/update/delete queues, topics, subscriptions and rules; list entities |
| Packaging | Docker image | Publish local ports on loopback |
| Ops | HTTP health endpoint | Reports readiness |
| Ops | OpenTelemetry traces and metrics | Explicit opt-in; OTLP export; no payload or credential tags |
| Persistence | SQLite store + in-memory mode | Messages, entities and subscriptions survive restarts in SQLite mode |

## Available local developer tools

- [Explorer and diagnostics](management-ui.md) — offline inspection, send and settlement, entity editing, routing previews and opt-in history for one namespace.
- [Aspire hosting](../src/ServiceBusLite.Aspire.Hosting/README.md) — local AppHost integration with separate AMQP and HTTP endpoints.

See the [compatibility matrix](compatibility.md#sdks) for tested versions and the [roadmap](roadmap.md) for remaining verification.

## In scope — post-MVP (`stretch`)

- Advanced prefetch tuning
- Optional TLS and local SAS policy validation (synthetic HMAC policies only; no Entra ID/RBAC or production auth)
- [Prometheus metrics endpoint](telemetry.md) — available as a separate opt-in from OTLP.

## Explicit non-goals

- JMS
- Partitioned entities
- AMQP over WebSockets
- Microsoft Entra ID / RBAC, ARM management plane, Azure Activity Logs
- Encoded AMQP messages larger than 256 KiB
- Geo-disaster recovery, autoscale, multi-tenancy, production SLAs
- Managing remote namespaces, long-term message archives and production monitoring

## Quota policy

`servicebus-lite` serves one namespace per process. It does not impose fixed counts on queues, topics, subscriptions, rules, connections, or concurrent receives. Queue and topic capacity depend on available disk space in SQLite mode and on available memory in in-memory mode.

The regression suite currently exercises a seeded topology of 55 queues, 5 topics, 15 subscriptions and 20 rules, plus 20 simultaneous independent SDK AMQP connections over loopback. These are tested scale points, not hard limits; capacity remains resource-dependent.

Protocol safety limits (frame and message size, link credit) and [SQL parser limits](compatibility.md#sql-parser-limits) still apply.
