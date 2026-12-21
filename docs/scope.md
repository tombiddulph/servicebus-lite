# Scope and feature matrix

Target: match the **documented feature surface of the official Azure Service Bus emulator**, with no arbitrary quota ceilings, and add durable local persistence. Anything beyond that is explicitly post-MVP.

## In scope — MVP

| Area | Feature | Notes |
|---|---|---|
| Transport | AMQP 1.0 over plain TCP on port 5672 | No TLS required for local dev; TLS optional later |
| Auth | Accept `UseDevelopmentEmulator=true` connection strings with the documented shared-access placeholder key | No real SAS validation in MVP; hooks for validation later |
| Entities | Queues | Single and batch send, receive (peek-lock and receive-and-delete), basic prefetch, peek, complete, abandon, dead-letter, defer, retrieve deferred, renew lock |
| Entities | Topics and subscriptions | Fan-out to all subscriptions; per-subscription rules |
| Rules | Correlation filters | Match system and application properties |
| Rules | SQL filter and action expressions | Supported subset documented in code; unsupported syntax returns a clear error |
| Message features | TTL, dead-letter on expiration, max delivery count, scheduled messages + cancel | |
| Admin | Config file (`Config.json` compatible shape) | Entities declared at startup; no practical entity-count cap |
| Admin | Official administration client over HTTP (default port 5300) | Create/get/update/delete queues, topics, subscriptions and rules; list entities |
| Packaging | Docker image | Publish local ports on loopback |
| Ops | HTTP health endpoint | Reports readiness |
| Ops | OpenTelemetry traces and metrics | Explicit opt-in; OTLP export; no payload or credential tags |
| Persistence | SQLite store + in-memory mode | Messages, entities and subscriptions survive restarts in SQLite mode |

## In scope — post-MVP (`stretch`)

- Sessions (ordered, stateful message processing)
- Transactions
- Duplicate detection
- Auto-forwarding / forwarding rules
- Advanced prefetch tuning
- TLS and real SAS token validation
- Prometheus metrics endpoint

## Explicit non-goals

- JMS
- Partitioned entities
- AMQP over WebSockets
- Microsoft Entra ID / RBAC, ARM management plane, activity logs
- Large message support (>256 KB) beyond a configurable limit
- Geo-disaster recovery, autoscale, multi-tenancy, production SLAs
- Web UI

## Quota policy

The vendor emulator caps namespaces, entities, subscriptions, filters, concurrent connections and concurrent receives, and fixes message size and entity size. `servicebus-lite` will not impose fixed ceilings:

| Limit | Default | Configurable |
|---|---|---|
| Namespaces | 1 | yes (future) |
| Entities per namespace | unlimited | optional `maxEntities` |
| Subscriptions per topic | unlimited | optional |
| Filters per topic | unlimited | optional |
| Concurrent connections | unlimited | optional |
| Concurrent receives per entity | unlimited | optional |
| Message size | 256 KB | yes (`maxMessageSizeBytes`) |
| Queue/topic capacity | unlimited (disk-backed) | optional |
| Default TTL | 1 hour | yes |
