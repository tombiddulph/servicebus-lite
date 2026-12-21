# Roadmap

## M0 — Research and harness
- Capture the exact AMQP and management behaviour expected by the official SDKs (black-box against public docs and reference services)
- Stand up the integration test harness and a CI pipeline
- **Exit:** a failing conformance test suite checked in that exercises queues, topics and admin operations through the official SDK

## M1 — Queues MVP
- AMQP 1.0 listener with SAS/dev-auth acceptance
- Queue engine: send, receive (peek-lock and receive-and-delete), complete, abandon, dead-letter, renew lock
- In-memory store
- **Exit:** .NET SDK round-trip send/receive passes; health endpoint reports ready

## M2 — Topics, subscriptions, rules
- Fan-out, correlation filters, SQL filter/action subset
- TTL, max delivery count, scheduled messages
- **Exit:** .NET and Python conformance scenarios pass for pub/sub and filters

## M3 — Admin and config
- `Config.json` loader and pre-declared entities
- Official administration client CRUD for queues, topics, subscriptions, rules
- **Exit:** .NET admin client can create, list, update and delete entities; restart from config works

## M4 — Persistence and packaging
- SQLite store, restart recovery, in-memory option
- Docker image, sample config, quick-start docs
- **Exit:** messages and entities survive a restart; image runs with a single command

## M5 — Stretch (post-MVP)
- Sessions, transactions, duplicate detection, forwarding, TLS/SAS validation, metrics
