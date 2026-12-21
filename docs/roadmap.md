# Roadmap

The [MVP epic](https://github.com/tombiddulph/servicebus-lite/issues/21) tracks delivery. Each stage adds passing tests to the previous stage.

| Stage | Exit criterion |
|---|---|
| M0 — AMQP feasibility (#23) | A pinned official .NET SDK sends to `orders`, receives in peek-lock, completes and observes an empty queue in CI. Record listener choice and limitations before expanding the broker. |
| M1 — Queues (#2, #3, #24) | Both receive modes, settlement, locks, deferred retrieval, DLQ, batches and processor prefetch pass lifecycle and competing-consumer tests. Start testing SQLite transaction boundaries here. |
| M2 — Durable preview (#8, #10, #11) | Startup config, readiness and crash recovery pass. Queue data survives restart. In-memory mode remains available. |
| M3 — Administration (#9) | .NET administration CRUD over HTTP shares live entity state with AMQP. Extend CRUD to the entities and rules introduced in M4–M5. |
| M4 — Publish/subscribe (#5, #6) | Atomic fan-out, default rules, correlation filters and subscription isolation pass. |
| M5 — Advanced messaging (#4, #7) | Scheduled delivery, cancellation, TTL, expiry dead-lettering and the documented SQL filter/action subset pass. |
| M6 — Release (#13, #14) | Pinned .NET, Python and JavaScript suites pass for their target features. Docker image and quick-start work from a clean machine. |

Conformance (#1), error mapping (#12) and safe resource handling (#25) apply throughout. Use diagnostic tooling (#22) where needed. Sessions, transactions, duplicate detection, forwarding, production-style authentication and metrics remain post-MVP.

## Local developer tools

[Tracker #73](https://github.com/tombiddulph/servicebus-lite/issues/73) tracks the
[management specification](management-ui.md) independently of the SDK MVP.
The first browser milestone is safe inspection alongside a competing SDK client. Entity
management, send/receive, diagnostics and reproducible test workflows build on that.
The Aspire resource and packaging can ship independently once a packed AppHost sample
verifies dynamic endpoints, readiness, isolation and local-only behaviour.
