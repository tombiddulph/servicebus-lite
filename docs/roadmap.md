# Roadmap

The priorities below describe the proposed
order of work. See [SDK compatibility](compatibility.md) for verified support.
The [implementation plan](implementation-plan.md) splits the work into parallel
changes and defines the checks required before merging.

## Verified regressions

JavaScript administration, .NET pagination and entity status changes passed SDK CI.
The conformance suite now exercises [55 queues and 20 simultaneous connections](../tests/ServiceBusLite.Conformance/TopologyScaleTests.cs)
and [concurrent settlement in memory and SQLite](../tests/ServiceBusLite.Conformance/SettlementLoadTests.cs).
See the [compatibility matrix](compatibility.md#sdks) for messaging and
administration results by client.

## Remaining verification

| Priority | Workstream | Outcome |
|---|---|---|
| P0 | Administration and reliability | Repeat the [local startup and memory measurements](../tests/benchmarks/README.md) when changing storage or packaging. The vendor comparison requires acceptance of the applicable terms. |
| P1 | Frameworks and isolated tests | [Native Linux ARM64 verified](arm64.md). See [framework results](compatibility.md#frameworks-and-packaging) for local SDK probes, Testcontainers and private reset. |
| P1 | Azure behaviour | [Differential tests](differential-conformance.md) cover memory and SQLite. Azure and Microsoft emulator comparisons require separately authorized dedicated targets, with additional consent for long session handlers. |
| P2 | Diagnostics, migration and releases | Maintain [operation logs and Prometheus](telemetry.md), the compatibility matrix and [migration guidance](migration.md). Repeat the [private rehearsal](../tools/release/README.md) for release candidates. Publication requires separate approvals. |

Framework probes, performance measurements, documentation and manual checks can
proceed in parallel. See the [scope](scope.md) for post-MVP features.

## Explorer and release readiness

The [local Explorer](management-ui.md), [diagnostics](telemetry.md) and
[Aspire hosting](../src/ServiceBusLite.Aspire.Hosting/README.md) share two
remaining readiness checks after the Explorer redesign:

- [Manual accessibility checks](explorer-accessibility.md) with screen readers, native contrast themes and browser zoom.
- [Release evidence](release.md), licensing and third-party notice review.

The [implementation plan](implementation-plan.md#merge-and-preview-checks) for the first public preview
lists the proposed prerequisites. Publishing the tool, container image or Aspire
package requires explicit release-owner approval for each artifact.

## Broker delivery milestones

These milestones describe the initial scope, including the local packaging checks.

| Stage | Exit criterion |
|---|---|
| M0 — AMQP feasibility | A pinned official .NET SDK sends to `orders`, receives in peek-lock, completes and observes an empty queue in CI. Record listener choice and limitations before expanding the broker. |
| M1 — Queues | Both receive modes, settlement, locks, deferred retrieval, DLQ, batches and processor prefetch pass lifecycle and competing-consumer tests. Start testing SQLite transaction boundaries here. |
| M2 — Durable preview | Startup config, readiness and crash recovery pass. Queue data survives restart. In-memory mode remains available. |
| M3 — Administration | .NET administration CRUD over HTTP shares live entity state with AMQP. Extend CRUD to the entities and rules introduced in M4–M5. |
| M4 — Publish/subscribe | Atomic fan-out, default rules, correlation filters and subscription isolation pass. |
| M5 — Advanced messaging | Scheduled delivery, cancellation, TTL, expiry dead-lettering and the documented SQL filter/action subset pass. |
| M6 — Release | Pinned .NET, Python and JavaScript suites pass for their target features. Docker image and quick-start work from a clean machine. |

Conformance, error mapping and safe resource handling apply throughout. Use diagnostic tooling where needed.
