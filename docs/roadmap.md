# Roadmap

The [overall epic #170](https://github.com/tombiddulph/servicebus-lite/issues/170)
tracks the broker, Explorer, SDK compatibility and releases. Follow its sub-issues
for current status and dependencies. The priorities below describe the proposed
order of work. See [SDK compatibility](compatibility.md) for verified support.
The [implementation plan](implementation-plan.md) splits the work into parallel
pull requests and defines the checks required before merging.

## Verified regressions

The [JavaScript administration and .NET pagination fixes](https://github.com/tombiddulph/servicebus-lite/pull/195)
and [entity status changes](https://github.com/tombiddulph/servicebus-lite/pull/198)
passed [SDK CI](https://github.com/tombiddulph/servicebus-lite/actions/runs/51037779192).
The conformance suite now exercises [55 queues and 20 simultaneous connections](../tests/ServiceBusLite.Conformance/TopologyScaleTests.cs)
and [concurrent settlement in memory and SQLite](../tests/ServiceBusLite.Conformance/SettlementLoadTests.cs).
See the [compatibility matrix](compatibility.md#sdks) for messaging and
administration results by client.

## Remaining verification

| Priority | Workstream | Outcome |
|---|---|---|
| P0 | [Administration and reliability #173](https://github.com/tombiddulph/servicebus-lite/issues/173) | Repeat the [local startup and memory measurements](https://github.com/tombiddulph/servicebus-lite/issues/180#issuecomment-7949067502) when changing storage or packaging. The vendor comparison requires acceptance of the applicable terms. |
| P1 | [Frameworks and isolated tests #172](https://github.com/tombiddulph/servicebus-lite/issues/172) | Run the [native ARM64 checklist](arm64.md). See [framework results](compatibility.md#frameworks-and-packaging) for local SDK probes, Testcontainers and private reset. |
| P1 | [Azure behaviour #174](https://github.com/tombiddulph/servicebus-lite/issues/174) | [Differential tests](differential-conformance.md) cover memory and SQLite. Azure and Microsoft emulator comparisons require separately authorized dedicated targets, with additional consent for long session handlers. |
| P2 | [Diagnostics, migration and releases #171](https://github.com/tombiddulph/servicebus-lite/issues/171) | Maintain [operation logs and Prometheus](telemetry.md), the compatibility matrix and [migration guidance](migration.md). Repeat the [private rehearsal](../tools/release/README.md) for release candidates. Publication requires separate approvals. |

Framework probes, performance measurements, documentation and manual checks can
proceed in parallel. See the [scope](scope.md) for post-MVP features.

## Explorer and release readiness

[Tracker #73](https://github.com/tombiddulph/servicebus-lite/issues/73) covers
the [local Explorer](management-ui.md), [diagnostics](telemetry.md) and
[Aspire hosting](../src/ServiceBusLite.Aspire.Hosting/README.md). The
[Explorer redesign #153](https://github.com/tombiddulph/servicebus-lite/issues/153)
is complete. Two checks remain under the original tracker:

- [#87](https://github.com/tombiddulph/servicebus-lite/issues/87) → [#143](https://github.com/tombiddulph/servicebus-lite/issues/143): [manual accessibility checks](explorer-accessibility.md) with screen readers, native contrast themes and browser zoom.
- [#88](https://github.com/tombiddulph/servicebus-lite/issues/88) → [#147](https://github.com/tombiddulph/servicebus-lite/issues/147): [release evidence](release.md), licensing and third-party notice review.

The [first public preview #193](https://github.com/tombiddulph/servicebus-lite/issues/193)
lists the proposed prerequisites. Publishing the tool, container image or Aspire
package requires explicit release-owner approval for each artifact.

## Original broker milestones

The [MVP epic #21](https://github.com/tombiddulph/servicebus-lite/issues/21)
retains the original delivery checklist. These milestones describe the initial
scope, including the local packaging checks.

| Stage | Exit criterion |
|---|---|
| M0 — AMQP feasibility (#23) | A pinned official .NET SDK sends to `orders`, receives in peek-lock, completes and observes an empty queue in CI. Record listener choice and limitations before expanding the broker. |
| M1 — Queues (#2, #3, #24) | Both receive modes, settlement, locks, deferred retrieval, DLQ, batches and processor prefetch pass lifecycle and competing-consumer tests. Start testing SQLite transaction boundaries here. |
| M2 — Durable preview (#8, #10, #11) | Startup config, readiness and crash recovery pass. Queue data survives restart. In-memory mode remains available. |
| M3 — Administration (#9) | .NET administration CRUD over HTTP shares live entity state with AMQP. Extend CRUD to the entities and rules introduced in M4–M5. |
| M4 — Publish/subscribe (#5, #6) | Atomic fan-out, default rules, correlation filters and subscription isolation pass. |
| M5 — Advanced messaging (#4, #7) | Scheduled delivery, cancellation, TTL, expiry dead-lettering and the documented SQL filter/action subset pass. |
| M6 — Release (#13, #14) | Pinned .NET, Python and JavaScript suites pass for their target features. Docker image and quick-start work from a clean machine. |

Conformance (#1), error mapping (#12) and safe resource handling (#25) apply throughout. Use diagnostic tooling (#22) where needed.
