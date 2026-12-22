# Roadmap implementation plan

This plan describes the proposed merge order and acceptance checks.
See the [roadmap](roadmap.md) for priorities.
Each workstream owns its acceptance tests.

## First three changes

Start all three SDK reproductions against fresh loopback brokers with retries
disabled. Capture the failure on the base revision, then commit the regression
test with its fix. Integrate shared HTTP response changes in the following order
and rerun the earlier clients after each merge.

Split ownership in [Administration](../src/ServiceBusLite/Administration):
Atom entries and queue properties; feed continuation in
`QueueAdministrationServer`, `TopicAdministration` and `SubscriptionRuleAdministration`;
and entity status in broker tests and storage. While the HTTP writers change,
entity status can proceed in broker tests and storage. Integrate its XML changes last. Accepting `Status` in `SubscriptionRuleXmlParser` alone
would let the SDK report success while existing AMQP links still deliver messages.

1. **JavaScript administration.** A successful mutation can look like a
   failure, so a caller might repeat it. Extend the [JavaScript smoke test](../tests/javascript/smoke.js)
   beyond messaging. Create, get, list, update, read back and delete a mixed-case
   queue with SDK 7.10.0. Check the Atom ID, name, batching and partitioning flags,
   and a single update to `maxDeliveryCount = 7`. Derive URLs from trusted endpoint
   settings. Test a forged Host header and retain .NET and Python error behaviour.
2. **Enumeration.** Extend `QueuePaginationTests` with 0, 1, 99, 100,
   101, 200 and 201 configured and dynamic queues. Trace the continuation and
   terminal feed with .NET 7.21.0. Require each name exactly once and clean
   exhaustion. Cover other shared listings and preserve typed missing-item errors.
   Check a second SDK against the resulting feed.
3. **Entity status.** First agree on a table of allowed operations and
   errors by entity type and status. Implement enforcement and persistence for
   queues, topics and subscriptions, then expose the same status in administration
   and Explorer. Disable and re-enable a populated subscription; immediately peek
   and complete the original message. Check sibling routing, existing and new
   links, locks, scheduled messages, read-only configuration and SQLite reopen.
   Retain tests for lock-duration and delivery-count edits in both stores.

### Status contract

The [Azure suspension rules](https://learn.microsoft.com/azure/service-bus-messaging/entity-suspend)
give the following acceptance cases. `Active` restores normal operations in each row.
Reject system-only states and directions that do not apply to the entity.

| Entity | Status | Expected behaviour |
|---|---|---|
| Queue | `SendDisabled` / `ReceiveDisabled` | Reject only the named direction. |
| Queue | `Disabled` | Reject both directions and retain the backlog. |
| Topic | `Disabled` / `SendDisabled` | Reject publishes; allow active subscriptions to drain. |
| Subscription | `Disabled` / `ReceiveDisabled` | Reject receives; allow topic publishing and sibling deliveries. |

Exercise rejected operations with retries off on both existing and new links.
Check the typed SDK error and local management paths. Reopen SQLite while
disabled and verify reactivation still exposes the original sequence number.
See [local suspension behaviour](compatibility.md#entity-suspension).

## Independent P0 work

| Work item | Scope | Evidence required |
|---|---|---|
| Topology scale | Load more than 50 mixed entities and create another through the SDK. | Observe at least 20 simultaneous AMQP connections, exchange tagged messages, reconnect a subset and verify cleanup. Keep pagination out of the assertion. |
| Concurrent settlement | Exercise complete, abandon/redeliver, defer/retrieve and DLQ completion under contention in both stores. | Use one-minute locks with retries, prefetch and renewal off. Check IDs, delivery counts, DLQ reasons and lock loss. Bound CI time and provide a separate 4 × 500 run. |
| Startup and memory benchmark | Measure native, installed-tool and container startup with memory, SQLite reopen and 100 entities. | Report health and first AMQP timings, idle/peak memory, CPU and teardown with sample counts, median and tail. Separate cold and cached runs. Keep the licensed emulator plus SQL comparison opt-in. |
| Fragmented AMQP assembly | Establish a supported way to bound fragmented AMQP delivery assembly before dispatch. | Test ordinary fragmented sends, oversized incomplete deliveries and unrelated client progress. If the dependency lacks a suitable hook, document the upstream blocker; a completed-message size check alone cannot close this gap. |

## Work that can start alongside P0

- **Application probes:** give MassTransit, Functions on a
  Docker bridge, Java and Go separate pinned examples. Record blocked operations
  and rerun provisioning after the administration fixes. Verify ARM64 on native
  hardware. Feed versions, transport and separate messaging and administration
  results into [the compatibility matrix](compatibility.md).
- **Isolation:** prove that two private Testcontainers fixtures using
  identical names cannot exchange messages or share state. Keep fresh brokers
  as the default. Review ownership, quiescence and stale-target rejection before
  adding opt-in reset. Preserve ordinary purge semantics.
- **Behaviour:** run identical lifecycle cases in memory and
  SQLite first. Require explicit permission and isolated targets for reference
  runs. Add long-running session handlers and duplicate detection in separate
  changes with restart and error cases.
- **Operations:** test opt-in logs for redaction on success and
  failure. Exercise migration examples from a clean setup, including separate
  HTTP and AMQP endpoints, configuration ownership and safe cleanup.

## Merge and preview checks

Use one branch per change. Sign each commit with `git commit -S`. After rebasing,
run `git diff --check origin/main...HEAD` and verify every new signature with
`git rev-list origin/main..HEAD | xargs -r git verify-commit`. Check the signer
against the expected identity and confirm GitHub shows **Verified** after push.
Record the tested SHA, versions, platform, command, results and skips with the change.
Keep payloads, credentials and lock tokens out of evidence.

Require the [Test workflow](../.github/workflows/test.yml) to pass the Release
build, .NET conformance and both installed-tool SDK smokes. Recheck the
MVP exit criteria after the administration, pagination and status changes. Run the relevant [integration checks](release.md)
separately; the SDK jobs alone do not cover browser, OCI or Aspire packaging.

For the first public preview,
confirm SDK compatibility, operation logs, private rehearsal, manual accessibility
and release evidence. Rehearse version checks, checksums, notices and
rollback from one candidate SHA. Obtain explicit release-owner approval for
each of the tool, image and Aspire package before publication.
