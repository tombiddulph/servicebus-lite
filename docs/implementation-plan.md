# Roadmap implementation plan

Reviewed against `114f3d1` and [epic #170](https://github.com/tombiddulph/servicebus-lite/issues/170).
Use the [roadmap](roadmap.md) for priorities and GitHub for live dependencies.
The merge order below is a proposal. Each numbered issue owns its acceptance tests.

## First three pull requests

Start all three SDK reproductions against fresh loopback brokers with retries
disabled. Capture the failure on the base revision, then commit the regression
test with its fix. Integrate shared HTTP response changes in the following order
and rerun the earlier clients after each merge.

Split ownership in [Administration](../src/ServiceBusLite/Administration):
#175 owns Atom entries and queue properties, #176 owns feed continuation in
`QueueAdministrationServer`, `TopicAdministration` and `SubscriptionRuleAdministration`.
While those writers change, #177 can work on broker tests and storage. Integrate
its XML changes last. Accepting `Status` in `SubscriptionRuleXmlParser` alone
would let the SDK report success while existing AMQP links still deliver messages.

1. **JavaScript administration (#175).** A successful mutation can look like a
   failure, so a caller might repeat it. Extend the [JavaScript smoke test](../tests/javascript/smoke.js)
   beyond messaging. Create, get, list, update, read back and delete a mixed-case
   queue with SDK 7.10.0. Check the Atom ID, name, batching and partitioning flags,
   and a single update to `maxDeliveryCount = 7`. Derive URLs from trusted endpoint
   settings. Test a forged Host header and retain .NET and Python error behaviour.
2. **Enumeration (#176).** Extend `QueuePaginationTests` with 0, 1, 99, 100,
   101, 200 and 201 configured and dynamic queues. Trace the continuation and
   terminal feed with .NET 7.21.0. Require each name exactly once and clean
   exhaustion. Cover other shared listings and preserve typed missing-item errors.
   Check a second SDK against the resulting feed.
3. **Entity status (#177).** First agree on a table of allowed operations and
   errors by entity type and status. Implement enforcement and persistence for
   queues, topics and subscriptions, then expose the same status in administration
   and Explorer. Disable and re-enable a populated subscription; immediately peek
   and complete the original message. Check sibling routing, existing and new
   links, locks, scheduled messages, read-only configuration and SQLite reopen.
   Retain tests for lock-duration and delivery-count edits in both stores.

### Status contract for #177 (proposed)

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
Assert a typed SDK error, since an empty receive would mask suspension. Check
the local management paths too. Record local decisions on in-flight settlement,
scheduled activation and lock expiry separately from the documented matrix.
Reopen SQLite while disabled and verify reactivation still exposes the original
sequence number. Until enforcement lands, updating a subscription to `Disabled`
returns HTTP 400.

## Independent P0 work

| Issue | Pull request scope | Evidence required |
|---|---|---|
| #178 | Load more than 50 mixed entities and create another through the SDK. | Observe at least 20 simultaneous AMQP connections, exchange tagged messages, reconnect a subset and verify cleanup. Keep pagination out of the assertion. |
| #179 | Exercise complete, abandon/redeliver, defer/retrieve and DLQ completion under contention in both stores. | Use one-minute locks with retries, prefetch and renewal off. Check IDs, delivery counts, DLQ reasons and lock loss. Bound CI time and provide a separate 4 × 500 run. |
| #180 | Measure native, installed-tool and container startup with memory, SQLite reopen and 100 entities. | Report health and first AMQP timings, idle/peak memory, CPU and teardown with sample counts, median and tail. Separate cold and cached runs. Keep the licensed emulator plus SQL comparison opt-in. |
| #70 | Establish a supported way to bound fragmented AMQP delivery assembly before dispatch. | Test ordinary fragmented sends, oversized incomplete deliveries and unrelated client progress. If the dependency lacks a suitable hook, document the upstream blocker; a completed-message size check alone cannot close this issue. |

## Work that can start alongside P0

- **Application probes (#181–184, #187):** give MassTransit, Functions on a
  Docker bridge, Java and Go separate pinned examples. Record blocked operations
  and rerun provisioning after the administration fixes. Verify ARM64 on native
  hardware. Feed versions, transport and separate messaging and administration
  results into [the compatibility matrix](compatibility.md) (#190).
- **Isolation (#185–186):** prove that two private Testcontainers fixtures using
  identical names cannot exchange messages or share state. Keep fresh brokers
  as the default. Review ownership, quiescence and stale-target rejection before
  adding opt-in reset. Preserve ordinary purge semantics.
- **Behaviour (#188, #15, #17):** run identical lifecycle cases in memory and
  SQLite first. Require explicit permission and isolated targets for reference
  runs. Add long-running session handlers and duplicate detection in separate
  changes with restart and error cases.
- **Operations (#189, #191):** test opt-in logs for redaction on success and
  failure. Exercise migration examples from a clean setup, including separate
  HTTP and AMQP endpoints, configuration ownership and safe cleanup.

## Merge and preview checks

Use one branch per issue. Sign each commit with `git commit -S`. After rebasing,
run `git diff --check origin/main...HEAD` and verify every new signature with
`git rev-list origin/main..HEAD | xargs -r git verify-commit`. Check the signer
against the expected identity and confirm GitHub shows **Verified** after push.
Record the tested SHA, versions, platform, command, results and skips on the issue.
Keep payloads, credentials and lock tokens out of evidence.

Require the [Test workflow](../.github/workflows/test.yml) to pass the Release
build, .NET conformance and both installed-tool SDK smokes. Recheck the original
MVP exits (#21) after #175–177. Run the relevant [integration checks](release.md)
separately; the SDK jobs alone do not cover browser, OCI or Aspire packaging.

For [preview #193](https://github.com/tombiddulph/servicebus-lite/issues/193),
track #175–177, #190, #191, private rehearsal #192, manual accessibility #143
and release evidence #147. Rehearse version checks, checksums, notices and
rollback from one candidate SHA. Obtain explicit release-owner approval for
each of the tool, image and Aspire package before publication.
