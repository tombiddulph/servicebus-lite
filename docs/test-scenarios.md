# Repeatable local test scenarios

**Proposal for private issue `#134`.** A future runner executes one JSON document against a fresh, private, in-memory broker seeded from [samples/Config.json](../samples/Config.json). The examples describe SDK operations you can try today. There is no scenario command or test mode in ordinary administration.

## Run contract

- Validate the whole document before starting. Accept only the operations below, literal text bodies and string application properties. Reject unknown fields, scripts, expressions, file paths, credentials and endpoints. No arbitrary code, cloud targets, shared brokers or persistent stores.
- The runner starts both listeners on private loopback ports, verifies its own host is ready and uses synthetic data. Never attach to an existing listener, even if `/health` succeeds. Use a fresh run ID and broker on every retry.
- Proposed limits: 64 KiB of JSON, 32 sequential steps, 30 seconds total including startup, 1–5,000 ms per wait. Use monotonic deadlines, cap calls and delays by the remaining budget and disable automatic retries. The broker's [encoded message limit](compatibility.md#listener-and-storage-limits) still applies.
- `createQueue` creates a default queue through HTTP administration. Fail on a case-insensitive conflict. Record ownership only after confirmed creation. `send` publishes one immediate AMQP message to `events` or a queue created by this run. Leave `orders` and all configured definitions alone.
- `wait` peeks the named queue or subscription from sequence zero every 100 ms. Request `count + 1` messages, with `count` in 1–32. Compare **one observation** of active messages; never add polls together. Too few: wait until the deadline. Too many, wrong string value or a forbidden key present: fail immediately. `properties` and `absent` apply to every observed message. Missing differs from null.
- Follow the [message lifecycle](message-lifecycle.md): peeking takes no lock and consumes no delivery attempt. Normal expiry and activation still apply. Locked, deferred, pending scheduled and dead-letter messages do not count. An SDK error is a failed operation, never an empty result.

## 1. Record a receipt after western routing

```json
{
  "steps": [
    {"createQueue": "receipts"},
    {"send": "events", "body": "order-17", "properties": {"region": "west"}},
    {"wait": "events/Subscriptions/all", "count": 1, "properties": {"region": "west"}, "absent": ["routed"], "timeoutMs": 2000},
    {"wait": "events/Subscriptions/west", "count": 1, "properties": {"region": "west", "routed": "yes"}, "timeoutMs": 2000},
    {"send": "receipts", "body": "order-17 routed", "properties": {"order": "17"}},
    {"wait": "receipts", "count": 1, "properties": {"order": "17"}, "timeoutMs": 2000}
  ],
  "cleanup": "owned"
}
```

Expect `passed`, six steps complete. The default rule delivers the original to `all`. Only the `western` rule's copy gets `SET routed = 'yes'`. The runner sends the receipt explicitly after checking both copies.

## 2. Diagnose a missing western delivery

```json
{
  "steps": [
    {"createQueue": "receipts"},
    {"send": "events", "body": "order-18", "properties": {"region": "east"}},
    {"wait": "events/Subscriptions/all", "count": 1, "properties": {"region": "east"}, "absent": ["routed"], "timeoutMs": 2000},
    {"wait": "events/Subscriptions/west", "count": 1, "timeoutMs": 1000},
    {"send": "receipts", "body": "order-18 routed"}
  ],
  "cleanup": "owned"
}
```

`all` proves the publish arrived. The [SQL filter](filters.md) `region = 'west'` excludes `east`; `west` has no fallback rule. This is an intentional failing test. Expected result excerpt:

```json
{"status":"timeout","step":4,"target":"events/Subscriptions/west","expected":1,"observed":0,"timeoutMs":1000,"completed":3,"skipped":1,"cleanup":"ok"}
```

## Failure and cleanup

Stop at the first failure, deadline or cancellation. Cancel pending calls and mark later steps skipped. Report the run ID, one-based step, target, elapsed time, status (`passed`, `failed`, `timeout` or `cancelled`) and any safe error code or assertion difference. Omit bodies, credentials and raw exceptions.

A failed publish commit leaves no partial fan-out. A lost reply or interrupted write has an **unknown** outcome: record it separately, never replay it or assume rollback. Earlier confirmed writes stand.

Require `"cleanup": "owned"`. In `finally`, allow five additional seconds independent of cancellation. Close messaging links, delete confirmed queues in reverse order (already absent is success), then dispose the owned host even after a delete failure. Disposal discards the private subscription copies. Never drain, purge, adopt or delete pre-existing entities. Report cleanup errors separately and fail the run even if assertions passed. Repeating cleanup is safe; repeating a send is not.

## Acceptance checks and open decisions

- Run both examples twice. Check the same outcomes, empty starting subscriptions and no leftover listeners. Compare [sample routing and queue CRUD](../tests/ServiceBusLite.Conformance/ServiceBusRoundTripTests.cs), [peek behaviour](../tests/ServiceBusLite.Tests/MessageQueueTests.cs) and [failed commits](../tests/ServiceBusLite.Conformance/DurablePublishTests.cs).
- Reject a remote target before any I/O. Pre-seed `Receipts` with a sentinel: creation must fail and leave it intact. Test an extra copy, wrong property, cancellation during a wait, lost send acknowledgement and failed deletion. Verify skipped steps, independent cleanup results and a second cleanup.
- Decide how to enforce exclusive client access (development credentials are unverified) and whether CI needs a stable machine-readable result schema before shipping.

## Separate broker controls

None are scenario steps. Each needs explicit opt-in, verified exclusive ownership and a separate test harness. Keep ordinary administration unchanged.

| Capability | Prerequisite |
|---|---|
| Reset | Prefer a fresh host. In-place reset requires quiescing clients and schedulers, invalidating locks and defining atomic scope across stores, DLQs and sequences. Never reset shared data. |
| Fast-forward | One controllable broker clock for scheduling, locks and TTL, with deterministic ordering at equal deadlines. Keep runner deadlines independent. |
| Snapshots | A consistent, versioned capture of topology, messages, deadlines and sequence counters; define lock recovery and restore only into a fresh host. |
| Fault injection | Named failure points, bounded hit counts and automatic removal. Distinguish failure before commit from a dropped acknowledgement after commit. |
