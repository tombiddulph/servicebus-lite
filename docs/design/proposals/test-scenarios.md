# Repeatable local test scenarios

> **Unbuilt design proposal.** No scenario runner exists today. Examples illustrate SDK flows against a private in-memory broker seeded from [`samples/Config.json`](../../../samples/Config.json).

## Contract

- **Input:** Validate the full JSON before startup (max 64 KiB, 32 sequential steps, 30 s total budget, 1–5,000 ms per wait, zero SDK retries). Allow only literal text bodies and string properties; reject unknown fields, scripts, paths, credentials, and endpoints.
- **Isolation:** Start private loopback listeners with synthetic data; never attach to an existing listener. Use a fresh run ID and broker on every retry. Broker [message limits](../../compatibility.md) apply.
- **Operations:**
  - `createQueue`: HTTP create failing on case-insensitive conflict; record ownership only after confirmation.
  - `send`: Immediate AMQP publish to `events` or a run-created queue.
  - `wait`: Peek from sequence `0` every 100 ms (`count + 1`, `count` 1–32), evaluating one active snapshot per poll per the [message lifecycle](../message-lifecycle.md) (no locks; locked/deferred/scheduled/DLQ excluded). Too few waits; too many, wrong properties, `absent` key present, or SDK errors fail immediately.

## Examples

### 1. Record a receipt after western routing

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

Expect `passed`: `all` receives the unmodified copy; `west` gets `SET routed = 'yes'`.

### 2. Diagnose a missing western delivery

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

`all` confirms publish; the [SQL filter](../../filters.md) `region = 'west'` excludes `east`:

```json
{"status":"timeout","step":4,"target":"events/Subscriptions/west","expected":1,"observed":0,"timeoutMs":1000,"completed":3,"skipped":1,"cleanup":"ok"}
```

## Failure, cleanup, and open decisions

- Stop on first failure, deadline, or cancellation; mark later steps `skipped` and report redacted metadata (no bodies or credentials). Treat lost replies as **unknown** (never auto-replay).
- Require `"cleanup": "owned"` with a 5 s `finally` budget: close links, delete confirmed run-owned queues in reverse order, dispose the host, and fail the run on cleanup errors.
- Before building: verify repeatability (compare [ServiceBusRoundTripTests.cs](../../../tests/ServiceBusLite.Conformance/ServiceBusRoundTripTests.cs), [MessageQueueTests.cs](../../../tests/ServiceBusLite.Tests/MessageQueueTests.cs), [DurablePublishTests.cs](../../../tests/ServiceBusLite.Conformance/DurablePublishTests.cs)), test pre-I/O remote rejection and idempotent cleanup, and settle exclusive-client enforcement and CI result schema.

## Separate broker controls (out of scope for scenarios)

| Capability | Prerequisite |
|---|---|
| Reset | Prefer a fresh host; see [private generation reset](../private-reset.md). |
| Fast-forward | Single controllable broker clock independent of runner deadlines. |
| Snapshots | Versioned capture restored only into a fresh host. |
| Fault injection | Named bounded failure points distinguishing pre-commit failure from dropped replies. |
