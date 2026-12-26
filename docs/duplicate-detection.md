# Duplicate detection

`servicebus-lite` supports `RequiresDuplicateDetection` and
`DuplicateDetectionHistoryTimeWindow` on queues and topics, evaluated against
the broker’s clock.

## Configuration

Enable duplicate detection in `Config.json` or via HTTP administration:

```json
{
  "Name": "orders",
  "Properties": {
    "RequiresDuplicateDetection": true,
    "DuplicateDetectionHistoryTimeWindow": "PT5M"
  }
}
```

- The window must be positive ISO-8601; when omitted, the default is **10
  minutes**.
- Updating the setting applies immediately to subsequent sends while preserving
  existing history.

## Behaviour

- Detection is keyed by case-sensitive `MessageId` per queue or topic. Messages
  without a `MessageId` are not tracked (standard AMQP sends generate one if
  omitted).
- Duplicates within the window are silently dropped and the send still succeeds
  with no message row or sequence number created (administration sends return a
  `null` sequence number for a dropped queue message and none for a topic).
- The window starts when the first message with that ID is accepted and does not
  slide on duplicate attempts. At or after the boundary, the ID is accepted
  again.
- **Topics:** checked once before routing and recorded even if zero
  subscriptions match. Copies fanned out from one send are not re-checked per
  subscription.
- **Scheduled sends:** checked at schedule acceptance, not re-checked on
  activation. Mixed batches evaluate immediate and scheduled items
  independently.
- **Sessions:** history is entity-wide across all session IDs on a
  session-enabled queue or topic, not scoped per session.
- **Redrive:** internal dead-letter redrive does not run destination duplicate
  detection.

### Auto-forwarding

- Forwarded publications are checked at the source entity and at every queue or
  topic along the local forwarding path, each with its own history. A source
  rejection stops before forwarding.
- A duplicate rejected at a later hop drops only that forwarded copy; sibling
  routes from the same topic continue independently.
- Dead-letter forwarding and initial backlog draining (when enabling
  `ForwardTo`) check destination duplicates; rejected items remain in the source
  dead-letter queue or source backlog.
- Scheduled topic publications run destination forwarding checks at activation.
  Scheduling on a forwarding queue is rejected.

## Storage and atomicity

- **In-memory:** history is process-local, lost on restart, and prunes expired
  entries periodically.
- **SQLite:** history persists alongside messages and session state across
  restarts; expired rows are pruned periodically after accepted writes.
- **Atomic commits and transactions:** duplicate checks, message inserts,
  forwarding hops, and history updates share one transaction. Failed commits,
  failed batches, rolled-back AMQP transactions, or over-limit transactions
  restore destination rows and never consume `MessageId` history, allowing safe
  retries.
- **Transaction scope:** transactional sends expand forwarding during staging
  (counting toward [transaction staging bounds](compatibility.md#transactions));
  transactional dead-letter forwarding expands at commit. HTTP/Explorer sends,
  administration updates, scheduled activation, and backlog draining are not
  AMQP transaction participants.
- **Clearing history:** deleting a queue or topic (or purging an entire queue)
  clears its history. Explorer’s scoped message delete preserves the window.

## Limits

- Only `MessageId` is evaluated; correlation IDs, bodies, and application
  properties are ignored.
- Scoped to one entity in one broker process with no cross-process sharing.
- No session-key or partition-key scoping (partitioned entities are not simulated; `EnablePartitioning` and `PartitionKey` are compatibility metadata only).
- Window length is bounded only by the configured duration and available
  storage.
