# Duplicate detection

Service Bus Lite supports `RequiresDuplicateDetection` and `DuplicateDetectionHistoryTimeWindow` on queues and topics, evaluated against the broker clock.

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

- The window must be a positive ISO-8601 duration (default: **10 minutes**).
- Updating the setting applies immediately to subsequent sends while keeping existing history.

## Behaviour

- Keyed by case-sensitive `MessageId` per queue or topic. Messages without a `MessageId` are not tracked (standard AMQP sends generate one if omitted).
- Duplicates within the window are silently dropped and the send still succeeds without creating a message or sequence number.
- The window starts when the first message with that ID is accepted and does not slide on duplicate attempts. At or after expiry, the ID is accepted again.
- **Topics:** Checked once before routing (even if zero subscriptions match). Fan-out copies are not re-checked per subscription.
- **Scheduled sends:** Checked at schedule acceptance, not re-checked on activation.
- **Sessions:** Entity-wide across all session IDs, not per session.
- **Redrive:** Internal dead-letter redrive bypasses destination duplicate detection.

### Auto-forwarding

- Forwarded messages are checked at the source and at every downstream queue or topic, each with its own history. A source rejection stops before forwarding.
- A duplicate rejected at a later hop drops only that copy; sibling routes continue independently.
- Dead-letter forwarding and initial backlog draining (when enabling `ForwardTo`) check destination duplicates; rejected items stay in the source store.
- Scheduled topic publications run destination checks at activation. Scheduling on a forwarding queue is rejected.

## Storage and transactions

- **In-memory:** Process-local, lost on restart, pruned periodically.
- **SQLite:** Persisted alongside messages across restarts and pruned periodically after accepted writes.
- **Atomicity:** Duplicate checks, message inserts, forwarding hops, and history updates share one transaction. Failed batches or rolled-back AMQP transactions restore rows and never consume `MessageId` history, so retries stay safe.
- **Transaction scope:** Transactional sends expand forwarding during staging (counting towards [transaction bounds](compatibility.md#transactions)); transactional dead-letter forwarding expands at commit.
- **Clearing history:** Deleting a queue/topic or purging a queue clears its history. Explorer's scoped message delete preserves the window.

## Limits

- Evaluates `MessageId` only (ignores correlation ID, body, and application properties).
- Scoped to one entity in one broker process; no partition-key scoping.
