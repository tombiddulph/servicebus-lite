# Duplicate detection

Service Bus Lite supports `RequiresDuplicateDetection` with
`DuplicateDetectionHistoryTimeWindow` for queues and topics. The broker uses
its own clock to evaluate the window.

## Configuration

Enable duplicate detection in `Config.json`, queue metadata or topic metadata:

```json
{
  "Name": "orders",
  "Properties": {
    "RequiresDuplicateDetection": true,
    "DuplicateDetectionHistoryTimeWindow": "PT5M"
  }
}
```

The same properties are accepted on queues and topics through the HTTP
administration endpoint and are preserved in file-backed metadata. The window
must be positive; when it is omitted, the default is **10 minutes**. Changing
the setting updates the live queue or topic for subsequent sends. Existing
history is retained across a setting update and is cleared when the entity is
deleted.

## Behaviour

- Detection is keyed by the message's `MessageId` within one queue or one topic.
  IDs are compared ordinally (case-sensitive). A missing `MessageId` is not
  tracked; normal AMQP sends generate an ID when the client omits one.
- A duplicate accepted within the window is silently dropped and the send still
  succeeds. No message row, copy or queue sequence number is created.
- The window starts when the first message with that ID is accepted. Duplicate
  attempts do not extend it. At or after the window boundary the ID is accepted
  again.
- For a queue, each accepted message is checked and recorded with the message
  insert in one commit.
- For a topic, the ID is checked once before routing. An accepted publish is
  recorded even when it matches zero subscriptions or rules; a duplicate never
  fans out to any subscription. Copies with the same ID in one send are covered
  by the topic decision, not re-checked per subscription.
- Scheduled sends are checked when accepted into the schedule. When they become
  due, their already-accepted publication is activated without a second check.
  A mixed batch containing immediate and scheduled messages evaluates each
  publication independently.
- Redrive moves are internal transfers and do not run duplicate detection on
  the destination.
- During administration send, a dropped queue send has a `null` sequence
  number; a dropped topic send has no sequence number.
- Detection is entity-wide, not scoped by session ID. On a session-enabled queue
  or topic subscription, the same `MessageId` in a different session within the
  window is still a duplicate and is dropped. Session messages, duplicate
  history and session state persist together in SQLite across restarts.

### Auto-forwarding

- A publication sent to a queue or topic is checked at the source entity and
  then, if forwarded, at every queue or topic along the local forwarding path,
  including the final destination. Each entity keeps its own `MessageId`
  history. A rejected source publication stops before forwarding and does not
  consume destination probes or history.
- A duplicate rejected at a later forwarding hop drops only that forwarded
  copy. Sibling routes from the same topic publication continue independently.
  Subscription forwarding appends the destination's check after the source
  topic's check so the source decision is shared across all its copies.
- Forwarding probes and destination inserts share one transaction with the
  source write, so a failed write rolls back all copies and history entries.
  Retrying the same ID after a rolled-back failure is accepted when storage
  recovers.
- Transactional sends expand forwarding while staging so forwarded copies and
  encoded bytes count toward the transaction's staged delivery and byte limits,
  and include the source entity, intermediate and terminal destinations, and
  every duplicate history in the same checkpoint and SQLite transaction.
  Rollback, over-limit rejection or a later settlement or storage failure
  restores destination rows and does not consume source or destination IDs in
  either store. Transactional dead-letter settlements with
  `ForwardDeadLetteredMessagesTo` likewise include destination queues, topics
  and duplicate histories in rollback and commit; the settlement itself counts
  as one staged delivery while destination fan-out expands at commit.
- Dead-letter forwarding and the backlog moved when `ForwardTo` is enabled on an
  existing entity also check destination duplicate detection. A rejected
  dead-letter stays in the source dead-letter queue; a rejected backlog message
  stays in the source entity. Redrive remains an internal transfer with no
  destination check. HTTP/Explorer sends, administration updates, scheduled
  activation and backlog draining are not part of AMQP transactions.
- Topic scheduled publications are checked at schedule acceptance. If a
  subscription forwards the publication, destination forwarding checks run when
  the publication is activated. Scheduling a message on a queue that forwards is
  rejected.

## Storage and atomicity

- **In-memory mode:** history is process-local and is lost on restart. It is
  bounded by the active window and periodically prunes expired entries.
- **SQLite mode:** history is stored in the `duplicate_history` table in the
  broker database and survives restarts. Probe checks and history updates share
  the same SQLite transaction as message inserts and scheduled-row removal.
  A failed or rolled-back write does not consume the ID, and a failed batch
  leaves no partial copies or history entries.
- Transactional sends stage duplicate probes until discharge. A rolled-back,
  over-limit staged transaction or failed commit does not consume IDs in memory
  or SQLite; accepted history from staged sends is restored with the
  transaction. Transaction IDs are scoped to the declaring AMQP connection, so
  another connection cannot reuse or discharge them.
- Deleting a queue or calling the broker's full `MessageQueue.Purge()` clears
  its history. Explorer's scoped message removal preserves the window.
  Deleting a topic clears the
  history stored for that topic. Subscription queues do not keep topic history.

## Limits

- Only `MessageId` is considered; correlation IDs, bodies and application
  properties do not participate.
- Detection is scoped to one entity in one broker process, matching the
  in-memory or SQLite backing store. There is no cross-process sharing.
- A standalone in-memory `TopicEndpoint` implements the same topic-level
  check; its history is not durable and failed routing does not record an ID.
- Duplicate detection has no session- or partition-key scoping: session-enabled
  entities share one duplicate history across all sessions, and partitioned
  entities are not implemented.
- The history window is not capped beyond the configured duration and available
  storage; expired SQLite rows are pruned during accepted writes.
