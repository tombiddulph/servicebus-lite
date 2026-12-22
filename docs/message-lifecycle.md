# Message lifecycle contract

This is the implementation target. Verify Azure-specific edge cases with the [conformance suite](compatibility.md) before claiming parity.

| Starting state | Operation | Atomic result |
|---|---|---|
| New | Send or schedule | Active or scheduled; assign a sequence number |
| Scheduled | Due or cancel | Activate once or remove; only one transition wins |
| Active | Peek | Read only, no lock or delivery attempt |
| Active | Receive and delete | Remove before transfer; no settlement |
| Active | Peek-lock | Issue an exclusive delivery token and UTC deadline |
| Locked | Renew | Extend the current unexpired lock |
| Locked | Complete | Remove the message |
| Locked | Abandon or expire lock | Invalidate token, increment delivery count; return for delivery or dead-letter at the limit |
| Locked | Defer | Keep by sequence number, invisible to ordinary receives |
| Deferred | Receive by sequence number | Lock or remove according to receive mode |
| Locked | Dead-letter | Move to the owning entity's dead-letter queue (DLQ) with reason and description |
| Active | TTL elapsed | Remove or move to DLQ according to entity settings |
| Send or publish | Local forwarding | Resolve `ForwardTo` chains to terminal local queues or topics in the same commit; preserve order and retain no source copy |
| Dead-letter | Forwarded dead-letter | Move atomically to `ForwardDeadLetteredMessagesTo` with reason; fall back to the source DLQ if the target cannot accept it |

The DLQ has its own receive and settlement path. Abandoning a DLQ delivery keeps it in the DLQ. Never expire DLQ messages or recursively dead-letter them.

## Invariants and tests

- Serialise competing transitions for a message. Only the current token can settle a lock. Reject expired, foreign and reused tokens without changing the next delivery. Race two receivers, renewal vs completion, and activation vs cancellation.
- Use `TimeProvider` for UTC time and shared scheduling. Exercise just before, exactly at and after deadlines with a controlled clock. Verify disconnect, TTL while locked, deferred expiry and max delivery count against a reference SDK scenario.
- Decode batches into individual messages. For each subscription combine actionless rules with OR; each matching action rule produces an independent modified copy. Three actionless matches and two action matches yield three copies. Test default rule removal, missing properties and action isolation.
- Commit each operation before reporting success. A publish includes all routed copies in one transaction. A DLQ transfer includes removal from the source. A failed commit must leave no partial effects. A lost reply after commit can cause a retry; duplicate detection is outside the MVP.
- Resolve local forwarding before commit and reject cycles, missing targets and cross-namespace targets when saving topology. Forwarding changes preserve message order and never delete the source row without committing its destination copies. Duplicate checks along the forwarding path and destination inserts share that commit; rejected dead letters and backlog items remain in the source. AMQP transactions checkpoint every source, intermediate and destination queue and duplicate history so rollback or a later failed commit restores forwarded and dead-letter-forwarded effects in memory and SQLite.
- Run the same transitions against memory and SQLite. In SQLite persist sequence allocation, payloads, annotations, delivery counts, deadlines and state. Kill and reopen around commit boundaries. Check pending schedules, expired locks, completed messages and isolation of subscription copies. Invalidate disconnected deliveries consistently with the tested lock-loss policy.
