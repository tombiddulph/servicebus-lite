# Message lifecycle contract

Implementation contract for broker state transitions; verify Azure edge cases against the [compatibility suite](../compatibility.md).

| Starting state | Operation | Atomic result |
|---|---|---|
| New | Send or schedule | Active or scheduled; assign a sequence number |
| Scheduled | Due or cancel | Activate once or remove; only one transition wins |
| Active | Peek | Read only, no lock or delivery attempt |
| Active | Receive and delete | Remove before transfer; no settlement |
| Active | Peek-lock | Issue an exclusive delivery token and UTC deadline |
| Locked | Renew | Extend the current unexpired lock |
| Locked | Complete | Remove the message |
| Locked | Return an unclaimed transfer | Invalidate the token and restore the previous delivery count, subject to TTL |
| Locked | Abandon or expire lock | Invalidate token, increment delivery count; return for delivery or dead-letter at the limit |
| Locked | Defer | Keep by sequence number, invisible to ordinary receives |
| Deferred | Receive by sequence number | Lock or remove according to receive mode |
| Locked | Dead-letter | Move to the owning entity's dead-letter queue (DLQ) with reason and description |
| Active | TTL elapsed | Remove or move to DLQ according to entity settings |
| Send or publish | Local forwarding | Resolve `ForwardTo` chains to terminal local queues or topics in the same commit; preserve order and retain no source copy |
| Dead-letter | Forwarded dead-letter | Move atomically to `ForwardDeadLetteredMessagesTo` with reason; fall back to the source DLQ if the target cannot accept it |

After a batch receive times out, a link can still have credit. The
[on-demand AMQP receiver](https://github.com/Azure/azure-amqp/blob/v2.7.0/Microsoft.Azure.Amqp/Amqp/ReceivingAmqpLink.cs#L600-L621)
returns unclaimed transfers with a settled `Released` outcome. On a link using
receiver settle mode `second`, the broker restores the previous delivery count
for ordinary and session queues. An unsettled `Released` or an
[explicit SDK abandon](https://github.com/Azure/azure-sdk-for-net/blob/Azure.Messaging.ServiceBus_7.20.1/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpReceiver.cs#L934-L944)
still counts toward the delivery limit.

The DLQ uses its own receive/settlement path; abandoning a DLQ delivery keeps it in the DLQ, and DLQ messages never expire or recursively dead-letter.

## Invariants

- **Serialised locks:** Only the active lock token can settle a delivery; expired, foreign, and reused tokens fail without altering the next delivery.
- **Controlled UTC time:** Deadlines and schedules use `TimeProvider`, covering boundary expiry, lock loss on disconnect, deferred expiry, and max delivery count.
- **Batches and rules:** Batches decode into individual messages. Per subscription, actionless rules combine with `OR`, while each matching action rule emits an independent modified copy.
- **Atomic commits:** Operations—including fan-out and DLQ moves—commit before acknowledging success and leave no partial state on failure. Use [duplicate detection](../duplicate-detection.md) to guard against client retries after lost replies.
- **Forwarding and transactions:** Topology saves reject cycles, missing targets, and cross-namespace targets. Forwarding, destination inserts, and duplicate checks share one commit; AMQP transactions checkpoint source, intermediate, and destination queues plus duplicate history so rollback restores all effects in memory and SQLite.
- **Store parity:** Memory and SQLite enforce identical transitions; SQLite persists sequences, payloads, annotations, delivery counts, deadlines, and state across crashes.
