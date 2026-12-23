# Native topic routing (#60)

`NativeRouting` implements topic routing, scheduled topic activation, duplicate
detection, SQL/correlation filters and actions, and local queue/topic
forwarding for the native broker. It owns only topic metadata events and the
subscription/scheduled queues created from topic metadata; the queue lifecycle
host owns queue metadata events, sends, delivery and management wiring.

## Wiring

```csharp
using var routing = new NativeRouting(
    metadataStore,
    entityRegistry,
    sharedSqliteQueueStore,   // null for in-memory routing
    timeProvider,
    sqlOptions);
```

- Existing topics are loaded from the metadata store immediately.
- `Store.TopicAdded`, `Store.TopicRemoved`, `Store.UpdateLiveTopic` and
  `Store.RemoveLiveTopic` are installed by the constructor. Do not replace those
  topic hooks in the queue lifecycle host.
- Every topic creates `<topic>/$scheduled`, `<topic>/Subscriptions/<name>` and
  their dead-letter queues. Subscription queues are registered in
  `NativeEntityRegistry` with `allowSend: false`. The topic name is registered
  with the send-only scheduled queue (`allowSend: true`); its queue status is
  mapped to `ReceiveDisabled` while the topic can send, so the current registry
  does not accept receiver links on a topic name.
- `Dispose` removes topic event handlers and disposes routing-owned queues. A
  shared storage instance is never disposed by `NativeRouting`; the path
  constructor overload owns and disposes its store.

Queue hosts should register ordinary queues in `NativeEntityRegistry`, then
call:

```csharp
routing.ConfigureQueueForwarding(queue);
routing.UpdateQueueOptions(queue, options); // locks old/new closure and drains backlog
```

Other forwarding integration helpers:

- `ForwardQueueMessage` / `TryForwardDeadLetter` are the broker delegate
  implementations (`Forwarder` / `DeadLetterForwarder`).
- `LockForwardingClosure(queue)` and `LockForwardingClosure(roots)` acquire
  deterministic sorted locks for the current forwarding closure.
- `ExpandTransactionForwardingTargets(roots)` expands topics, forwarded queues
  and dead-letter targets for transaction owners.
- `DrainPendingForwarding()` drains topic subscription backlogs; the overload
  accepts additional queue-host queues.

## Publishing callback

Transport/delivery routes a topic send through any of these overloads:

```csharp
long[] Publish(string topic, ReadOnlyMemory<byte> encoded, uint messageFormat = 0);
long[] Publish(string topic, Broker.Message message);
long[] Publish(string topic, IReadOnlyList<Broker.Message> messages);
long[] Publish(string topic, AmqpMessage message);
```

Errors use AMQP conditions: not found (`amqp:not-found`), disabled
(`com.microsoft:entity-disabled`), invalid field / missing session id and
message size exceeded map through `AmqpException`; malformed wire data maps
through `InvalidDataException`.

Transactions use `PrepareTransactionalSend(...)`, then
`ExpandTransactionForwardingTargets`, then `NativeRouting.EnqueuePreparedSend`
inside the transaction's lock/checkpoint scope. `ValidateTransactionalSend`
returns the AMQP error for a deleted/disabled topic. Topic schedule sequence
numbers are returned by `Publish` when the message carries
`x-opt-scheduled-enqueue-time`; cancellation uses the scheduled queue from
`TryGetTopic(...).Scheduled.CancelScheduled(sequence)`.

Scheduling:

- `Start()` arms the timer and drains topic subscription forwarding backlogs.
- `PublishDue()` / `AdvanceTime()` activate due scheduled publications
  deterministically; `GetNextScheduledDue()` exposes the earliest deadline.
- Failed activations leave the scheduled row in place for retry; a publish that
  fails before acceptance does not record topic duplicate history.

## Integration surface

- `TryGetTopic(name, out NativeTopicRuntime)` exposes `Configuration`,
  `IsConfigurationOwned`, `Subscriptions`, `Scheduled`, `Publisher` and
  `Name` for management/logging owners.
- `IsTopicBinding(binding, out runtime)` identifies a registry binding backed
  by a topic's scheduled queue.
- `ConfigureQueueForwarding` and `UpdateQueueOptions` are the queue forwarding
  integration seam; queue metadata events are intentionally not subscribed by
  `NativeRouting`.

## Gaps outside this slice

- Transport/Program/Delivery/Management integration is intentionally not
  modified here. The caller must route topic sends to the callback above and
  reject receiver links on topic names (the send-only status mapping is a
  partial mitigation inside the existing registry).
- Diagnostic history (`DiagnosticHistory`/captured bodies) is not attached;
  the native routing API does not accept a diagnostics owner yet.
- Standalone topic mode without a scheduled queue is not provided; native
  topics always use the durable/in-memory scheduled queue.
- Transaction lock/checkpoint orchestration remains with the coordinator
  owner; this slice supplies prepared batches, closure expansion and commit.
