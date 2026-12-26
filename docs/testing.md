# ServiceBusLite.Testing

Start an isolated .NET 11 broker inside an integration test. The host uses two
dynamic IPv4 loopback ports, an empty namespace, and in-memory storage by default.
No child process, Docker, Explorer, or environment configuration is needed.
The .NET and ASP.NET Core 11 runtimes are required.

Add the package to your .NET 11 test project from NuGet.org:

```sh
dotnet add package ServiceBusLite.Testing --version 0.1.1
```

```csharp
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Testing;

await using var host = await ServiceBusLiteHost.StartAsync(o =>
    o.InitialTime = DateTimeOffset.UtcNow);
await host.Administration.CreateQueueAsync("orders");
await using var client = host.CreateClient();
await using var sender = client.CreateSender("orders");
await using var receiver = client.CreateReceiver("orders");
await sender.ScheduleMessageAsync(new ServiceBusMessage("hello") { MessageId = "order-1" },
    host.UtcNow.AddHours(2));
host.AdvanceTime(TimeSpan.FromHours(2));

// Non-consuming broker-state assertions wake when AdvanceTime or a send changes state.
var inspected = await host.WaitForMessageAsync("orders",
    message => message.MessageId == "order-1");
Console.WriteLine(inspected.Body);
var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5))
    ?? throw new TimeoutException();
await receiver.CompleteMessageAsync(message);

// Dead-letter assertions explain whether the message is still active or has a different reason.
await sender.SendMessageAsync(new ServiceBusMessage("poison") { MessageId = "poison-1" });
var poison = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5))
    ?? throw new TimeoutException();
await receiver.DeadLetterMessageAsync(poison, "PoisonMessage", "bad payload");
var deadLetter = await host.AssertDeadLetteredAsync("orders", "poison-1", "PoisonMessage");

// Flow traces cover publish, topic rules, ForwardTo, settlements, and dead-letter forwarding.
var flow = await host.TraceMessageFlowAsync("poison-1",
    trace => trace.Contains(MessageFlowStepKind.DeadLettered));
Console.WriteLine(string.Join(", ", flow.Steps.Select(step => step.Kind)));
```

Use `host.ConnectionString` and `host.AdministrationConnectionString` for
application configuration. Clients belong to the caller: dispose them before
the host. Each host accepts placeholder credentials; use synthetic data only.

- Omit `InitialTime` for the system clock (calling `AdvanceTime` without
  `InitialTime` throws `InvalidOperationException`). With a starting instant,
  broker UTC stays frozen between calls to `AdvanceTime`. Use `host.UtcNow` for
  schedules. Advances must be non-negative and process due messages, TTLs, and
  lock deadlines. Duplicate detection uses the same clock. SDK timeouts,
  automatic client renewals, transport timers, and application code still run on
  wall time. Advance between awaited operations. A jump evaluates deadlines at
  its end; it does not replay intermediate client or processor activity.
- Set `ConfigurationPath` to seed from a local Config.json. Conflicting seed
  warnings fail startup. Set `DatabasePath` to a private SQLite file to retain
  messages across host disposal. The caller owns the file and any sidecars.
  Reopen it with one host at a time and supply the next starting instant
  explicitly if using manual time.

## Snapshots and restore

Save named, process-local snapshots and restore them during a test:

```csharp
await host.SnapshotAsync("seeded");
// consume messages, change topology, or advance time
await host.RestoreAsync("seeded");
var snapshots = await host.ListSnapshotsAsync();
await host.DeleteSnapshotAsync("seeded");
```

Snapshots capture topology (queues, topics, subscriptions, rules, statuses,
configuration ownership and activity timestamps), active/scheduled/deferred/
dead-lettered messages, sequence counters, session state and duplicate
detection history. They work in both in-memory and SQLite modes; restoring a
SQLite broker persists the restored state to its database file.

Restoring behaves like a restart for handles: pre-restore messages are unlocked,
active AMQP transactions are discarded, entity links are invalidated, instance
IDs and edit versions rotate, and management lock handles and pending reviews
fail closed. Snapshot names are 1 to 64 ASCII letters, digits, hyphens or
underscores; up to 32 snapshots are retained and saving an existing name
replaces it. Snapshots live only in broker memory and contain message payloads;
use synthetic data only.

## Message inspection and assertions

Inspection reads broker state directly without opening AMQP links, locking
messages, or incrementing `DeliveryCount`:

- `GetMessages` / `GetMessagesAsync` return `InspectedMessage` snapshots with
  `SequenceNumber`, `MessageId`, `CorrelationId`, `Subject`, `ContentType`,
  `SessionId`, `ReplyTo`, `ReplyToSessionId`, `PartitionKey`, `State`,
  `DeliveryCount`, `EnqueuedTime`, `ScheduledEnqueueTime`, `ExpiresAt`,
  `DeadLetterReason`, `DeadLetterErrorDescription`, `DeadLetterSource`, `Body`
  as `BinaryData`, and `ApplicationProperties`.
- Address entities with natural paths such as `"orders"` or
  `"events/Subscriptions/west"`, the `(topic, subscription)` overloads, or
  `new TestEntity(topic, subscription)`. Use `TestSubQueue.Main` (the default)
  or `TestSubQueue.DeadLetter` for the dead-letter subqueue.
- `WaitForMessageAsync(entity, predicate?, timeout?, subQueue = Main, ...)` is
  event-driven and returns the first matching `InspectedMessage`. It works with
  manual broker time: `AdvanceTime` activates schedules and expires TTLs without
  real-time sleeps. A timeout throws `TimeoutException` with current message
  counts, states, and ids.
- `AssertDeadLetteredAsync(entity, messageId, expectedReason?, timeout?, ...)`
  waits for the message in the entity's dead-letter queue, verifies the reason
  when supplied, and reports whether the message is still in the main queue or
  was dead-lettered with a different reason.

## Message flow tracing

Flow tracing is enabled by default on `ServiceBusLiteHost` and can be disabled
with `ServiceBusLiteOptions.EnableFlowTracing = false`; standalone broker
processes do not allocate traces. `GetMessageFlow(messageId)` returns the
recorded `MessageFlowTrace`, and `TraceMessageFlowAsync` waits for a trace (or
an optional predicate) to appear. Each `MessageFlowStep` carries a timestamp,
step kind, source/target entity, topic, subscription, rule name, SQL action,
sequence number, and reason/detail. Steps cover send/publish, topic rule
matches, `ForwardTo` hops, enqueue, receive, abandon, defer, expiry,
dead-letter, and `ForwardDeadLetteredMessagesTo` hops. Traces remain queryable
by the original or rule-rewritten message id.

To build a local package from the repository, run
`dotnet pack src/ServiceBusLite.Testing -o ./artifacts` and add the resulting
directory as a NuGet source alongside nuget.org. Reference version `0.1.1`
of `ServiceBusLite.Testing` from your test project.
