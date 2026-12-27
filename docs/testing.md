# ServiceBusLite.Testing

Start an isolated .NET 11 broker inside an integration test. The host uses two
dynamic IPv4 loopback ports, an empty namespace, and in-memory storage by default.
No child process, Docker, Explorer, or environment configuration is needed.
The .NET and ASP.NET Core 11 runtimes are required.

The examples below use APIs introduced in `0.2.0-preview.1`. To opt in,
add the preview package to your .NET 11 test project from NuGet.org:

```sh
dotnet add package ServiceBusLite.Testing --version 0.2.0-preview.2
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
  its end; it does not replay intermediate client or processor activity. For
  standalone local test runs with Explorer, see [manual-clock.md](manual-clock.md).
- Set `ConfigurationPath` to seed from a local Config.json. Conflicting seed
  warnings fail startup. Call `ReloadConfigurationAsync()` to deterministically
  apply an updated file without waiting for OS file-watcher debounce delays; set
  `WatchConfiguration = true` to also watch the file with the broker's debounced
  `SERVICEBUSLITE_CONFIG_WATCH` behaviour. Invalid reload files log warnings
  (also available through `ConfigurationWarnings`) and keep the running
  topology. Configured entities are read-only unless
  `AllowConfigurationEdits = true` (the embedded equivalent of
  `SERVICEBUSLITE_CONFIG_EDITABLE=true`). In editable mode, runtime edits to
  configured topics, subscriptions, or rules are recorded as SQLite divergence
  and take precedence over `Config.json` on restarts/reloads; hot reload updates
  untouched entities in place and safely retains non-empty, active, or
  forwarding-referenced entities instead of deleting them. Set `DatabasePath`
  to a private SQLite file to retain messages across host disposal. The caller
  owns the file and any sidecars. Reopen it with one host at a time and supply
  the next starting instant explicitly if using manual time.

## Compare synthetic routing contracts

`RoutingContractComparer` is an explicit, non-publishing comparison of two
synthetic messages through the **same** configuration snapshot. It complements
event shape comparison: a body change does not affect routing, while an AMQP
application property or subject change can. No live broker topology is read.

```csharp
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Routing;
using ServiceBusLite.Testing;

var config = ConfigJsonParser.Parse(
    """
    {"UserConfig":{"Namespaces":[{"Name":"ns","Topics":[{"Name":"orders",
      "Subscriptions":[{"Name":"priority","Rules":[
        {"Name":"match","Properties":{"FilterType":"Sql",
          "SqlFilter":{"SqlExpression":"priority = 'high'"}}}
      ]}]}]}]}}
    """);
var topology = RoutingTopologySnapshot.FromConfiguration(config);
var before = new RoutingContractFixture("OrderCreated",
    new Dictionary<string, object?> { ["priority"] = "high" });
var after = new RoutingContractFixture("OrderCreated",
    new Dictionary<string, object?> { ["priority"] = 1 });
var comparison = RoutingContractComparer.Compare(topology, "orders", before, after,
    allowedApplicationProperties: ["priority"]);
if (!comparison.IsComplete || !comparison.HasObservedDifferences ||
    comparison.Subscriptions.Single().Delta != -1)
    throw new InvalidOperationException("Expected the priority subscription to lose one copy.");
Console.WriteLine(comparison.ToJson(indented: true));
```

Only allowlisted application properties participate; names are case-sensitive.
Include every property used by your filters and actions, otherwise the preview
may not reflect the intended fixture. Subject is supplied separately and maps
to the broker's subject/label system property. Other system properties are not
currently supported by this comparison. Inputs should be synthetic, and the
caller must not mutate fixtures or topology while comparing. The same snapshot
is used for both evaluations: reported differences are input effects, not a
comparison of topology revisions. To investigate topology changes, run separate
comparisons with explicitly selected snapshots.

The result reports changed subscription copy counts, matched rule counts,
final destination counts and both ordered forwarding-hop lists. Downstream
rules see rule-action changes. The two truncation flags signal incomplete
results; do not interpret a truncated comparison as definitive. Hops and counts
are predictions, not published messages or proof of live delivery. `IsComplete`
is false if either traversal is truncated, and `IsMatch` is true only for a
complete comparison with no observed differences. `HasDifferences` is also
true for incomplete comparisons; use `HasObservedDifferences` to distinguish
observed changes from incompleteness. JSON exports carry these same flags.
Exports exclude fixture property values, rule actions and message bodies, but entity,
rule and destination names may themselves be sensitive. This local testing API
does not change the MCP privacy boundary.

## Fault injection

Fault injection is strictly opt-in and off by default. Set
`EnableFaultInjection = true` (never enabled implicitly), optionally set
`FaultInjectionSeed` for reproducible probabilistic rules, and configure rules
through `ServiceBusLiteHost`. This standalone example starts its own host:

```csharp
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Management;
using ServiceBusLite.Testing;

await using var host = await ServiceBusLiteHost.StartAsync(o =>
{
    o.EnableFaultInjection = true;
    o.FaultInjectionSeed = 42;
});

// Fail the first two sends with ServiceBusy, then let the default SDK retry succeed.
FaultRule busy = host.InjectFault(
    FaultOperation.Send, FaultType.ServerBusy, "orders", maxTriggers: 2);

FaultRule rule = host.AddFaultRule(new SaveFaultRule(
    EntityPath: "orders",
    Operation: FaultOperation.Settle,
    Type: FaultType.MessageLockLost,
    MaxTriggers: 1));

IReadOnlyList<FaultRule> rules = host.GetFaultRules(); // includes TriggeredCount
host.RemoveFaultRule(rule.Id);
host.ClearFaultRules();
```

`InjectFault(operation, type, entityPath, probability, maxTriggers,
delayMilliseconds, activeFromUtc, activeUntilUtc)` is a convenience overload of
`AddFaultRule`. Disabled hosts reject all fault methods with
`NotSupportedException`; `FaultRules` without `EnableFaultInjection` fails
startup. `InjectFault` returns a rule snapshot; the live rule (with
`TriggeredCount`) is returned by `GetFaultRules`.

- **Scope:** `EntityPath` is `null`/`*` for every entity or a case-insensitive
  queue, topic, or `topic/Subscriptions/subscription` path.
- **Operations:** `Any`, `Send` (queue send, topic publish, schedule), `Receive`
  (delivery, deferred receive, session attach), `Settle` (link and `$management`
  dispositions), `RenewLock` (message and session renewal), `Management`
  (`$management` peek/rules/session-state and HTTP Atom administration).
- **Triggering:** `MaxTriggers` bounds matching operations and stops firing when
  exhausted while keeping the rule and `TriggeredCount` inspectable.
  `Probability` (`0`–`1`) uses a deterministic seeded PRNG.
  `ActiveFromUtc`/`ActiveUntilUtc` use the host clock, so `AdvanceTime` controls
  the window. `Latency` requires `DelayMilliseconds` from 1 to 30,000 and
  cancels on link/connection/host shutdown.
- **Types:** `ServerBusy` (`com.microsoft:server-busy`, transient SDK retry),
  `MessageLockLost`/`SessionLockLost` (`Settle`/`RenewLock`; cleanly releases
  the lock for redelivery), `Latency`, `DetachLink` (forced link detach), and
  `CloseConnection` (forced AMQP connection close).

### Reusable deterministic fault scenarios

Define a named, immutable `FaultScenario` once and reuse it across hosts and
target entities. Each scenario still requires explicit opt-in
(`EnableFaultInjection = true`), executes steps sequentially on the target
entity without affecting other queues, cleans up installed rules on disposal or
cancellation, and produces a `FaultScenarioReport` showing triggered steps,
remaining expectations, and unexpected operations. Continue with the
fault-enabled `host` from the example above:

```csharp
await host.Administration.CreateQueueAsync("labels");
await using var client = host.CreateClient();
await using var sender = client.CreateSender("labels");

FaultScenario rejectTwoSendsThenRetry = FaultScenario
    .Create("reject-two-sends-then-retry")
    .InjectFault(FaultOperation.Send, FaultType.ServerBusy, count: 2)
    .Allow(FaultOperation.Send);

// Run with automatic cleanup and teardown verification for unconsumed steps.
FaultScenarioReport report = await host.RunFaultScenarioAsync(
    rejectTwoSendsThenRetry,
    "labels",
    async ct => await sender.SendMessageAsync(new ServiceBusMessage("hello"), ct),
    allowUnexpectedOperations: false);

// Or hold a scoped handle to inspect mid-test and verify explicitly at teardown.
using FaultScenarioRun run = host.StartFaultScenario(rejectTwoSendsThenRetry, "labels");
await sender.SendMessageAsync(new ServiceBusMessage("hello"));
FaultScenarioReport verified = run.AssertCompleted(allowUnexpectedOperations: false);
```

Use `FaultScenario.FromRules(name, rules)` or `.AddRule(rule)` to build
scenarios from existing `SaveFaultRule` definitions, and `.Delay(...)` for
latency steps. Unconsumed steps throw `FaultScenarioException` with the
formatted report and structured `Report` property.

For headless/container chaos testing, opt in with broker environment variables
and fail-closed validation:

```bash
SERVICEBUSLITE_FAULT_INJECTION_ENABLED=true \
SERVICEBUSLITE_FAULT_SEED=42 \
SERVICEBUSLITE_FAULT_RULES_JSON='[{"entityPath":"orders","operation":"Send","type":"ServerBusy","maxTriggers":2}]' \
  ./ServiceBusLite.Native
```

`SERVICEBUSLITE_FAULT_RULES_PATH` reads the same schema (`rules` array or
`{ "seed": ..., "rules": [...] }`) from a file up to 1 MiB; JSON/rule errors,
both variables set together, or rules without
`SERVICEBUSLITE_FAULT_INJECTION_ENABLED=true` fail startup. Enabling logs a
warning notice to stderr. When enabled, the broker advertises the
`fault-injection` local management capability; when disabled, fault management
routes fail closed.

## Snapshots and restore

Using `host` from the first example, save and restore a named, process-local snapshot:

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

## Scoped flow recording and baseline comparison

For assertions about one publication's paths, copy counts, outcomes and excluded
destinations, see [message journey assertions](message-journey-assertions.md).

To detect routing or settlement regressions across integration test runs, start
an opt-in, bounded recording scope on `ServiceBusLiteHost` and compare
versioned `MessageFlowBaseline` exports:

```csharp
using var recording = host.StartFlowRecording(new MessageFlowRecordingOptions
{
    MaxFlows = 1_000,
    MaxSteps = 10_000,
    MaxStepsPerFlow = 256,
});

// Send messages and let consumers settle them
MessageFlowBaseline actual = recording.Stop();

// Opt-in versioned JSON baseline export/import (metadata only; no payloads)
await actual.SaveAsync("baselines/parcel-accepted.json");
MessageFlowBaseline expected = await MessageFlowBaseline.LoadAsync("baselines/parcel-accepted.json");

MessageFlowComparisonResult result = MessageFlowComparer.Compare(expected, actual);
expected.AssertMatches(actual); // throws MessageFlowComparisonException with full diff
```

- **Separate from broker snapshots:** Flow recordings capture normalized
  routing paths, counts, and terminal outcomes only; they are separate from
  restorable broker snapshots (`SnapshotAsync`/`RestoreAsync`) and never
  include message payloads.
- **Deterministic comparison:** Generated identifiers (`FlowId`, `MessageId`,
  `CorrelationId`, sequence numbers), timestamps, lock renewals, and ordering
  between independent branches are ignored. Differences report missing
  deliveries, extra deliveries, changed terminal outcomes, and incomplete
  recordings.
- **Fail-closed completeness:** Recordings truncated by `MaxFlows`,
  `MaxSteps`, or `MaxStepsPerFlow`, captured before `Stop()`, disposed early,
  or interrupted by `RestoreAsync()` or host disposal are marked incomplete and
  never produce a passing comparison.

To build a local package from the repository, run
`dotnet pack src/ServiceBusLite.Testing -o ./artifacts` and add the resulting
directory as a NuGet source alongside nuget.org. Reference version `0.1.1`
of `ServiceBusLite.Testing` from your test project.
