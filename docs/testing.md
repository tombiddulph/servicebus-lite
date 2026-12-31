# ServiceBusLite.Testing

Start an isolated .NET 11 broker inside an integration test with dynamic IPv4 loopback ports, an empty namespace, and in-memory storage by default — no child process, Docker, or environment configuration needed (requires the .NET 11 and ASP.NET Core 11 runtimes).

## Install

**Bash**

```bash
dotnet add package ServiceBusLite.Testing --version 0.3.0
```

**PowerShell**

```pwsh
dotnet add package ServiceBusLite.Testing --version 0.3.0
```

## Quick start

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

// Non-consuming broker-state assertion (wakes on AdvanceTime or send)
var inspected = await host.WaitForMessageAsync("orders", m => m.MessageId == "order-1");
Console.WriteLine(inspected.Body);
var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5))
    ?? throw new TimeoutException();
await receiver.CompleteMessageAsync(message);

// Dead-letter assertion
await sender.SendMessageAsync(new ServiceBusMessage("poison") { MessageId = "poison-1" });
var poison = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5))
    ?? throw new TimeoutException();
await receiver.DeadLetterMessageAsync(poison, "PoisonMessage", "bad payload");
var deadLetter = await host.AssertDeadLetteredAsync("orders", "poison-1", "PoisonMessage");

// Flow trace across publish, rules, forwarding, and settlement
var flow = await host.TraceMessageFlowAsync("poison-1",
    trace => trace.Contains(MessageFlowStepKind.DeadLettered));
Console.WriteLine(string.Join(", ", flow.Steps.Select(step => step.Kind)));
```

Use `host.ConnectionString` and `host.AdministrationConnectionString` to wire your application. Dispose clients before the host.

### Host options

- **Virtual time (`InitialTime`):** Omit for the system clock. When set, broker UTC stays frozen until you call `host.AdvanceTime(delta)` (non-negative), which processes due schedules, TTLs, lock deadlines, and duplicate-detection windows. SDK timeouts, automatic renewals, and application code still run on wall time — advance between awaited operations. For standalone brokers, see [Manual broker clock](manual-clock.md).
- **Topology (`ConfigurationPath`):** Seed from a `Config.json` file. Call `ReloadConfigurationAsync()` to reload deterministically (or set `WatchConfiguration = true` for debounced watching; check `ConfigurationWarnings` on invalid files). Configured topics, subscriptions, and rules are read-only unless `AllowConfigurationEdits = true` (which records runtime divergence in SQLite).
  - Check `Applied` and `Warnings` on the result. Validation and SQLite failures return `Applied = false`; you can retry on the same host. Cancellation still propagates. When `Applied = true`, check `Retained` for entities that could not be removed safely.
- **Persistence (`DatabasePath`):** Point at a private SQLite file to retain state across host disposal. Pass `InitialTime` explicitly on restart if using manual time.

Only one host can use a database path at a time. The test host, standalone broker and in-process Aspire host acquire the same exclusive `<database>.lock` file before opening SQLite. A competing start throws `InvalidOperationException` with “cannot acquire exclusive storage access” (the standalone broker exits with an error). Dispose the first host before reopening the file, or use a unique path per fixture. Check directory permissions if no other host is running. The lock file remains after disposal; leave it in place while reusing the database. Use a single path to each file and avoid symlink or hard-link aliases.

```csharp
var fixture = Directory.CreateTempSubdirectory();
try
{
    await using var durableHost = await ServiceBusLiteHost.StartAsync(options =>
        options.DatabasePath = Path.Combine(fixture.FullName, "broker.db"));
    await durableHost.Administration.CreateQueueAsync("orders");
}
finally
{
    fixture.Delete(recursive: true);
}
```

## Compare synthetic routing contracts

`RoutingContractComparer` compares how two synthetic messages route through the **same** configuration snapshot without publishing or touching a live broker:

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

- Only allowlisted application properties participate (case-sensitive); `Subject` is passed separately.
- Results report subscription copy deltas, matched rules, final destinations, and forwarding hops (including downstream rule actions). Check `IsComplete`, `IsMatch`, and `HasObservedDifferences` rather than treating truncated results as definitive. JSON exports omit fixture values, rule actions, and bodies.

## Fault injection

Opt in explicitly with `EnableFaultInjection = true` (and optional `FaultInjectionSeed` for deterministic probabilities):

```csharp
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Management;
using ServiceBusLite.Testing;

await using var host = await ServiceBusLiteHost.StartAsync(o =>
{
    o.EnableFaultInjection = true;
    o.FaultInjectionSeed = 42;
});

// Fail the first two sends with ServerBusy, then let SDK retries succeed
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

- **Scope:** `null`/`*` for all entities, or a case-insensitive queue, topic, or `topic/Subscriptions/subscription`.
- **Operations:** `Any`, `Send`, `Receive`, `Settle`, `RenewLock`, `Management`.
- **Types:** `ServerBusy`, `MessageLockLost`, `SessionLockLost`, `Latency` (`DelayMilliseconds` `1–30000`), `DetachLink`, `CloseConnection`.
- **Triggering:** `MaxTriggers`, `Probability` (`0`–`1`), and `ActiveFromUtc`/`ActiveUntilUtc` (driven by the host clock).

### Reusable fault scenarios

Define a sequential `FaultScenario` once and run it against any fault-enabled host and entity:

```csharp
await host.Administration.CreateQueueAsync("labels");
await using var client = host.CreateClient();
await using var sender = client.CreateSender("labels");

FaultScenario rejectTwoSendsThenRetry = FaultScenario
    .Create("reject-two-sends-then-retry")
    .InjectFault(FaultOperation.Send, FaultType.ServerBusy, count: 2)
    .Allow(FaultOperation.Send);

// Automatic cleanup and teardown verification
FaultScenarioReport report = await host.RunFaultScenarioAsync(
    rejectTwoSendsThenRetry,
    "labels",
    async ct => await sender.SendMessageAsync(new ServiceBusMessage("hello"), ct),
    allowUnexpectedOperations: false);

// Or hold a scoped handle
using FaultScenarioRun run = host.StartFaultScenario(rejectTwoSendsThenRetry, "labels");
await sender.SendMessageAsync(new ServiceBusMessage("hello"));
FaultScenarioReport verified = run.AssertCompleted(allowUnexpectedOperations: false);
```

Use `FaultScenario.FromRules`, `.AddRule`, and `.Delay(...)` to compose rules. Unconsumed steps throw `FaultScenarioException`.

### Standalone chaos testing

Standalone brokers accept fault rules via environment variables (`SERVICEBUSLITE_FAULT_RULES_JSON` or a file path up to 1 MiB in `SERVICEBUSLITE_FAULT_RULES_PATH`, mutually exclusive):

**Bash**

```bash
SERVICEBUSLITE_FAULT_INJECTION_ENABLED=true \
SERVICEBUSLITE_FAULT_SEED=42 \
SERVICEBUSLITE_FAULT_RULES_JSON='[{"entityPath":"orders","operation":"Send","type":"ServerBusy","maxTriggers":2}]' \
  ./ServiceBusLite.Native
```

**PowerShell**

```pwsh
$env:SERVICEBUSLITE_FAULT_INJECTION_ENABLED = 'true'
$env:SERVICEBUSLITE_FAULT_SEED = '42'
$env:SERVICEBUSLITE_FAULT_RULES_JSON = '[{"entityPath":"orders","operation":"Send","type":"ServerBusy","maxTriggers":2}]'
.\ServiceBusLite.Native.exe
```

## Snapshots and restore

Save and restore named in-memory snapshots (topology, messages, schedules, sessions, duplicate history, up to 32 snapshots, names `1–64` ASCII letters/digits/hyphens/underscores):

```csharp
await host.SnapshotAsync("seeded");
// consume messages, change topology, or advance time
await host.RestoreAsync("seeded");
var snapshots = await host.ListSnapshotsAsync();
await host.DeleteSnapshotAsync("seeded");
```

A successful restore invalidates locks, active transactions, links, instance IDs, and edit versions like a restart. In SQLite mode, restoring persists the restored state to disk. If the SQLite transaction rolls back, the live queues and messages remain available and you can retry the restore without restarting the broker.

## Inspection, flow tracing, and baselines

- **Direct inspection:** `GetMessages` / `GetMessagesAsync`, `WaitForMessageAsync`, and `AssertDeadLetteredAsync` inspect broker state directly without locking or incrementing `DeliveryCount`. Address entities by path (`"orders"`, `"events/Subscriptions/west"`), `(topic, subscription)`, or `TestEntity`, with `TestSubQueue.Main` or `TestSubQueue.DeadLetter`.
- **Flow tracing:** Enabled by default on `ServiceBusLiteHost` (`EnableFlowTracing = false` to disable). `GetMessageFlow(messageId)` and `TraceMessageFlowAsync` return ordered `MessageFlowStep` records across publishes, rule matches, forwarding hops, deliveries, and settlements.
- **Message journey assertions:** See [Message journey assertions](message-journey-assertions.md) for asserting a single publication's paths, copy counts, outcomes, and excluded destinations.
- **Flow baselines:** Record normalised routing paths and terminal outcomes (no payloads or generated IDs) to detect regressions across runs:

```csharp
using var recording = host.StartFlowRecording(new MessageFlowRecordingOptions
{
    MaxFlows = 1_000,
    MaxSteps = 10_000,
    MaxStepsPerFlow = 256,
});

// Send and settle messages
MessageFlowBaseline actual = recording.Stop();

await actual.SaveAsync("baselines/parcel-accepted.json");
MessageFlowBaseline expected = await MessageFlowBaseline.LoadAsync("baselines/parcel-accepted.json");
expected.AssertMatches(actual);
```

Truncated, early-disposed, or restore-interrupted recordings are marked incomplete and fail comparison.

To pack locally from source instead of NuGet.org, run `dotnet pack src/ServiceBusLite.Testing -o ./artifacts` and add `./artifacts` as a NuGet source.
