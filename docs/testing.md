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
await sender.ScheduleMessageAsync(new ServiceBusMessage("hello"), host.UtcNow.AddHours(2));
host.AdvanceTime(TimeSpan.FromHours(2));
var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5))
    ?? throw new TimeoutException();
Console.WriteLine(message.Body);
await receiver.CompleteMessageAsync(message);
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

## Fault injection

Fault injection is strictly opt-in and off by default. Set
`EnableFaultInjection = true` (never enabled implicitly), optionally set
`FaultInjectionSeed` for reproducible probabilistic rules, and configure rules
through `ServiceBusLiteHost`:

```csharp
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

To build a local package from the repository, run
`dotnet pack src/ServiceBusLite.Testing -o ./artifacts` and add the resulting
directory as a NuGet source alongside nuget.org. Reference version `0.1.1`
of `ServiceBusLite.Testing` from your test project.
