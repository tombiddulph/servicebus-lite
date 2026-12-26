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

To build a local package from the repository, run
`dotnet pack src/ServiceBusLite.Testing -o ./artifacts` and add the resulting
directory as a NuGet source alongside nuget.org. Reference version `0.1.1`
of `ServiceBusLite.Testing` from your test project.
