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

To build a local package from the repository, run
`dotnet pack src/ServiceBusLite.Testing -o ./artifacts` and add the resulting
directory as a NuGet source alongside nuget.org. Reference version `0.1.1`
of `ServiceBusLite.Testing` from your test project.
