# ServiceBusLite.Testing

Start an isolated .NET 11 broker inside an integration test. The host uses two
dynamic IPv4 loopback ports, an empty namespace, and in-memory storage by default.
No child process, Docker, Explorer, or environment configuration is needed.
The .NET and ASP.NET Core 11 runtimes are required.

```csharp
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Testing;

await using var host = await ServiceBusLiteHost.StartAsync();
await host.Administration.CreateQueueAsync("orders");
await using var client = host.CreateClient();
await using var sender = client.CreateSender("orders");
await using var receiver = client.CreateReceiver("orders");
await sender.SendMessageAsync(new ServiceBusMessage("hello"));
var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5))
    ?? throw new TimeoutException();
Console.WriteLine(message.Body);
await receiver.CompleteMessageAsync(message);
```

Use `host.ConnectionString` and `host.AdministrationConnectionString` for
application configuration. Clients belong to the caller: dispose them before
the host. Each host accepts placeholder credentials; use synthetic data only.

- Set `ConfigurationPath` to seed from a local Config.json. Conflicting seed
  warnings fail startup. Set `DatabasePath` to a private SQLite file to retain
  messages across host disposal. The caller owns the file and any sidecars.
  Reopen it with one host at a time.

To build a local package from the repository, run
`dotnet pack src/ServiceBusLite.Testing -o ./artifacts` and add the resulting
directory as a NuGet source alongside nuget.org. Reference the preview version
of `ServiceBusLite.Testing` from your test project.
