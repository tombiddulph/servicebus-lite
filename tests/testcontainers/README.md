# ServiceBus Lite .NET Testcontainers fixture

Reusable local xUnit fixture and integration tests (not a published package). It runs the repository's OCI image on dynamic loopback ports, waits for `GET /health` (`{"ready":true}`), and exposes separate messaging and administration connection strings.

Storage is in-memory by default, with optional read-only `Config.json` (`/app/Config.json`) or a fixture-owned SQLite volume. Each fixture instance owns a unique container, network and optional volume; disposal is idempotent and removes only that instance's resources, including on startup failure or cancellation.

## Build and run tests

From the repository root with Docker and the .NET 11 SDK:

```sh
docker build -t servicebus-lite:local .
dotnet test tests/testcontainers/ServiceBusLite.Testcontainers.csproj -c Release -warnaserror
```

Override the image via `SERVICEBUSLITE_TEST_IMAGE` or `ServiceBusLiteFixtureOptions.Image`:

```sh
docker build -t sbl-fixture:local .
SERVICEBUSLITE_TEST_IMAGE=sbl-fixture:local \
  dotnet test tests/testcontainers/ServiceBusLite.Testcontainers.csproj -c Release -warnaserror
```

The test suite disables Testcontainers Resource Reaper because the fixture cleans up its own resources; the fixture also works with default Reaper settings.

## xUnit examples

Share a private broker across a test class with an xUnit collection fixture (defaults to `SERVICEBUSLITE_TEST_IMAGE` or `servicebus-lite:local` and the built-in `orders` queue):

```csharp
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Testcontainers;
using Xunit;

[CollectionDefinition(Name)]
public sealed class ServiceBusLiteCollection : ICollectionFixture<ServiceBusLiteFixture>
{
    public const string Name = "servicebus-lite";
}

[Collection(ServiceBusLiteCollection.Name)]
public sealed class OrdersTests
{
    private readonly ServiceBusLiteFixture _broker;

    public OrdersTests(ServiceBusLiteFixture broker) => _broker = broker;

    [Fact]
    public async Task Sends_and_receives()
    {
        await using var client = _broker.CreateMessagingClient();
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");
        await sender.SendMessageAsync(new ServiceBusMessage("hello"));
        var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(message);
        Assert.Equal("hello", message.Body.ToString());
        await receiver.CompleteMessageAsync(message);
    }
}
```

For a custom image, read-only configuration or SQLite storage, construct the fixture directly:

```csharp
var options = new ServiceBusLiteFixtureOptions
{
    Image = "sbl-fixture:local",
    ConfigPath = Path.GetFullPath("tests/testcontainers/Config.json"),
    // Storage = ServiceBusLiteStorage.Sqlite, // optional fixture-owned volume
    StartupTimeout = TimeSpan.FromSeconds(30),
};
await using var broker = new ServiceBusLiteFixture(options);
await broker.StartAsync();
Console.WriteLine(broker.MessagingConnectionString);
Console.WriteLine(broker.AdministrationConnectionString);
```
