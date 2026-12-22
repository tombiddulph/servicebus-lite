# ServiceBus Lite .NET Testcontainers fixture

This directory contains a reusable local xUnit fixture and its integration tests.
It is not a published package.

The fixture runs the repository's OCI image on dynamic loopback-only ports, waits
for `GET /health` to return `{"ready":true}`, and exposes separate messaging and
administration connection strings. Storage is private in memory by default.
An optional `Config.json` is bind mounted read-only at `/app/Config.json`; an
optional SQLite mode uses a fixture-owned named volume. Every container, network
and volume name is unique to the fixture instance and is removed on disposal.
Only resources owned by that instance are removed.

## Build the local image and run the tests

From the repository root with Docker and the .NET 11 SDK available:

```sh
docker build -t servicebus-lite:local .
dotnet test tests/testcontainers/ServiceBusLite.Testcontainers.csproj -c Release -warnaserror
```

Override the image with `SERVICEBUSLITE_TEST_IMAGE` or `ServiceBusLiteFixtureOptions.Image`:

```sh
docker build -t sbl-fixture:local .
SERVICEBUSLITE_TEST_IMAGE=sbl-fixture:local \
  dotnet test tests/testcontainers/ServiceBusLite.Testcontainers.csproj -c Release -warnaserror
```

The suite disables Testcontainers Resource Reaper because the fixture explicitly
disposes its own resources; the fixture itself works with Testcontainers' default
cleanup settings. Run the command twice to confirm a clean second run:

```sh
for run in 1 2; do
  SERVICEBUSLITE_TEST_IMAGE=sbl-fixture:local \
    dotnet test tests/testcontainers/ServiceBusLite.Testcontainers.csproj -c Release -warnaserror || exit 1
done
```

## xUnit example

Use the fixture as an xUnit collection fixture to share one private broker across a
test class. The default constructor uses `SERVICEBUSLITE_TEST_IMAGE` (falling back
to `servicebus-lite:local`) and the built-in `orders` queue.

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

For a custom image, read-only configuration or SQLite storage, create the fixture
directly. Each fixture owns its resources, so use one instance per isolated test or
class.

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

The fixture exposes `MessagingConnectionString`, `AdministrationConnectionString`,
`AmqpPort`, `AdministrationPort`, `MessagingEndpoint`, `AdministrationEndpoint`,
`CreateMessagingClient()`, `CreateAdministrationClient()` and `CreateHttpClient()`.
Startup failure and cancellation clean up any resources created by that instance
before rethrowing. Disposal is idempotent and removes only the instance's
container, network and optional SQLite volume.
