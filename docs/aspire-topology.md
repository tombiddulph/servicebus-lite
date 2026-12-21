# ServiceBus Lite topology in Aspire

Use the [local container integration](../src/ServiceBusLite.Aspire.Hosting/README.md)
in a .NET 11 AppHost with Aspire 17.0.2. Build the `servicebus-lite:local`
image first. The following declarations create a queue and three subscriptions:

```csharp
using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;

var builder = DistributedApplication.CreateBuilder(args);
var bus = builder.AddServiceBusLite("messaging");
var orders = bus.AddQueue("orders", maxDeliveryCount: 3,
    lockDuration: TimeSpan.FromMinutes(1),
    defaultMessageTimeToLive: TimeSpan.FromHours(1),
    deadLetteringOnMessageExpiration: true);
var events = bus.AddTopic("events");
events.AddSubscription("all");
var west = events.AddSubscription("west")
    .WithSqlRule("western", "region = 'west'", "SET routed = 'yes'");
events.AddSubscription("priority")
    .WithCorrelationRule("match", new(CorrelationId: "tracking",
        Properties: new Dictionary<string, object> { ["priority"] = true }));

builder.AddDotnetProject("worker", "../Worker/Worker.csproj")
    .WithReference(bus)
    .WithEnvironment("OrdersQueue", orders.Resource.EntityName)
    .WithEnvironment("EventsTopic", events.Resource.EntityName)
    .WithEnvironment("WestSubscription", west.Resource.EntityName)
    .WaitFor(bus, WaitBehavior.StopOnResourceUnavailable);
builder.Build().Run();
```

In the worker, use `configuration.GetConnectionString("messaging")` with
`ServiceBusClient` and `configuration["MESSAGING_ADMIN_CONNECTION_STRING"]`
with `ServiceBusAdministrationClient`. For `CreateReceiver(topic, subscription)`
use `EventsTopic` and `WestSubscription`. `west.Resource.EntityPath` is
`events/Subscriptions/west`. Each child's Aspire `Name` is generated from
the broker and path, so the same subscription name can occur on other topics
and brokers. You can also use `.WithReference(west)` to inject the namespace
connection string under the child resource name and the resource-prefixed
`ENTITY_NAME`, `ENTITY_PATH`, `CONNECTION_STRING` and `ADMIN_CONNECTION_STRING`
properties. Wait for the **broker** in either case.

## Startup and validation

Queues and subscriptions accept the delivery settings above. Topics accept
`defaultMessageTimeToLive`. Durations and delivery counts must be positive.
Names are unique ignoring case within a broker (queues and topics together),
topic (subscriptions) or subscription (rules). Omit rules for a match-all
subscription. Chain rule calls to declare several rules. Correlation filters
match the supplied system fields and scalar application properties.

Aspire writes the final declarations into the container when it starts.
The broker validates the generated `Config.json`, including SQL filters and
actions, before it reports healthy. An invalid expression prevents the waiting
worker above from starting. Configured topics, subscriptions and rules remain
configuration-owned. Queues are seeded and can be edited through administration.

To use an existing [Config.json](../samples/Config.json), replace the broker
and child declarations with:

```csharp
var bus = builder.AddServiceBusLite("messaging").WithConfigFile("Config.json");
```

The file must exist. Relative paths resolve from the AppHost directory. Aspire
mounts the file read-only. Supply the entity names from that file to the worker
directly. Combining a file with fluent declarations or supplying multiple files
fails during AppHost composition.

## Persistence

Each broker starts with independent in-memory state by default. Add
`.WithDataVolume()` to the broker to keep SQLite data under `/data` in an
Aspire-named Docker volume. Use `.WithDataVolume("orders-data")` to choose
a stable name explicitly. Restart with the same volume and configuration to
recover messages. Stored queue settings take precedence over new seed values.

The AppHost rejects duplicate volume names among its brokers. Across AppHosts,
the Linux image uses `flock` on `/data` and exits if another `WithDataVolume`
broker holds the lock. Use the repository image or a compatible image with
`flock`, `dotnet` and `/app/ServiceBusLite.dll`. Keep the entrypoint intact
and never share this volume with a process that bypasses the lock.

Run the [hosting tests](../tests/ServiceBusLite.Aspire.Hosting.Tests/README.md)
with `SERVICEBUSLITE_TEST_IMAGE_TAG` set to exercise the real broker parser,
SDK routing, isolated instances, concurrent startup and recovery.
