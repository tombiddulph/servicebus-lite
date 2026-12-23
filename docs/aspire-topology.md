# ServiceBus Lite topology in Aspire

Declare queues, topics, subscriptions, rules and SQLite persistence from a .NET
11 Aspire 17.0.2 AppHost (see the
[Aspire hosting hub](../src/ServiceBusLite.Aspire.Hosting/README.md)).
`AddServiceBusLite` defaults to `ghcr.io/tombiddulph/servicebus-lite:0.1.0` with
`ImagePullPolicy.Missing`; chain `.WithLocalImage()` (or `.WithLocalImage(tag)`)
to run a locally built `servicebus-lite:local` (`servicebus-lite:<tag>`) image
with `ImagePullPolicy.Never` instead of `.WithImageTag(tag)`.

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

- `west.Resource.EntityName` is `west`; `west.Resource.EntityPath` is
  `events/Subscriptions/west`. Child Aspire names include the broker and path,
  so subscription names can repeat across topics and brokers.
- `.WithReference(west)` injects the namespace connection string under the child
  name plus resource-prefixed `ENTITY_NAME`, `ENTITY_PATH`, `CONNECTION_STRING`
  and `ADMIN_CONNECTION_STRING`. Pass `resourceName: "orders"` to assign an
  explicit Aspire resource name instead of the generated collision-safe name.
  Both `WaitFor(bus)` and `WaitFor(orders)` wait for broker `/health` readiness.

## Validation and rules

- Queues accept `maxDeliveryCount`, `lockDuration`, `defaultMessageTimeToLive`,
  `deadLetteringOnMessageExpiration`, `requiresSession`,
  `requiresDuplicateDetection`, `duplicateDetectionHistoryTimeWindow`,
  `forwardTo`, `forwardDeadLetteredMessagesTo`, `status`, and `resourceName`;
  subscriptions accept the delivery, session, forwarding, status, and
  `resourceName` options; topics accept `defaultMessageTimeToLive`,
  `requiresDuplicateDetection`, `duplicateDetectionHistoryTimeWindow`, `status`,
  and `resourceName`. Durations and counts must be positive.
- Names must be unique (case-insensitive) across queues and topics on a broker,
  subscriptions on a topic, and rules on a subscription.
- Omit rules for a match-all subscription, or chain `WithSqlRule` /
  `WithCorrelationRule` calls. Correlation filters match supplied system fields
  and scalar application properties (a system-properties overload is also
  exported to TypeScript as `withSimpleCorrelationRule`).
- Aspire generates `Config.json` under `/app`; the broker validates all
  declarations (including SQL rules) before `/health` reports healthy.

## Existing `Config.json`

To load an existing [Config.json](../samples/Config.json) instead of fluent
declarations:

```csharp
var bus = builder.AddServiceBusLite("messaging").WithConfigFile("Config.json");
```

- Relative paths resolve from the AppHost directory; the file must exist and is
  mounted read-only. Supply entity names to consumers directly.
- Mixing `WithConfigFile` with fluent declarations, or calling it twice, fails
  during AppHost composition.

## Persistence

Brokers default to independent in-memory storage. Add `.WithDataVolume()` for
SQLite persistence under `/data` in an Aspire-named volume,
`.WithDataVolume("orders-data")` for a fixed volume name, or
`.WithDataBindMount("./data")` for a host directory writable by UID `1654`.
Restart with the same volume or directory and configuration to recover messages
(stored queue settings override new seed values). Use one data mount per broker;
duplicate volume names or multiple `/data` mounts are rejected.

The native image has no `flock` or `dotnet`, so Aspire does not override its
entrypoint or arguments: the broker itself takes an exclusive file lock on the
configured SQLite metadata path at startup and refuses a second writer. The
container image is a headless Native AOT broker; see
[Aspire hosting](aspire.md) for the separate Explorer limitation.
