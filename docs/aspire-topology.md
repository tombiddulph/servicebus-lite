# Aspire topology and persistence

Declare queues, topics, subscriptions, rules, and SQLite storage directly in your Aspire AppHost:

```csharp
using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;

var builder = DistributedApplication.CreateBuilder(args);
var bus = builder.AddServiceBusLite("messaging");

var orders = bus.AddQueue("orders",
    maxDeliveryCount: 3,
    lockDuration: TimeSpan.FromMinutes(1),
    defaultMessageTimeToLive: TimeSpan.FromHours(1),
    deadLetteringOnMessageExpiration: true);

var events = bus.AddTopic("events");
events.AddSubscription("all");
var west = events.AddSubscription("west")
    .WithSqlRule("western", "region = 'west'", "SET routed = 'yes'");
events.AddSubscription("priority")
    .WithCorrelationRule("match", new(
        CorrelationId: "tracking",
        Properties: new Dictionary<string, object> { ["priority"] = true }));

builder.AddDotnetProject("worker", "../Worker/Worker.csproj")
    .WithReference(bus)
    .WithEnvironment("OrdersQueue", orders.Resource.EntityName)
    .WithEnvironment("EventsTopic", events.Resource.EntityName)
    .WithEnvironment("WestSubscription", west.Resource.EntityName)
    .WaitFor(bus, WaitBehavior.StopOnResourceUnavailable);
builder.Build().Run();
```

- `west.Resource.EntityName` is `west`; `west.Resource.EntityPath` is `events/Subscriptions/west`.
- `.WithReference(west)` injects the namespace connection string plus resource-prefixed `ENTITY_NAME`, `ENTITY_PATH`, `CONNECTION_STRING`, and `ADMIN_CONNECTION_STRING` (pass `resourceName: "orders"` to override the collision-safe resource name). Both `WaitFor(bus)` and `WaitFor(orders)` wait on `/health`.

## Supported entity options

- **Queues:** `maxDeliveryCount`, `lockDuration`, `defaultMessageTimeToLive`, `deadLetteringOnMessageExpiration`, `requiresSession`, `requiresDuplicateDetection`, `duplicateDetectionHistoryTimeWindow`, `forwardTo`, `forwardDeadLetteredMessagesTo`, `status`, `resourceName`.
- **Subscriptions:** Same delivery, session, forwarding, `status`, and `resourceName` options.
- **Topics:** `defaultMessageTimeToLive`, `requiresDuplicateDetection`, `duplicateDetectionHistoryTimeWindow`, `status`, `resourceName`.

Names must be unique (case-insensitively) within each scope, and counts/durations must be positive. Omit rules for a match-all subscription, or chain `WithSqlRule` / `WithCorrelationRule` (TypeScript exports system-property filters as `withSimpleCorrelationRule`). Aspire writes the generated `Config.json` under `/app`, and the broker validates all declarations before `/health` turns ready.

## Existing `Config.json`

Mount an existing [Config.json](../samples/Config.json) read-only instead of fluent declarations (relative paths resolve from the AppHost directory):

```csharp
var bus = builder.AddServiceBusLite("messaging").WithConfigFile("Config.json");
```

Mixing `WithConfigFile` with fluent declarations or calling it twice fails AppHost composition.

## SQLite persistence

Brokers default to in-memory storage. Persist state across restarts with:

- `.WithDataVolume()` — Aspire-managed named volume mounted at `/data` (`SERVICEBUSLITE_METADATA_PATH=/data/broker.db`).
- `.WithDataVolume("orders-data")` — fixed named volume.
- `.WithDataBindMount("./data")` — host directory writable by container UID `1654`.

Use one data mount per broker (duplicate volume names or multiple `/data` mounts are rejected; the broker also enforces an exclusive SQLite file lock at startup). Stored queue settings take precedence over seed values on restart.
