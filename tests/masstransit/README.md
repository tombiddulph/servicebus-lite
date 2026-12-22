# MassTransit live example

This is a reproducible .NET example using the real MassTransit Azure Service Bus
transport against a fresh, private `servicebus-lite` broker on loopback ports
**15671** (AMQP) and **15301** (HTTP administration). It does not call Azure.

Pinned versions:

- .NET SDK **11.0.101** (see repository `global.json`)
- `MassTransit.Azure.ServiceBus.Core` **8.5.13** (Apache-2.0)
- `Azure.Messaging.ServiceBus` **7.21.0**

MassTransit 9.3.1 was evaluated but exits during bus configuration with a
missing-license error, so this probe pins the supported Apache-2.0 8.5.13 line.

## Run

From the repository root:

```bash
bash tests/masstransit/run.sh
```

The script builds the broker and probe, refuses to reuse listeners already bound
to the selected ports, and starts a fresh broker per check:

1. `blockers` mode reproduces the remaining unsupported default MassTransit
   behavior (administration port, slash namespace separator and finite
   subscription `AutoDeleteOnIdle`) and fails if that behavior changes.
2. `scenario` mode uses the official Azure SDK to verify standalone `ForwardTo`
   forwarding for a topic subscription and a queue, then starts MassTransit with
   its default queue consume topology using `AutoDeleteOnIdle = MaxValue`. It
   verifies readiness and provisioned topology, queue send/consume, retries,
   fault/error routing to the `_error` queue, SQL-filtered publish/consume,
   request/response, bus stop/restart with unchanged topology and a post-restart
   publish.
3. The broker is stopped and restarted on the same SQLite database, and
   `scenario` mode runs again to verify restart idempotence.

Ports can be changed with `SERVICEBUSLITE_MASSTRANSIT_AMQP_PORT` and
`SERVICEBUSLITE_MASSTRANSIT_ADMIN_PORT`, but the default lane uses
**15671/15301** so it cannot collide with another broker on **5672/5300**.

## Minimal configuration sample

```csharp
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using MassTransit;

var amqp = new ServiceBusClient(
    "Endpoint=sb://localhost:15671;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;");
var admin = new ServiceBusAdministrationClient(
    "Endpoint=sb://localhost:15301;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;");

var bus = Bus.Factory.CreateUsingAzureServiceBus(cfg =>
{
    // Required local overrides for servicebus-lite:
    cfg.Host(new Uri("sb://localhost/"), amqp, admin); // separate AMQP and HTTP endpoints
    cfg.SetNamespaceSeparatorTo("_");                   // servicebus-lite rejects '/'
    cfg.OverrideDefaultBusEndpointQueueName("mt-bus");   // stable queue across restarts

    cfg.ReceiveEndpoint("mt-queue", endpoint =>
    {
        // ForwardTo subscription topology works, but finite AutoDeleteOnIdle is rejected.
        endpoint.AutoDeleteOnIdle = TimeSpan.MaxValue;
        endpoint.Consumer<QueueConsumer>();
        endpoint.UseMessageRetry(retry => retry.Immediate(2));
    });

    cfg.SubscriptionEndpoint<PublishMessage>("mt-west", endpoint =>
    {
        endpoint.Rule = new CreateRuleOptions("west-only", new SqlRuleFilter("region = 'west'"));
        endpoint.Consumer<PublishConsumer>();
    });
});
```

This is **not** default MassTransit configuration support. The overrides below
are required because of observed `servicebus-lite` behavior.

## Required local-only overrides

- **Separate SDK clients for AMQP and HTTP administration.** MassTransit 8.5.13
  `Host(connectionString)` builds `ServiceBusAdministrationClient` from the same
  connection string as `ServiceBusClient`. With broker AMQP on 15671 and HTTP on
  15301, administration requests go to the AMQP listener and fail. The example
  uses the `Host(Uri, ServiceBusClient, ServiceBusAdministrationClient)` overload
  with one connection string per endpoint.
- **`SetNamespaceSeparatorTo("_")`.** MassTransit's default `/` namespace
  separator creates topic names containing `/`; `servicebus-lite` rejects them
  with HTTP 404.
- **Set `AutoDeleteOnIdle = TimeSpan.MaxValue` on receive endpoints.** MassTransit
  copies the queue's `AutoDeleteOnIdle` (`P427D` by default) onto its queue
  subscription, and `servicebus-lite` rejects finite subscription
  `AutoDeleteOnIdle` with HTTP 400. Using `SubscriptionEndpoint` omits the value
  and works without this override; `ConfigureConsumeTopology = false` also avoids
  creating the queue subscription.
- **`OverrideDefaultBusEndpointQueueName(...)`.** `servicebus-lite` accepts but
  does not enforce `AutoDeleteOnIdle` on queues, so MassTransit's auto-generated
  bus endpoint queue would otherwise remain as a new duplicate queue on every
  bus start.
- **Set the matching broker property on publish.** The SQL rule matches
  `ApplicationProperties["region"]`; MassTransit serializes the payload into the
  message body, so the probe sets `region` as a header/application property.

`ForwardTo` no longer requires a local-only override: subscription and queue
forwarding work through the real administration and messaging SDKs.

## Observed supported behavior

Against the private broker on 15671/15301 with the overrides above:

- Standalone official SDK `ForwardTo` forwarding: a topic subscription forwards a
  published message to its target queue, and a source queue forwards a sent
  message to its target queue. The message arrives at the target, its properties
  are preserved and the source subscription/queue retains no copy.
- MassTransit default queue consume topology with `AutoDeleteOnIdle = MaxValue`
  provisions a topic subscription with `ForwardTo` to the consumer queue and
  delivers a published message through that subscription. A named SQL rule on a
  `SubscriptionEndpoint` filters publish/consume as expected.
- Automatic queue, topic, subscription and rule provisioning through the real
  Azure administration SDK over HTTP; `bus.StartAsync()` completes only after
  endpoints are ready and `bus.CheckHealth()` reports `Healthy`.
- Queue send/consume, request/response, and retry policy
  (`UseMessageRetry(r => r.Immediate(2))`): the consumer fails twice and succeeds
  on attempt 3.
- Fault/error routing: after 3 failed attempts the fault topics/subscriptions are
  provisioned and the original failed envelope is moved to the `mt-queue_error`
  queue, with no further redelivery to the consumer.
- Bus shutdown and restart (and broker restart with SQLite metadata) leave
  queue, topic, subscription and rule counts and names unchanged, with no
  duplicate topology.

## Observed unsupported behavior and blockers

The `blockers` mode reproduces these failures with the real MassTransit/Azure
SDK and stops if they stop failing:

| Blocker | Reproducible evidence |
| --- | --- |
| Administration endpoint | MassTransit `Host(connectionString)` sends HTTP administration to the AMQP endpoint; `StartAsync` fails with connection reset/HTTP request failure and never reports ready. |
| Default namespace separator | Default `/` creates a slash topic path; `CreateTopicAsync` fails with HTTP 404 (`MessagingEntityNotFound`). |
| Default receive endpoint `AutoDeleteOnIdle` | MassTransit's default queue subscription copies `AutoDeleteOnIdle=P427D`; subscription creation fails with HTTP 400 even though `ForwardTo` itself is accepted. |
| Subscription `AutoDeleteOnIdle` | Direct official SDK `CreateSubscriptionAsync` with `AutoDeleteOnIdle = 427 days` fails with HTTP 400; only omitted or maximum values are accepted. |
| Queue `AutoDeleteOnIdle` | Accepted but not enforced by `servicebus-lite`; temporary/auto-delete queues persist and must be kept stable with a fixed bus queue name to avoid duplicate topology across restarts. |
