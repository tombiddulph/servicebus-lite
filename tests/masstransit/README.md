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

1. `blockers` mode on a clean SQLite database reproduces the unsupported default
   MassTransit behavior described below and fails if that behavior changes.
2. `scenario` mode starts a consumer and publisher, verifies the provisioned
   topology and framework health, exercises queue send/consume, retries,
   filtered publish/consume and request/response, stops the bus, restarts it and
   asserts the persisted topology is unchanged.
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
        endpoint.ConfigureConsumeTopology = false;       // no topic-to-queue ForwardTo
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
- **`ConfigureConsumeTopology = false` on queue receive endpoints.** MassTransit's
  default queue consume topology creates a topic subscription with `ForwardTo` to
  the queue and `AutoDeleteOnIdle=P427D`; `servicebus-lite` returns HTTP 400.
- **Separate `SubscriptionEndpoint<T>` for publish/consume.** This creates the
  topic, subscription and rule directly and consumes the subscription, avoiding
  subscription auto-forwarding.
- **`OverrideDefaultBusEndpointQueueName(...)`.** `servicebus-lite` accepts but
  does not enforce `AutoDeleteOnIdle` on queues, so MassTransit's auto-generated
  bus endpoint queue would otherwise remain as a new duplicate queue on every
  bus start.
- **Set the matching broker property on publish.** The SQL rule matches
  `ApplicationProperties["region"]`; MassTransit serializes the payload into the
  message body, so the probe sets `region` as a header/application property.

## Observed supported behavior

Against the private broker on 15671/15301 with the overrides above:

- Automatic queue, topic, subscription and named SQL rule provisioning through
  the real Azure administration SDK over HTTP.
- `bus.StartAsync()` completes only after endpoints are ready and
  `bus.CheckHealth()` reports `Healthy`.
- Queue send/consume (`GetSendEndpoint` + `Send`), publish/consume through a
  topic subscription, request/response through MassTransit's request client, and
  filtered SQL-rule routing (east filtered out, west delivered).
- Retry policy (`UseMessageRetry(r => r.Immediate(2))`): the consumer fails twice
  and succeeds on attempt 3.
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
| Default queue subscription topology | Subscription creation with `ForwardTo` and `AutoDeleteOnIdle=P427D` fails with HTTP 400. |
| Subscription `ForwardTo` | Direct official SDK `CreateSubscriptionAsync` with `ForwardTo` fails with HTTP 400; auto-forwarding is out of scope in `servicebus-lite`. MassTransit fault/error topic subscriptions also use `ForwardTo`, so exhausted messages were not moved to an `_error` queue and were redelivered until the queue delivery limit instead. |
| Subscription `AutoDeleteOnIdle` | Direct official SDK `CreateSubscriptionAsync` with `AutoDeleteOnIdle = 427 days` fails with HTTP 400; only omitted or maximum values are accepted. |
| Queue `AutoDeleteOnIdle` | Accepted but not enforced by `servicebus-lite`; temporary/auto-delete queues persist and must be kept stable with a fixed bus queue name to avoid duplicate topology across restarts. |
