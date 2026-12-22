# MassTransit live example

Reproducible .NET example running the official MassTransit Azure Service Bus transport against a private loopback `servicebus-lite` broker on ports `15671` (AMQP) and `15301` (HTTP administration).

**Pinned versions:** .NET SDK `11.0.101` (`global.json`), `MassTransit.Azure.ServiceBus.Core` `8.5.13` (Apache-2.0; `9.3.1` requires a commercial licence), `Azure.Messaging.ServiceBus` `7.21.0`.

## Run

On Linux, set `SERVICEBUSLITE_MASSTRANSIT_HTTPS=true` when running the script
to also exercise the scenario over HTTPS administration. This requires OpenSSL.
The script generates a temporary self-signed certificate for `127.0.0.1`,
uses `curl --cacert` for readiness, and scopes `SSL_CERT_FILE` to the probe.
AMQP stays on the ordinary plaintext endpoint.

From the repository root:

```bash
bash tests/masstransit/run.sh
```

Override default ports (`15671`/`15301`) with `SERVICEBUSLITE_MASSTRANSIT_AMQP_PORT` and `SERVICEBUSLITE_MASSTRANSIT_ADMIN_PORT`. The script builds the broker and probe, requires free ports, and runs three checks against fresh broker instances:

1. `blockers` mode: verifies expected failures for unsupported default MassTransit settings.
2. `scenario` mode: verifies standalone `ForwardTo` (subscription and queue), MassTransit default queue consume topology, send/consume, retries, `_error` fault routing, SQL-filtered publish/consume, request/response, and bus restart idempotence.
3. Broker restart on the same SQLite database followed by a second `scenario` run.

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
    cfg.Host(new Uri("sb://localhost/"), amqp, admin);
    cfg.SetNamespaceSeparatorTo("_");
    cfg.OverrideDefaultBusEndpointQueueName("mt-bus");

    cfg.ReceiveEndpoint("mt-queue", endpoint =>
    {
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

## Required local-only overrides

Default MassTransit configuration does not work unmodified against `servicebus-lite`. Apply these overrides locally (verified by `blockers` and `scenario` modes):

| Override | Why |
| --- | --- |
| `Host(Uri, ServiceBusClient, ServiceBusAdministrationClient)` | MassTransit `Host(connectionString)` sends HTTP administration requests to the AMQP port; pass separate clients for the AMQP and HTTP admin endpoints. |
| `SetNamespaceSeparatorTo("_")` | MassTransit's default `/` separator creates slash topic paths, which `servicebus-lite` rejects with HTTP 404. |
| `endpoint.AutoDeleteOnIdle = TimeSpan.MaxValue` | MassTransit copies the queue's default `AutoDeleteOnIdle` (`P427D`) onto its `ForwardTo` subscription, and `servicebus-lite` rejects finite subscription `AutoDeleteOnIdle` with HTTP 400 (`SubscriptionEndpoint` omits it; `ConfigureConsumeTopology = false` skips creating the subscription). |
| `OverrideDefaultBusEndpointQueueName("mt-bus")` | `servicebus-lite` accepts but does not enforce queue `AutoDeleteOnIdle`; a fixed name avoids accumulating duplicate auto-generated bus queues across restarts. |
| Set SQL filter keys as headers / `ApplicationProperties` | MassTransit serialises the message payload into the body; SQL rules (such as `region = 'west'`) evaluate broker application properties. |
