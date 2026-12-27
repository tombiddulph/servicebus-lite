# Wolverine with servicebus-lite

This loopback-only example uses Wolverine's Azure Service Bus transport with
synthetic orders and dummy emulator credentials. On Linux with Bash, curl and
GNU `timeout`, install the .NET SDK pinned in `global.json` (11.0.101), then
run from the repository root:

```sh
bash tests/wolverine/run.sh
```

The test builds the broker and sample, refuses occupied ports, and starts a
SQLite-backed broker on AMQP 17671 and administration 17301. It creates a
disposable database, runs two orders with an application restart between them,
then sends a third order without an order listener, restarts the broker, and
consumes the same order. Successful runs end with `wolverine: OK`. Exception
logs for the deliberately transient and terminal failures are expected.

Override ports with `SERVICEBUSLITE_WOLVERINE_AMQP_PORT` and
`SERVICEBUSLITE_WOLVERINE_ADMIN_PORT`. To test the parameterless emulator
configuration, with standard ports free:

```sh
SERVICEBUSLITE_WOLVERINE_AMQP_PORT=5672 \
SERVICEBUSLITE_WOLVERINE_ADMIN_PORT=5300 \
SERVICEBUSLITE_WOLVERINE_DEFAULTS=true bash tests/wolverine/run.sh
```

For a standalone flow, start a disposable local broker and run:

```sh
dotnet run --project samples/Wolverine
```

For nonstandard ports set **both** `SBL_AMQP_PORT` and `SBL_ADMIN_PORT` to
valid loopback port numbers. No startup purge or namespace-wide delete is
configured. Use only a trusted local broker, never a real namespace; see the
[local safety limits](../../SECURITY.md#local-safety-limits).

## What is verified

Wolverine auto-provisions `wolverine-orders`, topic `wolverine-order-events`,
and subscriptions `billing` and `shipping`; the administration SDK checks all
four entities. The order and event are explicitly sent to ASB endpoints. The
handler checks the queue listener and order ID; each event is checked against
the same ID and its actual listener address. Exactly one delivery from each
subscription is required within the test window. The test waits two additional
seconds to check for immediate duplicates; it cannot rule out later duplicates.

The test also checks:

- One deliberate transient exception is retried once and succeeds.
- A terminal failure is found by ID in the configured buffered endpoint error
  queue `wolverine-order-errors` using an SDK peek.
- A request sent to the order queue receives a correlated reply.
- A scheduled message arrives through that queue no earlier than its due time.
- A sender-only host sends a uniquely identified order, which is peeked in the
  queue after that host stops. After the SQLite broker restarts, a receiving host
  consumes that same order and both subscriptions receive its event; it does
  not resend the order. Startup purge is disabled throughout.

These checks passed with both the explicit custom-port connection strings and
Wolverine's parameterless standard-port emulator configuration. The explicit
configuration needs separate AMQP and HTTP management connection strings, as
shown in the [upstream emulator guide](https://github.com/JasperFx/wolverine/blob/V6.68.4/docs/guide/messaging/transports/azureservicebus/emulator.md).

## Versions and limitations

WolverineFx.AzureServiceBus, WolverineFx and WolverineFx.RuntimeCompilation
are 6.68.4; Azure.Messaging.ServiceBus is 7.20.1 and Microsoft.Extensions.Hosting
is 11.0.1. Wolverine is [MIT licensed](https://github.com/JasperFx/wolverine/blob/V6.68.4/LICENSE);
review transitive package licences separately. RuntimeCompilation supplies the
sample's dynamic handler generation.

Native broker transactions have **not** been verified. Wolverine's own
[transport capability review](https://github.com/JasperFx/wolverine/blob/V6.68.4/TRANSPORT-CAPABILITY-RESEARCH-2026-07-18.md)
lists ASB cross-entity atomic settle-and-send as not exposed by Wolverine. A
Wolverine database-backed outbox is a different mechanism and is outside this
sample; these results do not establish atomicity or exactly-once delivery.
Scheduled cancellation, scheduled retry, native dead-letter subqueues, and
long-duration duplicate detection are also untested.
