# Wolverine with servicebus-lite

This experimental, loopback-only example uses the Azure Service Bus transport,
not a custom transport. It requires the shared framework test helper from #197
(`tests/frameworks/broker.sh`) and the repository's .NET SDK 11.0.101. After
that helper is integrated, run from a clean checkout:

```sh
TMPDIR=/tmp/opencode tests/wolverine/run.sh
```

The script builds the broker and sample, refuses occupied ports, starts its own
SQLite-backed broker on AMQP 17671 and HTTP administration 17301, and removes
its disposable database on exit. It runs the sample twice, restarts the broker,
and runs it again. Each run expects one order handler invocation, two event
handler invocations, and the three named listeners. Override the ports with
`SERVICEBUSLITE_WOLVERINE_AMQP_PORT` and `SERVICEBUSLITE_WOLVERINE_ADMIN_PORT`.
To test Wolverine's parameterless emulator defaults instead, with both ports free:

```sh
SERVICEBUSLITE_WOLVERINE_AMQP_PORT=5672 \
SERVICEBUSLITE_WOLVERINE_ADMIN_PORT=5300 \
SERVICEBUSLITE_WOLVERINE_DEFAULTS=true tests/wolverine/run.sh
```

The sample explicitly sends `SubmitOrder` to `asb://queue/wolverine-orders`;
the handler sends `OrderSubmitted` to `asb://topic/wolverine-order-events`.
Wolverine provisions that queue, topic and the `billing` and `shipping`
subscriptions. Both subscriptions call the same demonstration handler. No
startup purge or namespace-wide delete is configured. For a standalone run,
start a disposable broker yourself, then `dotnet run --project samples/Wolverine`.
Set both `SBL_AMQP_PORT` and `SBL_ADMIN_PORT` for non-default loopback ports.
The credentials in the example are dummy emulator values. Never use this
configuration for a real namespace; see [local safety limits](../../SECURITY.md#local-safety-limits).

## Versions and evidence

WolverineFx.AzureServiceBus, WolverineFx and WolverineFx.RuntimeCompilation are
pinned/resolved to **6.68.4**; Azure.Messaging.ServiceBus resolves to **7.20.1**;
Microsoft.Extensions.Hosting is **11.0.1**. Wolverine is [MIT licensed](https://github.com/JasperFx/wolverine/blob/main/LICENSE);
review transitive package licences separately. Configuration follows the
[upstream emulator guide](https://github.com/JasperFx/wolverine/blob/main/docs/guide/messaging/transports/azureservicebus/emulator.md).
RuntimeCompilation is required for this example's dynamic handler generation.
The explicit custom-port overload requires both AMQP and management connection
strings, as upstream documents.

On the tested local broker, the runner passed on 17671/17301 with explicit
strings and on 5672/5300 using the parameterless overload. In both cases it
observed startup with existing entities and after broker restart, and one order
and two event deliveries per run. Both sends address transport endpoints
explicitly; listener startup logs identify both subscriptions. This is not a
per-subscription identity assertion: two deliveries alone do not prove one came
from each subscription or exclude delayed duplicates beyond the two-second
observation window.

## Gaps

This is an initial compatibility probe, not a full #199 verification. It does
not yet inspect entities independently via the management API, prove pending
message survival across SQLite restart, or verify each subscription separately.
Request/reply, transient retries, terminal error destination, scheduling and
transaction behavior have not been tested. No claim of support is made for
those scenarios. The broker restart currently verifies persisted topology and a
new flow, not a message queued before the restart. CI integration is out of scope.
