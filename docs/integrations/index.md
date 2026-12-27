# .NET messaging framework compatibility

Use the framework's Azure Service Bus transport against a disposable local
broker. Start with the [MassTransit](masstransit.md) or [Wolverine](wolverine.md)
order example. Each sends `SubmitOrder` to a queue and publishes
`OrderSubmitted` to a topic with billing and shipping subscriptions.

## Run the checks

From the repository root on Linux, use the [pinned .NET SDK](../../global.json),
Bash, curl and GNU `timeout`. Run as a non-root user with the test ports free:

```sh
dotnet run --file tests/integration.cs -c Release -- frameworks
```

Use `masstransit` or `wolverine` in place of `frameworks` for a single suite.
The command builds its own broker, runs each suite in isolation and removes
the disposable data on exit. The manual **Integration** workflow runs the two
suites as separate jobs. [NServiceBus](nservicebus.md) is excluded pending
licence review. It has no live test results.

## Results by scenario

These results apply to the versions and examples below. **Passed** means the
linked check observed the stated outcome. **Untested** means the check provides
no evidence for that behaviour. A successful SDK check alone does not establish
framework compatibility.

| Scenario | [MassTransit 8.5.13](masstransit.md) | [Wolverine 6.68.4](wolverine.md) |
| --- | --- | --- |
| Provisioning and repeat startup | Passed with local overrides | Passed |
| Command through a queue | Passed | Passed |
| Publish to two subscriptions | Passed | Passed |
| Request/reply | Passed | Passed |
| Retry after transient failure | Passed | Passed |
| Terminal error routing | Passed (`orders_error`) | Passed (`wolverine-order-errors`) |
| Scheduled delivery | Passed | Passed |
| Atomic receive and send | Untested | Untested |
| Pending message survives SQLite restart | Passed | Passed |

- **MassTransit — partial.** Use separate AMQP and HTTP clients and `_` as the
  namespace separator. A stable bus queue name keeps immediate restarts tidy.
  Finite `AutoDeleteOnIdle` values of at least five minutes work. The
  [topology probe](../../tests/masstransit/README.md) also covers forwarding,
  SQL rules, request/reply and optional HTTPS administration. The
  [hosted example](../../samples/MassTransit) checks the order flow.
- **Wolverine — verified for the scenarios above.** The
  [live suite](../../tests/wolverine/run.sh) checks the billing and shipping
  listener addresses and peeks the pending order before broker shutdown.
  It passed with explicit ports and the parameterless emulator configuration
  on ports 5672 and 5300. The error queue is a configured Wolverine destination;
  this check does not cover Service Bus dead-letter subqueues.

## Connect an application to an existing local broker

Use a separate disposable namespace for manual examples. The automated suites
refuse to attach to an occupied port. Keep `UseDevelopmentEmulator=true` and
synthetic credentials confined to local settings, and use only synthetic
orders. Never point the examples at a live namespace.

| Host | Messaging | Administration |
| --- | --- | --- |
| [Docker](../docker.md#run-the-image), sample on the host | Publish `127.0.0.1:5672:5672` | Publish `127.0.0.1:5300:5300` and wait for `/health` |
| [Aspire](../aspire.md#broker-endpoints-and-connections), resource named `messaging` | Read `MESSAGING_CONNECTION_STRING` | Read `MESSAGING_ADMIN_CONNECTION_STRING` |

With Docker, pass the published host ports to the sample. With Aspire, use
the two injected connection strings in your application's transport setup;
Aspire assigns the host ports dynamically. The standalone examples accept
loopback port numbers. See each guide for the variable names.

If startup fails, check both ports, then check that management requests reach
the HTTP listener. A successful AMQP connection alone does not verify entity
creation. To inspect topology manually, use [Explorer](../management-ui.md)
with a supported broker host. The automated suites run headless.
