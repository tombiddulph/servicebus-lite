# .NET messaging framework compatibility

Each framework example runs against a disposable local broker, sending `SubmitOrder` to a queue and publishing `OrderSubmitted` to a topic with `billing` and `shipping` subscriptions.

## Results by scenario

| Scenario | [MassTransit 8.5.13](masstransit.md) | [Wolverine 6.68.4](wolverine.md) |
| --- | --- | --- |
| Provisioning and repeat startup | Passed (with local overrides) | Passed |
| Command through a queue | Passed | Passed |
| Publish to two subscriptions | Passed | Passed |
| Request/reply | Passed | Passed |
| Retry after transient failure | Passed | Passed |
| Terminal error routing | Passed (`orders_error`) | Passed (`wolverine-order-errors`) |
| Scheduled delivery | Passed | Passed |
| Atomic receive and send | Untested | Untested |
| Pending message survives SQLite restart | Passed | Passed |

- **MassTransit (partial):** Needs separate AMQP/HTTP clients, `_` as namespace separator, and a stable bus queue name for tidy restarts. Finite `AutoDeleteOnIdle` (`>= 5` min) works.
- **Wolverine (verified for scenarios above):** Passes with both explicit custom ports and parameterless default ports (`5672`/`5300`). Error routing uses Wolverine's configured error queue rather than native Service Bus DLQs.
- **[NServiceBus](nservicebus.md):** Excluded from automated runs pending licence review (no live results).

## Run the automated suites (Linux)

Requires the [pinned .NET SDK](../../global.json), Bash, `curl`, and GNU `timeout` as a non-root user with test ports free:

```bash
dotnet run --file tests/integration.cs -c Release -- frameworks
```

Replace `frameworks` with `masstransit` or `wolverine` to run a single suite.

## Connect to an existing local broker

| Host | Messaging | Administration |
| --- | --- | --- |
| [Docker](../docker.md#run-the-headless-broker) | Publish `127.0.0.1:5672:5672` | Publish `127.0.0.1:5300:5300` and wait for `/health` |
| [Aspire](../aspire.md#endpoints-and-connection-strings) (`messaging`) | `MESSAGING_CONNECTION_STRING` | `MESSAGING_ADMIN_CONNECTION_STRING` |

If startup fails, check both ports and confirm HTTP administration requests reach port `5300` — an AMQP connection alone does not verify entity provisioning.
