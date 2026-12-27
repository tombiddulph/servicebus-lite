# Wolverine

Tested with `WolverineFx.AzureServiceBus`, `WolverineFx`, and `WolverineFx.RuntimeCompilation` **6.68.4** (MIT licensed), `Azure.Messaging.ServiceBus` **7.20.1**, and `Microsoft.Extensions.Hosting` **11.0.1**.

## Run the sample

Start a disposable broker on default ports (`5672`/`5300`), then run the sample:

**Bash**

```bash
dotnet run --project samples/Wolverine
```

**PowerShell**

```pwsh
dotnet run --project samples/Wolverine
```

For non-default ports, set both `SBL_AMQP_PORT` and `SBL_ADMIN_PORT` on the sample to match your broker.

### Automated Linux suite

On Linux (Bash, `curl`, GNU `timeout`), run the isolated SQLite suite from the repository root:

```bash
# Isolated custom ports (17671 / 17301)
bash tests/wolverine/run.sh

# Parameterless default emulator configuration (5672 / 5300 must be free)
SERVICEBUSLITE_WOLVERINE_AMQP_PORT=5672 \
SERVICEBUSLITE_WOLVERINE_ADMIN_PORT=5300 \
SERVICEBUSLITE_WOLVERINE_DEFAULTS=true bash tests/wolverine/run.sh
```

Override ports with `SERVICEBUSLITE_WOLVERINE_AMQP_PORT` and `SERVICEBUSLITE_WOLVERINE_ADMIN_PORT`. Successful runs end with `wolverine: OK` (exception logs for the deliberate transient and terminal test failures are expected).

## Verified scenarios and limits

- **Verified:** Auto-provisioning (`wolverine-orders`, `wolverine-order-events`, `billing`, `shipping`), command delivery, fan-out to both subscriptions, transient retry, terminal error routing to `wolverine-order-errors`, request/reply, scheduled delivery, and pending order survival across a SQLite broker restart — with both explicit AMQP/HTTP connection strings and Wolverine's parameterless emulator configuration.
- **Untested:** Native broker transactions (Wolverine does not expose ASB cross-entity atomic settle-and-send), schedule cancellation, scheduled retry, native Service Bus dead-letter subqueues, and long-duration duplicate detection.
