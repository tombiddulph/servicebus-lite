# Use with Azure Functions

`servicebus-lite` works with the Azure Functions .NET isolated worker (`ServiceBusTrigger`) over AMQP/TCP without Azure credentials or cloud storage. Use synthetic data on isolated local networks (see [SECURITY.md](../SECURITY.md)).

## Connection strings

Configure your Functions app setting (e.g. `ServiceBus`) with `UseDevelopmentEmulator=true`:

```text
Endpoint=sb://messaging;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
```

- **Messaging triggers and senders** connect over AMQP on port `5672` via the host or container alias (no port is needed in the connection string).
- **Container-to-container SDK administration** (`ServiceBusAdministrationClient`) requires a separate connection string targeting port `5300` (`Endpoint=sb://messaging:5300;...`) and setting `SERVICEBUSLITE_ADMIN_ALIAS=messaging` alongside `SERVICEBUSLITE_CONTAINER_BIND=true` on the broker. The alias must match the exact broker container DNS name and permits Atom HTTP administration only—it cannot open Explorer.

## Docker networking tips

- Attach the Functions host, Azurite (`AzureWebJobsStorage`, ports `10000–10002`), and `servicebus-lite` to a user-defined Docker bridge network with alias `messaging` on the broker. Avoid `--internal` if you also publish loopback host ports (`-p 127.0.0.1::5672`), as Docker ignores `-p` mappings on internal networks.
- The Functions host uses Azurite for local lease and bookkeeping storage only; no Azure Storage account is required.
- For graceful `SIGTERM` shutdown in containerised test runs, invoke `/azure-functions-host/Microsoft.Azure.WebJobs.Script.WebHost` directly as PID 1 instead of the base image's shell wrapper.

## Tested versions

| Component | Version |
| --- | --- |
| Azure Functions host image | `4.1055.300-4-dotnet-isolated10.0` |
| `Microsoft.Azure.Functions.Worker` | `2.52.0` |
| `Microsoft.Azure.Functions.Worker.Sdk` | `2.1.0` |
| `Microsoft.Azure.Functions.Worker.Extensions.ServiceBus` | `5.24.0` (WebJobs Service Bus `5.17.0`) |
| `Azure.Messaging.ServiceBus` | `7.21.0` |
| Azurite | `3.38.0` |

## Scope and probe harness

Verified scenarios cover .NET 10 isolated queue and topic/subscription triggers with manual settlement (`ServiceBusMessageActions`), retries, `MaxDeliveryCountExceeded` dead-lettering, case-insensitive paths, and graceful host restart against an in-memory broker. Sessions, duplicate detection, forwarding, subscription filter rules, prefetch/batching, and high concurrency are not covered by the probe.

To run the automated Docker verification suite, see [tests/functions/README.md](../tests/functions/README.md).
