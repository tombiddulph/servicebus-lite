# SDK compatibility

## Target contract

Clients connect with a connection string in the documented local emulator form, for example:

```
Endpoint=sb://localhost;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
```

For entity administration use a separate [HTTP endpoint](https://learn.microsoft.com/azure/service-bus-messaging/test-locally-with-service-bus-emulator) with the administration client:

```
Endpoint=sb://localhost:5300;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
```

The goal is that unmodified official SDK code runs against `servicebus-lite` without special-casing. The table distinguishes target capabilities from package versions and scenarios verified below.

## SDKs

| SDK | Target | Verification |
|---|---|---|
| `Azure.Messaging.ServiceBus` (.NET) | Full MVP surface | Conformance tests in CI |
| `azure-servicebus` (Python) | Full MVP surface | 7.15.0 live smoke test |
| `@azure/service-bus` (JavaScript) | MVP surface, send/receive + admin | 7.10.0 live smoke test |
| `azure-messaging-servicebus` (Java) | Best effort | Manual/soon after |
| Go (`azservicebus`) | Best effort | Manual |

## Public reference

Official emulator overview and documented limitations:
<https://learn.microsoft.com/en-us/azure/service-bus-messaging/overview-emulator>

Public emulator installer repository (config format and connection strings):
<https://github.com/Azure/azure-service-bus-emulator-installer>

## Executable checks

Run `dotnet test -c Release` from the repository root with the .NET 11 SDK. Tests start isolated loopback servers; no Azure account or emulator container is required. CI also runs each live SDK smoke test sequentially against its own local host process, waits for `/health` readiness, and stops the host afterward.

| Package | Tested scenario |
|---|---|
| `Azure.Messaging.ServiceBus` 7.21.0 | HTTP queue metadata create/get/list/update/delete, missing/duplicate errors and SQLite metadata reopen. |
| `Azure.Messaging.ServiceBus` 7.21.0 | AMQP send, peek-lock receive, complete and empty receive. Create via HTTP, use via AMQP, delete and verify subsequent sends fail. |
| `Azure.Messaging.ServiceBus` 7.21.0 | AMQP batch send, abandon/redelivery, receive-and-delete, and dead-letter receive. Publish to a configured topic and receive from default and SQL-filtered subscriptions, with SQL actions isolated to the matching subscription. |
| `Azure.Messaging.ServiceBus` 7.21.0 | Queue peek of active messages, scheduling via send and the management API, scheduled message cancellation, and message lock renewal. |
| `Azure.Messaging.ServiceBus` 7.21.0 | Configured topic scheduling via send and the management API, cancellation, and fan-out after a SQLite restart. |
| `Azure.Messaging.ServiceBus` 7.21.0 | Topic, subscription, and rule administration over HTTP, immediate AMQP routing after edits, and SQLite restart recovery of SDK-created topology and pending schedules. |
| `Azure.Messaging.ServiceBus` 7.21.0 | Defer and retrieve queue messages by sequence number. Batch retrieval is atomic in peek-lock and receive-and-delete; a missing sequence leaves the other messages deferred. |
| `Azure.Messaging.ServiceBus` 7.21.0 | Opt-in reference smoke: send an SDK batch, abandon and redeliver one tagged message, then complete the tagged messages on an explicitly authorized empty dedicated queue. |
| `azure-servicebus` 7.15.0 | Live smoke: send, peek-lock receive, complete and empty receive on `orders`; create an HTTP-admin queue, use it over AMQP with different casing, delete it, and verify the SDK reports the missing entity. |
| `@azure/service-bus` 7.10.0 | Live smoke: send, peek-lock receive, complete and empty receive on `orders`. |

### Opt-in .NET reference queue smoke test

This test is skipped unless all three environment variables are set. Use only a queue you are authorized to use that is empty and dedicated exclusively to this test; do not point it at a production or shared queue. The test peeks before sending and refuses a non-empty queue without settling anything. If a message appears during the test that does not have this run's unique tag, the test fails without settling the messages it received. A concurrent producer can still race the initial empty check, so keep the queue exclusive for the entire run. No namespace or entity is created or deleted.

PowerShell:

```powershell
$env:SERVICEBUS_REFERENCE_CONNECTION_STRING = 'Endpoint=sb://127.0.0.1:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;'
$env:SERVICEBUS_REFERENCE_QUEUE = 'dedicated-empty-queue'
$env:SERVICEBUS_REFERENCE_ALLOW_DEDICATED_QUEUE = 'YES'
dotnet test tests/ServiceBusLite.Conformance/ServiceBusLite.Conformance.csproj -c Release --filter FullyQualifiedName~OfficialSdkReferenceQueueTests
```

Bash:

```bash
export SERVICEBUS_REFERENCE_CONNECTION_STRING='Endpoint=sb://127.0.0.1:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;'
export SERVICEBUS_REFERENCE_QUEUE='dedicated-empty-queue'
export SERVICEBUS_REFERENCE_ALLOW_DEDICATED_QUEUE=YES
dotnet test tests/ServiceBusLite.Conformance/ServiceBusLite.Conformance.csproj -c Release --filter FullyQualifiedName~OfficialSdkReferenceQueueTests
```

Replace the connection string and queue name with the authorized reference endpoint and its dedicated empty queue. Keep credentials in a secret store or local environment rather than shell history where possible. The scenario uses unique message IDs and a 30-second overall timeout; SDK exception details are withheld from test output to avoid printing the endpoint or credentials.

## How we establish compatibility

1. Write a conformance scenario once (send/receive, peek-lock, dead-letter, subscription fan-out, filter matching, scheduled message, admin CRUD).
2. Use opt-in reference runs against isolated test entities. Resolve differences in order: published Azure contract, observed Azure behaviour, official emulator behaviour. Capture HTTP administration separately from AMQP messaging. Use synthetic payloads and redact secrets before sharing diagnostics.
3. Run the same scenario against `servicebus-lite`; differences become issues or documented deviations.
4. Pin SDK versions for required CI tests. Track pending scenarios separately and run SDK upgrade checks independently. Include batches, processor prefetch, competing consumers, and immediate AMQP use of an HTTP-created queue.

## Known deviations (planned)

- No fixed quota ceilings (see [scope.md](scope.md))
- Durable persistence across restarts via SQLite
- Unsupported advanced features return explicit, documented Service Bus errors rather than silent success
