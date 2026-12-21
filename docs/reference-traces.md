# Local SDK reference traces

[`TraceReference.cs`](../tools/TraceReference.cs) uses `Azure.Messaging.ServiceBus` **7.21.0** against the Microsoft Service Bus Emulator **2.0.1**. It creates one disposable queue over HTTP, immediately uses it over AMQP, and then deletes it and checks that the SDK can no longer get it. It sends only synthetic messages.

## Reproduce

Start the [Microsoft emulator and its SQL Server dependency](https://learn.microsoft.com/azure/service-bus-messaging/test-locally-with-service-bus-emulator) with AMQP published on `127.0.0.1:5672` and HTTP administration on `127.0.0.1:5300`. From the repository root with .NET 11 and PowerShell 7:

```powershell
$env:SERVICEBUS_TRACE_KEY = Read-Host 'Local emulator development key' -MaskInput
try {
    dotnet run --file tools/TraceReference.cs -c Release
} finally {
    Remove-Item Env:SERVICEBUS_TRACE_KEY
}
```

The probe waits up to 60 seconds for HTTP administration and bounds the scenario and cleanup separately. It uses a fresh random queue name; cleanup runs even if the create response is lost or the probe is cancelled. The command exits nonzero if a checked result differs or if cleanup cannot be verified.

The SDK's `Azure-Messaging-ServiceBus` events supply operation names and `Azure-Core` HTTP diagnostics supply methods and statuses. The SDK's AMQP dependency exposes link and frame callbacks, which add the CBS and `$management` link categories, transfer directions, disposition states and selected AMQP error conditions. These callbacks provide the missing detail without a relay or packet capture. The probe emits only those fields and typed SDK failure reasons; it never writes raw event payloads, frames, headers, credentials, tokens (including lock tokens), entity names, or message bodies. Save the probe's output directly if needed.

## Recorded results

Observed on 2026-12-21 on Microsoft emulator 2.0.1 with SQL Server 2022. These excerpts omit repetitive link lifecycle events and transfers.

### HTTP administration on port 5300 ([#9](https://github.com/tombiddulph/servicebus-lite/issues/9))

```text
HTTP CreateQueue
  HTTP PUT <queue>
  HTTP 201
HTTP CreateQueue (duplicate)
  HTTP PUT <queue>
  HTTP 409
  SDK ServiceBusException reason=MessagingEntityAlreadyExists transient=False
HTTP DeleteQueue / GetQueue (after delete)
  HTTP DELETE <queue>
  HTTP 200
  HTTP GET <queue>
  HTTP 200
  SDK ServiceBusException reason=MessagingEntityNotFound transient=False
```

The GET after deletion returned HTTP 200 in this run. The SDK's [queue response parser](https://github.com/Azure/azure-sdk-for-net/blob/Azure.Messaging.ServiceBus_7.21.0/sdk/servicebus/Azure.Messaging.ServiceBus/src/Administration/QueuePropertiesExtensions.cs) can produce `MessagingEntityNotFound` from a successful HTTP response without a usable queue entry. The trace excludes the XML.

### AMQP messaging on port 5672 ([#12](https://github.com/tombiddulph/servicebus-lite/issues/12))

```text
  ServiceBus RequestAuthorizationStart
  AMQP attach $cbs
  AMQP SEND transfer
  AMQP RECV transfer
  ServiceBus RequestAuthorizationComplete
  ServiceBus PeekMessageStart
  AMQP attach <entity>/$management
  AMQP SEND transfer
  AMQP RECV transfer
  ServiceBus PeekMessageComplete
  ServiceBus AbandonMessageStartCore
  AMQP SEND disposition modified
  AMQP RECV disposition modified
  ServiceBus AbandonMessageCompleteCore
  ServiceBus CompleteMessageStartCore
  AMQP SEND disposition accepted
  AMQP RECV disposition accepted
  ServiceBus CompleteMessageCompleteCore
```

The probe verified that the abandoned message was redelivered with its delivery count incremented. The pinned sources identify the application-property operation names: [`put-token`](https://github.com/Azure/azure-amqp/blob/v2.7.0/Microsoft.Azure.Amqp/Amqp/Cbs/CbsConstants.cs) for CBS authorization, and [`com.microsoft:peek-message` and `com.microsoft:receive-by-sequence-number`](https://github.com/Azure/azure-sdk-for-net/blob/Azure.Messaging.ServiceBus_7.21.0/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/ManagementConstants.cs) for peek and deferred receive on `$management`. The probe does not decode application properties. The abandon and complete shown here use receive-link dispositions; the management `com.microsoft:update-disposition` path was not exercised.

| Failure exercised | Observed AMQP evidence | SDK `ServiceBusException.Reason` |
|---|---|---|
| Receive on a missing queue | Incoming `detach`, condition `amqp:not-found` | `MessagingEntityNotFound` |
| Complete after lock expiry | Incoming `rejected` disposition, condition `com.microsoft:message-lock-lost` | `MessageLockLost` |
| Retrieve a missing deferred sequence number | `$management` request and reply transfers; response status and condition were not decoded | `MessageNotFound` |

All three failures had `IsTransient=false`. Oversize messages, server busy and invalid operations were not exercised; this run makes no claim about their wire mapping or about live Azure.
