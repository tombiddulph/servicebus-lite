# Local SDK reference traces

Reference runs compare `Azure.Messaging.ServiceBus` **7.21.0** against
Microsoft Service Bus Emulator **2.0.1** (with SQL Server 2022) and
`servicebus-lite`. See [compatibility](../compatibility.md) for current SDK
support and [differential conformance](differential-conformance.md) for the
tagged conformance suite.

## Reference smoke summary

An opt-in Docker reference run against Microsoft Service Bus Emulator **2.0.1**
with SQL Server 2022 matched `servicebus-lite` on both local endpoints:

| Endpoint | Observed result on Microsoft’s emulator |
|---|---|
| AMQP (`127.0.0.1:5672`) | Sent a two-message batch, received both tagged messages in peek-lock, abandoned one, observed redelivery with incremented delivery count, and completed both. |
| HTTP administration (`127.0.0.1:5300`) | Created a disposable queue, fetched and listed it, updated `MaxDeliveryCount` from `8` to `9`, verified the update, deleted the queue, and confirmed deletion. |

Normal CI does not start Microsoft’s emulator or SQL Server, and this run does
not claim live Azure parity across every lifecycle edge case.

## Reproducing the wire trace

[`TraceReference.cs`](../../tools/TraceReference.cs) creates a disposable queue
over HTTP, exercises it over AMQP with synthetic messages, deletes it, and
confirms the SDK reports it missing.

Start the
[Microsoft emulator and SQL Server](https://learn.microsoft.com/azure/service-bus-messaging/test-locally-with-service-bus-emulator)
with AMQP on `127.0.0.1:5672` and HTTP administration on `127.0.0.1:5300`. From
the repository root with .NET 11 and PowerShell 7:

```powershell
$env:SERVICEBUS_TRACE_KEY = Read-Host 'Local emulator development key' -MaskInput
try {
    dotnet run --file tools/TraceReference.cs -c Release
} finally {
    Remove-Item Env:SERVICEBUS_TRACE_KEY
}
```

The probe waits up to 60 seconds for HTTP administration, uses a fresh random
queue name, cleans up even if cancelled or if the create response is lost, and
exits non-zero if any check or cleanup fails. It logs only SDK event names,
HTTP methods/statuses, link categories, transfer directions, disposition states,
and typed error conditions — never payloads, credentials, tokens, or entity
names.

## Recorded trace excerpts

### HTTP administration (`:5300`)

```text
HTTP CreateQueue
  HTTP PUT <queue> -> 201
HTTP CreateQueue (duplicate)
  HTTP PUT <queue> -> 409
  SDK ServiceBusException reason=MessagingEntityAlreadyExists transient=False
HTTP DeleteQueue / GetQueue (after delete)
  HTTP DELETE <queue> -> 200
  HTTP GET <queue> -> 200
  SDK ServiceBusException reason=MessagingEntityNotFound transient=False
```

The post-delete `GET` returned HTTP 200 without a usable queue entry, which the
SDK’s
[queue response parser](https://github.com/Azure/azure-sdk-for-net/blob/Azure.Messaging.ServiceBus_7.21.0/sdk/servicebus/Azure.Messaging.ServiceBus/src/Administration/QueuePropertiesExtensions.cs)
maps to `MessagingEntityNotFound`.

### AMQP messaging (`:5672`)

```text
ServiceBus RequestAuthorizationStart -> AMQP attach $cbs (SEND/RECV transfer) -> Complete
ServiceBus PeekMessageStart          -> AMQP attach <entity>/$management (SEND/RECV transfer) -> Complete
ServiceBus AbandonMessageStartCore   -> AMQP SEND/RECV disposition modified -> Complete
ServiceBus CompleteMessageStartCore  -> AMQP SEND/RECV disposition accepted -> Complete
```

The abandoned message was redelivered with an incremented delivery count. Pinned
SDK sources define [`put-token`](https://github.com/Azure/azure-amqp/blob/v2.7.0/Microsoft.Azure.Amqp/Amqp/Cbs/CbsConstants.cs)
for CBS authorisation and
[`com.microsoft:peek-message` / `com.microsoft:receive-by-sequence-number`](https://github.com/Azure/azure-sdk-for-net/blob/Azure.Messaging.ServiceBus_7.21.0/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/ManagementConstants.cs)
for `$management` operations. Settlements above used receive-link dispositions
rather than `com.microsoft:update-disposition`.

| Failure exercised | Observed AMQP evidence | SDK `ServiceBusException.Reason` |
|---|---|---|
| Receive on missing queue | Incoming `detach`, condition `amqp:not-found` | `MessagingEntityNotFound` |
| Complete after lock expiry | Incoming `rejected` disposition, condition `com.microsoft:message-lock-lost` | `MessageLockLost` |
| Retrieve missing deferred sequence | `$management` request/reply transfers | `MessageNotFound` |

All three failures had `IsTransient=false`. Oversized messages, server busy, and
invalid operations were not exercised in this trace.
