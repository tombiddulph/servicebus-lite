# SDK compatibility

## Target contract

Clients connect with a connection string in the documented local emulator form, for example:

```
Endpoint=sb://localhost;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
```

The goal is that unmodified official SDK code runs against `servicebus-lite` without special-casing.

## SDKs

| SDK | Target | Verification |
|---|---|---|
| `Azure.Messaging.ServiceBus` (.NET) | Full MVP surface | Integration tests in CI |
| `azure-servicebus` (Python) | Full MVP surface | Integration tests |
| `@azure/service-bus` (JavaScript) | MVP surface, send/receive + admin | Integration tests |
| `azure-messaging-servicebus` (Java) | Best effort | Manual/soon after |
| Go (`azservicebus`) | Best effort | Manual |

## Public reference

Official emulator overview and documented limitations:
<https://learn.microsoft.com/en-us/azure/service-bus-messaging/overview-emulator>

Public emulator installer repository (config format and connection strings):
<https://github.com/Azure/azure-service-bus-emulator-installer>

## How we establish compatibility

1. Write a conformance scenario once (send/receive, peek-lock, dead-letter, subscription fan-out, filter matching, scheduled message, admin CRUD).
2. Run it against the official local emulator or a development Azure Service Bus namespace to capture expected behaviour, error conditions and management responses.
3. Run the same scenario against `servicebus-lite`; differences become issues or documented deviations.

## Known deviations (planned)

- No fixed quota ceilings (see [scope.md](scope.md))
- Durable persistence across restarts via SQLite
- Unsupported advanced features return explicit, documented Service Bus errors rather than silent success
