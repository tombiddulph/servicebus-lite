# Local lifecycle recovery

Expected behaviour when a worker, management client, or broker is interrupted locally:

| Event | In-memory broker | SQLite broker |
| --- | --- | --- |
| Worker stops holding a peek-locked message | Redelivered after lock expiry (closing a session receiver can release the session sooner). | Same while the broker stays running. |
| Broker stops or crashes | Entities and messages are lost (`Config.json` may recreate empty entities on restart). | Committed entities and messages survive restart. Inspect state before retrying an interrupted operation. |
| Explorer or MCP disconnects | SDK messaging continues unaffected. | Same. |

Redelivery is at-least-once, not exactly-once — keep handlers idempotent, and receive a fresh delivery rather than reusing an expired or pre-restart lock token.

## Manual sleep and resume check

OS suspend/resume behaviour is not automated by the test suite. To check it manually:

1. With a short lock duration, send a message and pause a worker at a breakpoint after receiving it. Record the message ID, delivery count, and `LockedUntil`.
2. Suspend the machine longer than the lock duration, then resume and reconnect.
3. Verify that settling the old delivery fails, then receive again with a fresh receiver and check the incremented delivery count. Repeat with a session-enabled queue.
4. Scheduled activations and TTL expiries that became due during suspend are processed after resume.

When restarting a SQLite broker, keep the database file and its WAL sidecars together, wait for the previous process to exit, and never open the same database in two brokers at once.

## Focused regression tests

From the repository root:

**Bash**

```bash
DOTNET_PROCESSOR_COUNT=2 dotnet test tests/ServiceBusLite.Conformance/ServiceBusLite.Conformance.csproj -c Release \
  --filter 'FullyQualifiedName~WorkerTerminationTests|FullyQualifiedName~RestartRecoveryTests|FullyQualifiedName~Killed_broker_restarts|FullyQualifiedName~PeekLockReconnectTests|FullyQualifiedName~Session_lock_expiry_loses_lease'

DOTNET_PROCESSOR_COUNT=2 dotnet test tests/ServiceBusLite.Mcp.Tests/ServiceBusLite.Mcp.Tests.csproj -c Release \
  --filter 'FullyQualifiedName~CompanionLifecycleTests'
```

**PowerShell**

```pwsh
$env:DOTNET_PROCESSOR_COUNT = '2'
dotnet test tests/ServiceBusLite.Conformance/ServiceBusLite.Conformance.csproj -c Release `
  --filter 'FullyQualifiedName~WorkerTerminationTests|FullyQualifiedName~RestartRecoveryTests|FullyQualifiedName~Killed_broker_restarts|FullyQualifiedName~PeekLockReconnectTests|FullyQualifiedName~Session_lock_expiry_loses_lease'

dotnet test tests/ServiceBusLite.Mcp.Tests/ServiceBusLite.Mcp.Tests.csproj -c Release `
  --filter 'FullyQualifiedName~CompanionLifecycleTests'
```

These tests cover killing a worker holding a queue or session lock, stopping Explorer and MCP mid-receive, and restarting a killed broker on the same ports and management instance across memory and SQLite modes.
