# Local lifecycle recovery

Use synthetic messages and a disposable broker instance when exercising recovery.
Keep the configured ports, management instance and SQLite file private to that
instance. See [local management](management-ui.md) and [MCP](mcp.md) for setup.

| Event | In-memory broker | SQLite broker |
| --- | --- | --- |
| Worker stops with a peek-locked message | The message can be redelivered after the lock expires; closing a session receiver can release its session sooner. | The same while the broker remains running. |
| Broker stops or crashes | Entities and messages are lost. Startup configuration may recreate entities, but not their messages. | Committed entities and messages survive restart. An interrupted operation can have an uncertain outcome; inspect state before retrying. |
| Explorer or MCP disconnects | These are separate management clients; their disconnection should not stop SDK messaging. | Same. |

Redelivery is not exactly-once processing. A worker may have performed its
side effect before losing a lock or before a completion was acknowledged.
Use idempotent handlers. Do not assume an old lock token remains valid after
expiry or restart; receive a new delivery before settling it.

## Manual sleep and resume check

Actual suspension depends on the operating system, container runtime and clock
and is not automated by the lifecycle tests. With a short lock duration, send
a synthetic message and stop a worker at a breakpoint after receiving it.
Record the message ID, delivery count and locked-until time. Suspend the machine
longer than the lock, resume it, and reconnect if necessary. Attempt settlement
with the old delivery, then receive again with a fresh receiver and check the
message ID and delivery count. Repeat with a session-enabled queue and a
session receiver. A disconnect may release a session before the original
deadline; expired locks should not be treated as renewable. Scheduled messages
and TTLs may also become due during the pause. Allow time for the broker to
process them after resume; do not infer an exact wake-up latency.

To exercise the full local workflow, stop the worker while holding a delivery,
restart Explorer and the MCP client while another SDK receive is pending, then
send and receive a new message. Restart the broker and repeat with both memory
and a disposable SQLite path. For SQLite, preserve the database and its WAL
sidecars together, and do not open the same database in two broker processes.
Wait for the old process to exit before restarting. If ports or management
connections remain unavailable, check for an old process and matching
management instance before retrying; do not delete a live database.

Focused regression coverage can be run from the repository root:

```sh
DOTNET_PROCESSOR_COUNT=2 dotnet test tests/ServiceBusLite.Conformance/ServiceBusLite.Conformance.csproj -c Release --filter 'FullyQualifiedName~WorkerTerminationTests|FullyQualifiedName~RestartRecoveryTests|FullyQualifiedName~Killed_broker_restarts|FullyQualifiedName~PeekLockReconnectTests|FullyQualifiedName~Session_lock_expiry_loses_lease'
DOTNET_PROCESSOR_COUNT=2 dotnet test tests/ServiceBusLite.Mcp.Tests/ServiceBusLite.Mcp.Tests.csproj -c Release --filter 'FullyQualifiedName~CompanionLifecycleTests'
```

These tests kill a separate worker holding a queue or session delivery, stop
Explorer and MCP during an outstanding SDK receive, and restart a killed
standalone broker on the same ports and management instance. They cover both
storage modes; on Unix they also check graceful process shutdown removes the
management discovery descriptor. A force-killed process cannot clean up its
descriptor itself; a restarted broker replaces it. The tests do not simulate an
operating-system suspend or prove power-loss durability.
