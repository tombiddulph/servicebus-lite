# SDK compatibility

Clients connect with the standard local emulator connection string:

```text
Endpoint=sb://localhost;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
```

- **AMQP (`127.0.0.1:5672`):** Plain AMQP 1.0 TCP by default (or opt-in [AMQP over WebSockets](#amqp-over-websockets) / [local TLS & SAS](tls-and-sas.md)).
- **HTTP administration (`127.0.0.1:5300`):** Separate plaintext Atom endpoint (`Endpoint=sb://localhost:5300;...;UseDevelopmentEmulator=true;`), or opt-in [HTTPS administration](https.md).
- **Explorer (`127.0.0.1:5301`):** Separate managed host over the [local management channel](configuration.md#local-management-channel).

## SDKs

**Tested** = linked suite passed at listed version. **Partial** = subset or workaround. **Unverified** = no passing run recorded.

| Client | AMQP/TCP messaging | HTTP administration |
| --- | --- | --- |
| [.NET 7.21.0](../tests/ServiceBusLite.Conformance/ServiceBusLite.Conformance.csproj) | Tested: [lifecycle](../tests/ServiceBusLite.Conformance/ServiceBusRoundTripTests.cs), [batches](../tests/ServiceBusLite.Conformance/BatchRoundTripTests.cs), [concurrency](../tests/ServiceBusLite.Conformance/SettlementLoadTests.cs), [recovery](../tests/ServiceBusLite.Conformance/RestartRecoveryTests.cs) | Tested: all 31 async `ServiceBusAdministrationClient` operations ([queues](../tests/ServiceBusLite.Conformance/Administration/QueueAdministrationTests.cs), [pagination](../tests/ServiceBusLite.Conformance/Administration/QueuePaginationTests.cs), [subscriptions & rules](../tests/ServiceBusLite.Conformance/Administration/SubscriptionRuleAdministrationTests.cs), [runtime properties](../tests/ServiceBusLite.Conformance/Administration/AdministrationRuntimeTests.cs)) |
| [Python 7.15.0](../tests/python/requirements.txt) | Tested: [send, peek-lock, settle, DLQ, deferred, missing queue](../tests/python/smoke_test.py) | Tested with workaround: client 7.15.0 hardcodes `https://`; [smoke_test.py](../tests/python/smoke_test.py) rewrites the local URL to HTTP for full queue/topic/subscription/rule CRUD and runtime properties |
| [JavaScript 7.10.0](../tests/javascript/package.json) | Tested: [send, peek-lock, settle, DLQ, deferred](../tests/javascript/smoke.js) | Tested: full namespace, queue/topic/subscription/rule CRUD, pagination, and runtime properties ([smoke.js](../tests/javascript/smoke.js)) |
| Java 21, `azure-messaging-servicebus` 7.19.2 | Tested: [live suite](../tests/java/README.md) (send, receive, peek, settle, deferred, DLQ, SQL routing, missing-entity errors) | Partial: passes over [HTTPS port `443`](https.md#https-administration-on-port-443). Plain HTTP `:5300` is unsupported because the client hardcodes `https://{host}` |
| Go 1.27.5, `azservicebus` 1.11.0 | Tested: [loopback suite](../tests/go/suite_test.go) (send, peek, settle, deferred, DLQ, SQL routing, `CodeNotFound`) | Partial: passes over [HTTPS (`443` or custom port)](https.md#go-administration-client-trust). Plain HTTP `:5300` is unsupported because the client always dials HTTPS |
| Rust 1.100.1, `azure_messaging_servicebus` 0.22.0 | Partial: [AMQPS probe](../tests/rust/README.md) on `5671` (body, properties, peek-lock, abandon/redelivery, complete, DLQ inspection; close first connection before opening DLQ receiver) | Unverified (uses startup queue) |

### .NET administration

All 31 async `ServiceBusAdministrationClient` operations are tested. Active counts include locked and deferred messages; reading counts never triggers expiry or delivery. `GetNamespacePropertiesAsync` returns the configured namespace (`local`), `Standard` SKU, and compatibility metadata (`SizeInBytes` and transfer counts are `0`; `DELETE` returns HTTP 200 with an empty body).

### SDK quirks

- **Java 7.19.2:** Timed sends to a missing entity map to `MESSAGING_ENTITY_NOT_FOUND`; receives terminate with a `RuntimeException` wrapping `AmqpException` (`NOT_FOUND`). Requesting an already-completed deferred sequence surfaces `GENERAL_ERROR` wrapping Reactor `NoSuchElementException`.
- **Go 1.11.0:** Missing entities map to `*azservicebus.Error` (`CodeNotFound`); deferred retrieval returns `MessageStateDeferred` and completes over the management link.
- **HTTPS administration:** Verified with .NET 7.21.0, MassTransit 8.5.13, Java 7.19.2 (`:443`), and Go 1.11.0 (`:443` and ephemeral ports). Python HTTPS admin is unverified.
- **Synthetic managed identity:** Verified on Linux with `Azure.Identity` 1.21.0 and `Azure.Messaging.ServiceBus` 7.21.0 ([details](managed-identity.md)).

## Frameworks and platforms

| Integration / platform | Notes |
| --- | --- |
| [`ServiceBusLite.Testing`](testing.md) | .NET 11 embedded host with virtual time, fault injection, snapshots, and flow tracing. |
| [Aspire 17.0.2](aspire.md) | Headless container, `.NET` tool (`AddServiceBusLiteTool`), bundled Explorer, live dashboard counts/commands, plus source-only Azure and InProcess adapters. |
| [.NET messaging frameworks](integrations/index.md) | Verified scenarios for [MassTransit](integrations/masstransit.md) and [Wolverine](integrations/wolverine.md); prerequisites for [NServiceBus](integrations/nservicebus.md). |
| [Azure Functions](functions.md) | .NET 10 isolated worker (`ServiceBusTrigger`) verified over Docker bridge with Azurite (`linux/amd64`). |
| [Testcontainers 4.17.0](testcontainers.md) | `ServiceBusLite.Testcontainers` package for `.NET 10` and `.NET 11`; live suite in [tests/testcontainers/README.md](../tests/testcontainers/README.md). |
| Linux / Windows / Apple Silicon macOS | Native AOT binaries for Windows x64/Arm64, Linux x64/Arm64, and macOS Arm64 ([downloads](native-binaries.md)). Docker images are Linux AMD64/ARM64. Intel macOS uses the .NET tool or Docker. |

## AMQP over WebSockets

Set `SERVICEBUSLITE_AMQP_WEBSOCKETS_ENABLED=true` to enable `/$servicebus/websocket` on the administration port (`5300`, off by default; TCP remains available). Use `ws://` on HTTP or `wss://` with [HTTPS administration](https.md) (if AMQP TLS is configured, `SERVICEBUSLITE_ADMIN_HTTPS_PEM` is required for WebSockets too). Browser requests carrying Fetch Metadata or a foreign `Origin` are rejected.

```csharp
var options = new ServiceBusClientOptions
{
    TransportType = ServiceBusTransportType.AmqpWebSockets,
    CustomEndpointAddress = new Uri("ws://127.0.0.1:5300")
};
await using var client = new ServiceBusClient(connectionString, options);
```

For `wss://`, omit `UseDevelopmentEmulator=true` and trust the local CA. Probes exist for [.NET](../tests/websockets/Program.cs), [JavaScript](../tests/javascript/websocket-smoke.js), [Python](../tests/python/websocket_smoke_test.py), and [Java](../tests/java/run-https-admin.sh).

## Differences from Azure

- Single local namespace with unvalidated placeholder credentials by default. No JMS, Entra ID/RBAC, ARM management, or simulated partitioning (see [Scope](scope.md)).
- **Partitioning metadata:** `EnablePartitioning` (immutable after creation), `PartitionKey` (max 128 chars, must match `SessionId` when both are set), and `ViaPartitionKey` round-trip as compatibility metadata with a startup/creation warning that partitioning is not simulated.
- **`Config.json` ownership & hot-reload:** Configured topics, subscriptions, and rules are read-only and exempt from `AutoDeleteOnIdle` unless `SERVICEBUSLITE_CONFIG_EDITABLE=true` (runtime edits persist in SQLite and override the file). `SERVICEBUSLITE_CONFIG_WATCH=true` validates and hot-reloads file changes without deleting non-empty, active, or forwarding-referenced entities.
  - Reload installs the final forwarding routes before moving backlogs. File order does not affect the destination. Empty sources and targets can be removed together. A retained source also retains its forwarding targets.
  - Queue and topic `EnablePartitioning` cannot change after creation; omission means `false`. Reload fails if a new route cannot accept the entire backlog, including when a source message is locked or a session target requires a missing `SessionId`. A failed reload preserves the previous topology and messages. Settle outstanding locks or correct the configuration or storage problem, then retry without restarting.
- **`AutoDeleteOnIdle`:** Enforced on dynamic entities with Azure's 5-minute minimum (`TimeSpan.MaxValue` / near-maximum values disable it; shorter durations return HTTP `400`). Resets on sends, receives, peeks, settlements, links, management calls, and individual entity admin calls. Subscription activity also resets the topic's idle window. Forwarding resets the window at each hop, including subscriptions that forward their messages. With SQLite, sends and moves commit activity with the messages. Even a peek or link change can incur a database write when it advances an enabled idle window. Restarting the broker preserves the remaining window, including after abrupt process exit.

## Sessions

Session-enabled queues and subscriptions (`RequiresSession`) support ordered delivery per `SessionId`:

- **Receivers & locks:** Exclusive session locks (`SessionCannotBeLocked` on contention), `AcceptSessionAsync`, `AcceptNextSessionAsync`, `ServiceBusSessionProcessor` renewal, expiry (`SessionLockLost`), and lease release on close.
- **SQLite restart:** Session leases end on restart. Outstanding deliveries lose their tokens and return in sequence order before the next owner receives, subject to TTL and maximum delivery count. Ordinary non-session PeekLocks retain their original deadlines and tokens.
- **State, deferred, and peek:** Session state get/set, session listing, SQLite persistence, and deferred/peek operations bound to the active owning session lock. Individual message lock renewal via management is rejected on session entities.
- **Transactions & forwarding:** Transactional `complete`, `abandon`, `defer`, and `dead-letter` validate the session lock at staging and commit. `SessionId` is preserved through forwarding; forwarding without a `SessionId` to a session queue is rejected. Duplicate detection is entity-wide across sessions.

## Transactions

Local AMQP transactions work via `TransactionScope` (`IsolationLevel.Serializable`) for atomic sends and settlements across queues, topics, and subscriptions (enable `ServiceBusClientOptions.EnableCrossEntityTransactions` for cross-entity scopes; global transaction IDs are rejected).

- Scoped to the declaring AMQP connection; closing the coordinator link rolls back pending transactions.
- Transactional sends expand local forwarding and topic fan-out during staging (including duplicate history); transactional dead-letter forwarding expands at commit.
- HTTP/Explorer sends, administration edits, scheduled activation, and `ForwardTo` backlog draining do not participate in AMQP transactions.

| Staging bound | Limit |
| --- | --- |
| Pending transactions per AMQP connection | 16 |
| Staged operations per transaction | 64 |
| Staged deliveries per transaction (including fan-out/forwarding) | 100 |
| Staged bytes per transaction | 4 MiB |

Exceeding bounds rejects with `amqp:resource-limit-exceeded` (`QuotaExceeded`), discards staged work without consuming duplicate history, and blocks commit.

## Local auto-forwarding

`ForwardTo` and `ForwardDeadLetteredMessagesTo` route atomically from queues and subscriptions to local queues or topics (bare names or loopback URIs).

- Topic rules and SQL actions run before forwarding to a target topic.
- Matching subscriptions can forward through the same queues or topics. Each copy keeps its rule actions, and downstream duplicate detection still applies.
- Dead-letter forwarding preserves `DeadLetterReason` and `DeadLetterErrorDescription`; if the target is missing, disabled, or matches zero subscriptions, the message stays in the source DLQ.
- Enabling `ForwardTo` on an existing entity drains its backlog in order before later sends.
- Missing targets, self-references, forwarding cycles, remote URIs, subscription targets, and deleting referenced entities are rejected.
- Forwarding queues reject scheduling, including future `ScheduledEnqueueTime` values in local transactions. Ordinary and transactional sends with a default or already-due time forward immediately.

## Entity suspension

Set `Status` in `Config.json`, HTTP administration, or Explorer:

| Entity | Allowed states besides `Active` | Effect |
| --- | --- | --- |
| Queue | `SendDisabled`, `ReceiveDisabled`, `Disabled` | Blocks sends, receives, or both. |
| Topic | `SendDisabled`, `Disabled` | Blocks new publications; existing subscriptions still drain. |
| Subscription | `ReceiveDisabled`, `Disabled` | Blocks receives; matching publications accumulate and siblings continue. |

Blocked operations return `MessagingEntityDisabled`. Peek remains available; receive restrictions also block DLQ receives, deferred retrieval, and deletion; send restrictions block scheduling and cancellation.

## Listener and storage limits

- **Session window:** Incoming AMQP `flow` window `4294967295` is clamped to `2147483647` to avoid counter wrap.
- **Message & frame size:** AMQP frames and completed deliveries are capped at **256 KiB** each; per-request fragmented assembly buffers are capped at **1 MiB** (`amqp:link:message-size-exceeded`).
- **SQL rules:** See [SQL parser limits](filters.md#sql-parser-limits).
- **SQLite:** One broker per file (exclusive lock at startup); transient contention returns `ServiceBusy`; publishes acknowledge only after commit.

Opt-in reference comparisons against Azure and Microsoft's emulator are documented in [differential conformance](maintainers/differential-conformance.md) and [reference traces](maintainers/reference-traces.md).
