# SDK compatibility

To move an existing Microsoft emulator setup to `servicebus-lite`, see the
[migration and troubleshooting guide](migration.md).

## Target contract

Clients connect with the documented local emulator connection string:

```text
Endpoint=sb://localhost;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
```

- **AMQP messaging (`127.0.0.1:5672`):** AMQP 1.0 over plain TCP by default,
  accepting placeholder credentials without validation. Use the default
  `ServiceBusTransportType.AmqpTcp`; `AmqpWebSockets` is unsupported and fails
  with `WebSocketException`.
- **HTTP administration (`127.0.0.1:5300`):** separate plaintext endpoint using
  `Endpoint=sb://localhost:5300;...;UseDevelopmentEmulator=true;`.

## SDKs

**Tested** = linked scenarios passed with listed versions. **Partial** = covers
a subset or requires a workaround. **Unverified** = no passing run recorded.
**Unsupported** = excluded by the broker or client.

| Client | AMQP/TCP messaging | HTTP administration |
|---|---|---|
| [.NET 7.21.0](../tests/ServiceBusLite.Conformance/ServiceBusLite.Conformance.csproj) | Tested: [lifecycle](../tests/ServiceBusLite.Conformance/ServiceBusRoundTripTests.cs), [batches](../tests/ServiceBusLite.Conformance/BatchRoundTripTests.cs), [concurrency](../tests/ServiceBusLite.Conformance/SettlementLoadTests.cs), [recovery](../tests/ServiceBusLite.Conformance/RestartRecoveryTests.cs) | Tested: [queue CRUD](../tests/ServiceBusLite.Conformance/Administration/QueueAdministrationTests.cs), [pagination](../tests/ServiceBusLite.Conformance/Administration/QueuePaginationTests.cs), [subscriptions and rules](../tests/ServiceBusLite.Conformance/Administration/SubscriptionRuleAdministrationTests.cs) |
| [Python 7.15.0](../tests/python/requirements.txt) | Partial: [send, peek-lock, complete, missing queue](../tests/python/smoke_test.py) | Unverified SDK (smoke uses `urllib` for queue CRUD). |
| [JavaScript 7.10.0](../tests/javascript/package.json) | Partial: [send, peek-lock, complete](../tests/javascript/smoke.js) | Partial: [queue CRUD and pagination](../tests/javascript/smoke.js); topic/rule admin unverified. |
| Java 21, `azure-messaging-servicebus` 7.19.2 | Tested: [live suite](../tests/java/README.md) (send, receive, peek, settlement, DLQ metadata, SQL routing) | Unsupported: client hardcodes `https://{host}` and drops custom port. |
| Go 1.27.5, `azservicebus` 1.11.0 | Partial: [loopback suite](../tests/go/suite_test.go) (settlement, DLQ metadata, SQL routing); missing entities return raw AMQP errors | Unsupported: client requires HTTPS. |
| Rust 1.100.1, `azure_messaging_servicebus` 0.22.0 (Git `da945e0`) | Partial: [AMQPS probe](../tests/rust/README.md) on 5671 covers body, properties, peek-lock, abandon/redelivery, complete and dead-letter inspection. Close the first connection before opening the DLQ receiver. | Unverified; uses the broker’s startup queue. |

**Java 7.19.2 notes:** the broker preserves unsigned AMQP message-ID types on
management responses, echoes settlement outcome types, and accepts both
symbol-keyed (.NET) and string-keyed (Java/Go) DLQ error-info maps. Missing
entities surface as `GENERAL_ERROR` (timed send) or a terminated-receiver
`RuntimeException` (timed receive) wrapping `NOT_FOUND` rather than
`MESSAGING_ENTITY_NOT_FOUND`. See [tests/java/README.md](../tests/java/README.md).

### Synthetic managed identity

On Linux, `Azure.Identity` 1.21.0 and `Azure.Messaging.ServiceBus` 7.21.0
passed the [isolated AMQPS probe](managed-identity.md) with system-assigned
`ManagedIdentityCredential` and a restricted `DefaultAzureCredential`, locally
and in Docker. Coverage includes send, receive, settlement, redelivery, peek
and rejection of an invalid header and bearer. Other SDKs are unverified.

### HTTPS administration

With [HTTPS enabled](https.md), .NET 7.21.0 passed [queue CRUD and listing](../tests/ServiceBusLite.Conformance/HttpsAdministrationTests.cs)
and the MassTransit 8.5.13 topology scenario passed with a trusted temporary
certificate. Python, Go and Java administration over HTTPS remain unverified;
Java 7.19.2 also requires the default HTTPS port. The table above covers HTTP.

## Frameworks and packaging

| Integration | Evidence and limits |
|---|---|
| .NET 11 embedded testing | [Isolated hosts, manual time and SQLite restart](../tests/ServiceBusLite.Conformance/EmbeddedHostTests.cs). Run `bash tests/embedded/run.sh` to exercise the [quick start](testing.md) against a locally packed library. |
| Aspire 17.0.2, .NET 11 AppHost | Tested: [orders sample](../samples/Aspire/README.md), dynamic ports, health, isolated local resources. The [Azure adapter](design/proposals/aspire-azure.md) is a prototype. |
| MassTransit.Azure.ServiceBus.Core 8.5.13 | Partial: [topology probe](../tests/masstransit/README.md) covers provisioning, forwarding, fault routing, SQL routing, request/response, retry, and SQLite restart. Requires local-only overrides (separate AMQP/HTTP clients, non-`/` separator, stable queue name, `AutoDeleteOnIdle = TimeSpan.MaxValue`). |
| Azure Functions 4.1055.300.4, isolated Worker 2.52.0, SB ext 5.24.0 | Tested locally: [Docker bridge probe](functions.md) over AMQP/TCP, mixed-case paths, retry, DLQ, and restart with Azurite 3.38.0. |
| .NET Testcontainers 4.17.0 | Tested locally: [private fixtures](../tests/testcontainers/README.md) with dynamic loopback ports, optional SQLite, and parallel isolation. |
| .NET 11 private reset fixture | Tested locally: [generation replacement](design/private-reset.md) on fresh loopback endpoints with SQLite (owning test fixture only). |
| [Diagnostics](telemetry.md) | Tested: [operation logs](../tests/ServiceBusLite.Conformance/OperationLogTests.cs) and [Prometheus scraping](../tests/ServiceBusLite.Conformance/PrometheusMetricsTests.cs) (opt-in, independent of OTLP). |
| Linux amd64 | Tested: executable, installed tool, non-root image, offline Chromium, packed Aspire ([release runbook](maintainers/release-runbook.md)). |
| Windows x64 | Partial: local runs pass; native screen-reader validation remains [open](maintainers/explorer-accessibility.md). |
| Linux ARM64 | Tested: [native `linux/arm64`](maintainers/arm64.md) verified across standalone executable, installed tool, non-root OCI image, headless Chromium, and packed Aspire. |
| Apple Silicon (macOS ARM64 host) | Partial (native `darwin/arm64` host only, separate from Linux containers): verified on Apple M1 Max (`osx-arm64`, Rosetta off), macOS 27.4 (`Darwin 27.4.0`), .NET SDK `11.0.101` (runtime `11.0.1`, SQLite `3.53.4` / `Microsoft.Data.Sqlite` `11.0.1`). Passed the [README quick start](../README.md#quick-start) (`Azure.Messaging.ServiceBus` `7.21.0`), `dotnet test -c Release` (`651` passed, `21` skipped, `0` failed: `ServiceBusLite.Tests` 257/0, `ServiceBusLite.Management.Tests` 11/0, `ServiceBusLite.Conformance` 369/13, `ServiceBusLite.Aspire.Hosting.Tests` 14/8), `bash tests/embedded/run.sh`, and a temporary-feed `ServiceBusLite` `0.1.0-preview.1` tool install (`arm64` Mach-O) with Explorer (`/$explorer/` and `/$explorer/api/v1`) synthetic send, peek-lock settlement (`Complete`/`DeadLetter`), and SQLite reopen. Limitations: the opt-in >5-minute session check was not run; `ServiceBusLite.UI.Tests` on `mac-arm64` Headless Chromium `161.0.8219.4` recorded `86` passed, `2` skipped, and `9` failed where Playwright tests assume Linux/Windows `Control+a`/`Control+f` (instead of `⌘A`/`⌘F`) or `ArrowDown`/`End` on closed `<select>` controls; VoiceOver validation remains [open](maintainers/explorer-accessibility.md). |
| Docker Desktop on Apple Silicon (`linux/arm64` VM) | Partial (Linux VM containers on macOS ARM64, separate from native Darwin execution): verified on the same M1 Max host (`osx-arm64`, .NET SDK `11.0.101`) with Docker Desktop `29.10.2` (`linux/arm64`, `7.0.14-linuxkit`, [architecture guard](maintainers/arm64.md) native `arm64`). Passed `tests/integration.cs -- oci` (`Docker smoke: OK` plus all 6 executable, installed tool, and `linux/arm64` OCI container × Explorer on/off checks with offline Chromium `161.0.8219.4`), `tests/integration.cs -- aspire` (Aspire `17.0.2` DCP, `ServiceBusLite.Aspire.Hosting.Tests`: `22` passed, `0` skipped, `0` failed), and `.NET` Testcontainers `4.17.0` (`ServiceBusLite.Testcontainers`: `7` passed, `0` skipped, `0` failed). Limitation: the [Azure Functions Docker probe](../tests/functions/README.md) remains `linux/amd64`-only because its pinned `mcr.microsoft.com/azure-functions/dotnet-isolated:4.1055.300-4-dotnet-isolated10.0` digest publishes no `linux/arm64` image. |

## Differences from Azure

- Single local namespace with unvalidated placeholder credentials by default
  (see [SECURITY.md](../SECURITY.md)).
- Unsupported: AMQP over WebSockets, partitioned entities, JMS, Entra ID / RBAC,
  and ARM management. See [scope](scope.md).
- `Config.json` seeds missing queues; configured topics, subscriptions, and
  rules are read-only for administration. Use SDK-created entities for
  provisioning tests.
- In-memory state is lost on shutdown; SQLite retains messages and dynamic
  topology.
- Queue Atom IDs use the loopback listener address/port; sparse descriptions
  return SDK defaults; the 1024 MiB size field is compatibility metadata only.
- [Listener and storage limits](#listener-and-storage-limits) and the
  [SQL rule subset](filters.md) still apply. Local tests do not establish full
  Azure parity; see [reference traces](maintainers/reference-traces.md).

## Local TLS and SAS validation

Opt-in `amqps` (TLS 1.2/1.3) and HMAC-SHA256 SAS policy validation are available
for the AMQP listener; opt-in [HTTPS administration](https.md) is configured
separately. See [docs/tls-and-sas.md](tls-and-sas.md) for environment
variables, policy format, fail-closed rules, and limitations.

## Sessions

Session-enabled queues and subscriptions (`RequiresSession`) support ordered
delivery per `SessionId` (verified with `Azure.Messaging.ServiceBus` 7.21.0):

- **Receivers & locks:** exclusive session locks (`SessionCannotBeLocked` on
  contention), `AcceptSessionAsync`, `AcceptNextSessionAsync`,
  `ServiceBusSessionProcessor` automatic lock renewal, expiry (`SessionLockLost`),
  and lease release on close. Non-exclusive session locking is rejected.
- **State & management:** session state get/set, session listing, and SQLite
  persistence of messages and state. Management session operations bind
  `associated-link-name` to the active owning connection and link; a closed,
  missing, or foreign owner returns `SessionLockLost`. Individual message lock
  renewal via management is rejected on session entities.
- **Deferred & peek:** deferred retrieval is scoped to the owning session lock
  (foreign sequences return `MessageNotFound`), and peek/management disposition
  require the active session lock and `SessionId`.
- **Interactions:** duplicate detection is entity-wide across sessions.
  `SessionId` is preserved through transactional sends and local forwarding
  (including dead-letter forwarding); forwarding a message without a `SessionId`
  to a session-enabled queue is rejected. Transactional settlement on session
  receivers is rejected (leaving messages locked until close). Explorer send
  does not expose `SessionId`.
- **Long-running check:** routine CI uses a deterministic clock; the >5-minute
  real-time processor test is opt-in with
  `SERVICEBUSLITE_SESSION_LONG_RUNNING=YES`.

## Transactions

Local AMQP transactions work via `TransactionScope` with
`IsolationLevel.Serializable`:

- **Supported operations:** atomic commit and rollback of sends and complete,
  abandon, defer, and dead-letter settlements across queues, topics, and
  subscriptions. Cross-entity transactions require
  `ServiceBusClientOptions.EnableCrossEntityTransactions`. Global transaction
  IDs are rejected.
- **Scoping & lifecycle:** transaction IDs belong to the declaring AMQP
  connection; closing a coordinator link rolls back its pending transactions.
  HTTP/Explorer sends and redrive, administration edits, scheduled activation,
  and `ForwardTo` backlog draining do not participate in AMQP transactions.
- **Forwarding & duplicates:** transactional sends expand local `ForwardTo`
  chains and topic fan-out during staging, including duplicate history in the
  same atomic commit or rollback. Transactional dead-letter forwarding counts
  as one staged settlement and expands at commit.

| Staging bound | Limit |
|---|---|
| Pending declared transactions per AMQP connection | 16 |
| Staged operations per transaction | 64 |
| Staged deliveries per transaction (including expanded forwarding/fan-out) | 100 |
| Staged bytes per transaction (payload, diagnostics, and settlement metadata) | 4 MiB |

Exceeding pending transactions rejects the declare with
`amqp:resource-limit-exceeded`. Exceeding per-transaction bounds rejects the
operation with `amqp:resource-limit-exceeded` (surfaced as
`ServiceBusFailureReason.QuotaExceeded`), discards staged work without consuming
duplicate history, and blocks commit (rollback still succeeds).

## Local auto-forwarding

`ForwardTo` and `ForwardDeadLetteredMessagesTo` work on queues and
subscriptions targeting local queues or topics (bare names or loopback URIs
normalised to the local entity; empty clears the setting).

- **Forwarding:** messages route atomically to the terminal local target in
  source order without staying in the source entity. Topic rules and SQL actions
  run before a copy reaches a target topic.
- **Dead-letter forwarding:** moves messages atomically while keeping
  `DeadLetterReason` and `DeadLetterErrorDescription`. If the target is missing,
  disabled, or a topic matches no subscriptions, the message stays in the source
  DLQ.
- **Backlog drain:** enabling `ForwardTo` on an existing entity drains stored
  messages in order before later sends; a rejected item and remaining backlog
  stay in the source entity.
- **Validation:** rejects missing targets, self-references, forwarding cycles
  (including dead-letter edges), cross-namespace/non-loopback URIs, subscription
  targets, and deleting an entity still referenced by another entity.
- **Limits & interactions:** scheduling on a forwarding queue is rejected.
  Explorer edits preserve existing forwarding settings without exposing separate
  fields. See [duplicate detection](duplicate-detection.md#auto-forwarding) for
  hop-by-hop duplicate checks.

## Entity suspension

Set `Status` in `Config.json`, via HTTP administration, or in Explorer
(configured topics/subscriptions remain read-only), matching
[Azure’s suspension rules](https://learn.microsoft.com/azure/service-bus-messaging/entity-suspend):

| Entity | Allowed states besides `Active` | Effect |
|---|---|---|
| Queue | `SendDisabled`, `ReceiveDisabled`, `Disabled` | Blocks sends, receives, or both. |
| Topic | `SendDisabled`, `Disabled` | Blocks new publications; existing subscriptions still drain. |
| Subscription | `ReceiveDisabled`, `Disabled` | Blocks receives; matching publications accumulate and siblings continue. |

Blocked sends and receiver attaches return `MessagingEntityDisabled`. Waiting
receives may finish empty on detach, and already-prefetched messages remain on
the client. Peek stays available; receive restrictions also block DLQ receives,
deferred retrieval, and local deletion; send restrictions also block scheduling
and cancellation. Existing schedules, TTLs, and lock expiries keep running.
SQLite persists dynamic entity status across restarts.

## Listener and storage limits

- **Session window:** an AMQP `flow` incoming window of `4294967295` is treated
  as `2147483647` to avoid session counter wrap on loopback peers; smaller
  windows and link credit are unchanged.
- **Message and frame size:** AMQP frames and encoded deliveries are capped at
  **256 KiB** each, enforced before reading frame bodies and before storing
  completed deliveries.
- **In-flight assembly:** each buffer request for assembling fragmented
  deliveries is capped at **1 MiB** (`amqp:link:message-size-exceeded`) to cover
  frame prefix, payload, and buffer growth. This is a per-request cap rather
  than an aggregate cap across concurrent deliveries; completed deliveries still
  enforce the 256 KiB limit. Assembly errors never echo payload or credentials.
- **SQL rules:** see [SQL parser limits](filters.md#sql-parser-limits).
- **SQLite errors:** lock contention returns a transient `ServiceBusy` error;
  other storage errors return a generic error without exposing database details.
  SQLite publishes acknowledge only after the transaction commits.

## Verification

Automated checks run via the [CI test workflow](../.github/workflows/test.yml)
and `dotnet test -c Release`. Opt-in comparisons against dedicated reference
targets are documented in
[differential conformance](maintainers/differential-conformance.md) and
[reference traces](maintainers/reference-traces.md). Public Microsoft emulator
references:
[overview](https://learn.microsoft.com/en-us/azure/service-bus-messaging/overview-emulator)
and
[installer repo](https://github.com/Azure/azure-service-bus-emulator-installer).
