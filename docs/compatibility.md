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
  `ServiceBusTransportType.AmqpTcp` or enable [AMQP over WebSockets](#amqp-over-websockets).
- **HTTP administration (`127.0.0.1:5300`):** separate plaintext endpoint using
  `Endpoint=sb://localhost:5300;...;UseDevelopmentEmulator=true;`. The broker is
  headless and never serves Explorer or `/$explorer/api/v1` on this listener.
- **Explorer (`127.0.0.1:5301` by default):** a separate managed host from the
  portable Explorer ZIP or started with
  `dotnet run --project src/ServiceBusLite.Explorer.Host` against a
  loopback broker running as the same OS user with
  `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true`; it serves `/$explorer/` and
  `/$explorer/api/v1` and cannot connect across a container boundary. See
  [Explorer](management-ui.md) and [browser safety](browser-safety.md).

## SDKs

**Tested** = linked scenarios passed with listed versions. **Partial** = covers
a subset or requires a workaround. **Unverified** = no passing run recorded.
**Unsupported** = excluded by the broker or client.

| Client | AMQP/TCP messaging | HTTP administration |
|---|---|---|
| [.NET 7.21.0](../tests/ServiceBusLite.Conformance/ServiceBusLite.Conformance.csproj) | Tested: [lifecycle](../tests/ServiceBusLite.Conformance/ServiceBusRoundTripTests.cs), [batches](../tests/ServiceBusLite.Conformance/BatchRoundTripTests.cs), [concurrency](../tests/ServiceBusLite.Conformance/SettlementLoadTests.cs), [recovery](../tests/ServiceBusLite.Conformance/RestartRecoveryTests.cs) | Tested: [queue CRUD](../tests/ServiceBusLite.Conformance/Administration/QueueAdministrationTests.cs), [pagination](../tests/ServiceBusLite.Conformance/Administration/QueuePaginationTests.cs), [subscriptions and rules](../tests/ServiceBusLite.Conformance/Administration/SubscriptionRuleAdministrationTests.cs) |
| [Python 7.15.0](../tests/python/requirements.txt) | Tested: [send, peek-lock, complete, abandon/redelivery, dead-letter metadata, deferred retrieval, missing queue](../tests/python/smoke_test.py) | Tested: [queue, topic, subscription and rule (SQL and correlation) CRUD, pagination and runtime properties](../tests/python/smoke_test.py). The 7.15.0 administration client hardcodes `https://` and ignores `UseDevelopmentEmulator=true`; the smoke test uses a scheme-rewriting transport against the plaintext emulator endpoint. |
| [JavaScript 7.10.0](../tests/javascript/package.json) | Tested: [send, peek-lock, complete, abandon/redelivery, dead-letter metadata, deferred retrieval](../tests/javascript/smoke.js) | Tested: [queue, topic, subscription and rule (SQL and correlation) CRUD, pagination, runtime properties and namespace lookup](../tests/javascript/smoke.js). See [JavaScript administration](#javascript-administration). |
| Java 21, `azure-messaging-servicebus` 7.19.2 | Tested: [live suite](../tests/java/README.md) (send, receive, peek, settlement, deferred retrieval, DLQ metadata, SQL routing, mapped missing-entity errors) | Partial: [opt-in HTTPS `:443` probe](../tests/java/README.md#https-administration-on-port-443) covers queue, topic, subscription, rule, namespace and runtime-property operations. Plain HTTP `:5300` is unsupported because the client hardcodes `https://{host}` and drops custom ports. |
| Go 1.27.5, `azservicebus` 1.11.0 | Tested: [loopback suite](../tests/go/suite_test.go) (send, peek, settlement, deferred retrieval, DLQ metadata, SQL routing, mapped `CodeNotFound` missing-entity errors) | Partial: [opt-in HTTPS probe](../tests/go/README.md#https-administration-on-port-443) covers queue, topic, subscription, rule, namespace and runtime-property operations over port `443` and custom HTTPS ports. Plain HTTP `:5300` is unsupported because the client always dials HTTPS and ignores `UseDevelopmentEmulator=true`. |
| Rust 1.100.1, `azure_messaging_servicebus` 0.22.0 (Git `da945e0`) | Partial: [AMQPS probe](../tests/rust/README.md) on 5671 covers body, properties, peek-lock, abandon/redelivery, complete and dead-letter inspection. Close the first connection before opening the DLQ receiver. | Unverified; uses the broker’s startup queue. |

**Java 7.19.2 notes:** the broker preserves unsigned AMQP message-ID types on
management responses, echoes settlement outcome types, and accepts both
symbol-keyed (.NET) and string-keyed (Java/Go) DLQ error-info maps. Timed sends
to a missing entity map to `MESSAGING_ENTITY_NOT_FOUND`; the receiver API still
terminates the receiver and surfaces a `RuntimeException` wrapping an
`AmqpException` with condition `NOT_FOUND`. Requesting a completed deferred
sequence with the single-message receiver call surfaces `GENERAL_ERROR`
wrapping Reactor's `NoSuchElementException` because 7.19.2 turns a 404
`com.microsoft:message-not-found` reply into an empty deferred flux. See
[tests/java/README.md](../tests/java/README.md).

**Go 1.11.0 notes:** missing entity receivers and senders surface
`*azservicebus.Error` with `Code` `azservicebus.CodeNotFound`, matching the
broker's entity-not-found CBS `put-token` 404 response. Deferred retrieval
returns `MessageStateDeferred` and can be completed through the management link;
a completed deferred sequence surfaces `CodeNotFound`.

### Synthetic managed identity

On Linux, `Azure.Identity` 1.21.0 and `Azure.Messaging.ServiceBus` 7.21.0
passed the [isolated AMQPS probe](managed-identity.md) with system-assigned
`ManagedIdentityCredential` and a restricted `DefaultAzureCredential`, locally
and in Docker. Coverage includes send, receive, settlement, redelivery, peek
and rejection of an invalid header and bearer. Other SDKs are unverified.

### JavaScript administration

`@azure/service-bus` 7.10.0 administration is verified in
[tests/javascript/smoke.js](../tests/javascript/smoke.js): namespace lookup,
queue/topic/subscription/rule CRUD and pagination, runtime properties for all
entity types, SQL and correlation rules, and deletion. Atom entries include
loopback `<id>` URLs, published/updated/author/self-link metadata, explicit
default description fields, and runtime count details in the prefixed namespace
expected by the SDK.

### .NET administration

The conformance suite calls all 31 distinct async operation names on
`ServiceBusAdministrationClient` 7.21.0, counting overloads once. It covers
create, get, update, delete, list and existence checks for queues, topics,
subscriptions and rules, plus namespace lookup and single/list runtime
properties for queues, topics and subscriptions.

[Runtime tests](../tests/ServiceBusLite.Conformance/Administration/AdministrationRuntimeTests.cs)
check non-empty entities. Queue and subscription counts reflect committed
state when read. Active counts include locked and deferred messages.
Scheduled and dead-lettered messages contribute to the total. Topic counts
include subscriptions and scheduled publications. Reading counters does
not trigger expiration or delivery.

`GetNamespacePropertiesAsync` returns the configured namespace name
(`local` by default) plus compatibility metadata (`Messaging` type, `Standard`
SKU, one unit, current timestamps and an empty alias). Entity responses include
Atom IDs and per-entity runtime metadata; timestamps reflect broker activity or
current time rather than original provisioning history, and `SizeInBytes` and
transfer counts are zero-valued compatibility metadata. Atom `DELETE` returns
HTTP 200 with an empty body for SDK compatibility. Calling each operation does
not establish parity for every property, overload or error response.

### HTTPS administration

With broker [HTTPS administration enabled](https.md), .NET 7.21.0 passed
[queue CRUD and listing](../tests/ServiceBusLite.Conformance/HttpsAdministrationTests.cs)
and the MassTransit 8.5.13 topology scenario passed with a trusted temporary
certificate. Java 7.19.2 and Go `azservicebus` 1.11.0 also pass queue, topic,
subscription, rule, namespace and runtime-property administration over HTTPS on
port `443` with a temporary CA; the probes are
[`tests/java/run-https-admin.sh`](../tests/java/run-https-admin.sh) and
[`tests/go/run-https-admin.sh`](../tests/go/run-https-admin.sh). Java requires
the default HTTPS port `443`, while Go also accepts custom HTTPS ports (the Go
smoke suite uses an unprivileged port). Plain HTTP `:5300` administration
remains unsupported for Java and Go. Python administration over HTTPS remains
unverified. Explorer has its own HTTPS switch on port `5301`.

## Frameworks and packaging

| Integration | Evidence and limits |
|---|---|
| .NET 11 embedded testing | [Isolated hosts, manual time and SQLite restart](../tests/ServiceBusLite.Conformance/EmbeddedHostTests.cs) use the same broker host source as the native executable. Run `bash tests/embedded/run.sh` to exercise the [quick start](testing.md) against a locally packed library. |
| Aspire 17.0.2, .NET 11 AppHost | Tested: [orders sample](../samples/Aspire/README.md), dynamic ports, health, live Atom entity counts/commands, isolated headless container and `.NET` tool resources (with instance-scoped companion Explorer on `AddServiceBusLiteTool`), plus source-only [`RunAsServiceBusLite`](../src/ServiceBusLite.Aspire.Hosting.Azure/README.md) and [in-process AppHost](../src/ServiceBusLite.Aspire.Hosting.InProcess/README.md) projects (`<ProjectReference>`). Host Explorer cannot cross a container boundary; see [Aspire hosting](aspire.md). |
| MassTransit.Azure.ServiceBus.Core 8.5.13 | Partial: [topology probe](../tests/masstransit/README.md) covers provisioning, forwarding, fault routing, SQL routing, request/response, retry, and SQLite restart. Requires local-only overrides (separate AMQP/HTTP clients, non-`/` separator, stable queue name). The `AutoDeleteOnIdle = TimeSpan.MaxValue` override is no longer required for acceptance because finite `AutoDeleteOnIdle` (>= 5 minutes) is now supported and enforced on queues, topics, and subscriptions. |
| Azure Functions 4.1055.300.4, isolated Worker 2.52.0, SB ext 5.24.0 | Tested locally: [Docker bridge probe](functions.md) over AMQP/TCP, mixed-case paths, retry, DLQ, and restart with Azurite 3.38.0. |
| .NET Testcontainers 4.17.0 | Tested locally: [private fixtures](../tests/testcontainers/README.md) with dynamic loopback ports, optional SQLite, and parallel isolation. |
| .NET 11 private reset fixture | Tested locally: [generation replacement](design/private-reset.md) on fresh loopback endpoints with SQLite (owning test fixture only). |
| [Diagnostics](telemetry.md) | Tested: [operation logs](../tests/ServiceBusLite.Conformance/OperationLogTests.cs) and [Prometheus scraping](../tests/ServiceBusLite.Conformance/PrometheusMetricsTests.cs) (opt-in, independent of OTLP). |
| Linux x64 / ARM64 | [Native broker tarballs](native-binaries.md) include `libe_sqlite3.so`. The [published image](docker.md) uses the same broker and SQLite binaries for `linux/amd64` and `linux/arm64` and runs as non-root UID 1654. |
| Windows x64 / ARM64 | [Native broker ZIPs](native-binaries.md) include `e_sqlite3.dll`. Container images are Linux only. See [Explorer accessibility checks](maintainers/explorer-accessibility.md). |
| Apple Silicon (macOS ARM64 host) | [Native broker tarball](native-binaries.md) includes `libe_sqlite3.dylib`; the [.NET tool](dotnet-tool.md) and separate [Explorer host](management-ui.md) also run. Intel macOS has no native archive. Container images require a Linux VM. See [VoiceOver checks](maintainers/explorer-accessibility.md). |
| Docker Desktop on Apple Silicon (`linux/arm64` VM) | Partial: targets the Linux `arm64` image, separate from native macOS execution. Explorer on the host cannot connect to a containerised broker across the private local channel boundary. The [Azure Functions Docker probe](../tests/functions/README.md) remains `linux/amd64`-only because its pinned Functions image publishes no `linux/arm64` image. |

## AMQP over WebSockets

Set `SERVICEBUSLITE_AMQP_WEBSOCKETS_ENABLED=true` on the broker to enable
`/$servicebus/websocket` on the administration listener (default port `5300`).
The default is off. The TCP listener remains available. Use `ws://` for a
plaintext listener or `wss://` with [HTTPS](https.md). SDKs that always use
WSS need a trusted local certificate even when using development credentials.
If AMQP TLS is configured, the broker requires `SERVICEBUSLITE_ADMIN_HTTPS_PEM`
for WebSockets too.

The upgrade accepts `amqp` and `AMQPWSB10`, with or without a trailing slash
on the endpoint. Binary traffic passes through the broker's
normal SASL and CBS negotiation, connection limits and 256 KiB message limit.
The HTTP administration API remains unauthenticated. Keep it on loopback
and use synthetic data. This endpoint is for SDK processes; browser requests
with Fetch Metadata or a foreign Origin are rejected.

For .NET, use the emulator connection string above with these options for
the default plaintext administration listener:

```csharp
var options = new ServiceBusClientOptions
{
    TransportType = ServiceBusTransportType.AmqpWebSockets,
    CustomEndpointAddress = new Uri("ws://127.0.0.1:5300")
};
await using var client = new ServiceBusClient(connectionString, options);
```

For WSS, omit `UseDevelopmentEmulator=true` in .NET and change the custom
endpoint to `wss://127.0.0.1:5300`. Trust the local certificate in the SDK
process. The [live .NET probe](../tests/websockets/Program.cs) exercises
abandon, redelivery and completion. The [JavaScript probe](../tests/javascript/websocket-smoke.js)
uses `webSocketOptions` and a local CA with an explicit endpoint port.
In [Python](../tests/python/websocket_smoke_test.py), set
`TransportType.AmqpOverWebsocket`, `custom_endpoint_address` and
`connection_verify` to use a custom port and local CA. The [Java live suite](../tests/java/run-https-admin.sh)
uses `AmqpTransportType.AMQP_WEB_SOCKETS` on HTTPS port 443 with a test
truststore when `SERVICEBUSLITE_AMQP_WEBSOCKETS_ENABLED=true` is exported.

## Differences from Azure

- Single local namespace with unvalidated placeholder credentials by default
  (see [SECURITY.md](../SECURITY.md)).
- Unsupported: partitioned entities (no partitioning is
  simulated), JMS, Entra ID / RBAC, and ARM management. See [scope](scope.md).
- Partitioning compatibility metadata: queue and topic descriptions accept and
  round-trip immutable `EnablePartitioning` (including `Config.json` and SQLite
  persistence; changing it after creation returns HTTP `400`). Messages
  preserve `PartitionKey` and `ViaPartitionKey` across sends, receives, peeks,
  forwarding, and transactions. `PartitionKey` is limited to 128 characters and
  must match `SessionId` when both are set on partitioned or session-enabled
  entities (mismatch is rejected with `amqp:invalid-field`; local management
  sends return `InvalidRequest`).
  Partitioned queues, topics, and startup `Config.json` entries log a concise
  warning that partitioning is not simulated.
- Packaging: the headless broker uses Native AOT on Windows, Linux and macOS and `Microsoft.Azure.Amqp`;
  the broker and `.NET` tool ship no AMQPNetLite dependency. Explorer is a
  separate managed process shipped in the portable ZIP and optional bundled
  Explorer image, not part of the default broker image or `.NET` tool.
- `Config.json` seeds missing queues and configured topics, subscriptions, and
  rules. By default configured topics, subscriptions, and rules remain read-only
  for Atom/HTTP administration and Explorer (and are exempt from
  `AutoDeleteOnIdle` deletion); queues seeded from the file remain editable.
  Set `SERVICEBUSLITE_CONFIG_EDITABLE=true` (or
  `ServiceBusLiteOptions.AllowConfigurationEdits = true`) to make configured
  topics, subscriptions, and rules editable as well. Runtime edits/deletes then
  record divergence in the SQLite `config_diverged` table; on restart and later
  reloads, SQLite divergence takes precedence over `Config.json`, while
  unedited entities continue to follow the file.
- Set `SERVICEBUSLITE_CONFIG_WATCH=true` to watch the parent directory of
  `SERVICEBUSLITE_CONFIG_PATH` (including editor atomic-rename saves) and apply
  valid changes after a short debounce. Reload validates JSON, SQL filters and
  actions, names, and combined forwarding cycles before mutating anything; an
  invalid file logs a warning and leaves the running topology untouched. Valid
  reloads add entities, update changed properties/rules in place (preserving
  queued messages, sequence numbers, sessions, and links), remove rules
  immediately, and remove empty unreferenced configured queues, topics, or
  subscriptions. Non-empty entities, entities with active links, or entities
  referenced by `ForwardTo` / `ForwardDeadLetteredMessagesTo` are retained and
  logged instead of being destructively deleted. Reload logs never contain
  message payloads or credentials.
- `AutoDeleteOnIdle` is enforced on dynamic queues, topics, and subscriptions
  with Azure's 5-minute minimum window (`TimeSpan.MaxValue` /
  `P10675199DT2H48M5.4775807S` disables auto-deletion; near-maximum millisecond-
  rounded values such as Java's `P10675199DT2H48M5.477S` are also treated as
  disabled; shorter durations return HTTP `400`). Idle timers reset on sends, receives, peeks, settlements,
  attached links, management requests, and individual entity administration
  calls (list feeds do not reset idle time). Activity on a subscription keeps
  its parent topic alive. Entities with attached links or inbound `ForwardTo` /
  `ForwardDeadLetteredMessagesTo` references are not deleted. Both
  `AutoDeleteOnIdle` and `last_activity_at` persist in SQLite across restarts.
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
  to a session-enabled queue is rejected. Transactional `complete`, `abandon`,
  `defer`, and `dead-letter` (including dead-letter forwarding) are supported on
  session receivers and validated against the active session lock at both
  staging and commit time; if the session lock expires or is lost before commit,
  the commit fails and staged work is rolled back, while an explicit rollback
  leaves messages locked by the active session until settled or the session
  expires or closes. Explorer sends and the local management API expose
  `SessionId` and `ReplyToSessionId` (including composer fields, templates,
  batch substitution, and topic routing preview).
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
  A normal send with `ScheduledEnqueueTime` at or before the broker's current
  time forwards immediately. Its TTL starts when the broker accepts the message.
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
- **SQLite errors:** a second broker is refused at startup because the broker
  holds an exclusive file lock on the configured metadata path; lock contention
  that reaches SQLite returns a transient `ServiceBusy` error, and other storage
  errors return a generic error without exposing database details. SQLite
  publishes acknowledge only after the transaction commits.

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
