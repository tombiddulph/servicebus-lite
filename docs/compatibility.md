# SDK compatibility

To move an existing Microsoft emulator setup to this broker, see the
[migration and troubleshooting guide](migration.md).

## Target contract

Clients connect with a connection string in the documented local emulator form, for example:

```
Endpoint=sb://localhost;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
```

By default the messaging endpoint uses AMQP 1.0 over plain TCP (port 5672), and the local listener accepts the SDK's SAS/CBS handshake with placeholder credentials without validating them. [Optional local TLS and SAS policy validation](#local-tls-and-sas-validation) is available when you explicitly configure synthetic policies and a PEM certificate; the default remains unchanged.

Use the .NET SDK's default transport, `ServiceBusTransportType.AmqpTcp`. The AMQP listener does not accept WebSocket upgrades; with `AmqpWebSockets`, the first messaging call in `Azure.Messaging.ServiceBus` 7.21.0 fails with a `WebSocketException`.

For entity administration use a separate [HTTP endpoint](https://learn.microsoft.com/azure/service-bus-messaging/test-locally-with-service-bus-emulator) with the administration client:

```
Endpoint=sb://localhost:5300;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
```

The goal is that unmodified official SDK code runs against `servicebus-lite` without special-casing. The table distinguishes target capabilities from package versions and scenarios verified below.

## SDKs

**Tested** means the linked scenarios passed with the listed versions. **Partial**
means the check covers a subset or requires a workaround. **Unverified** means
there is no recorded passing run. **Unsupported** means the broker excludes that
operation. The two columns use the separate plaintext endpoints above.

| Client | AMQP/TCP messaging | HTTP administration |
|---|---|---|
| [.NET 7.21.0](../tests/ServiceBusLite.Conformance/ServiceBusLite.Conformance.csproj) | Tested: [lifecycle](../tests/ServiceBusLite.Conformance/ServiceBusRoundTripTests.cs), [batches](../tests/ServiceBusLite.Conformance/BatchRoundTripTests.cs), [concurrency](../tests/ServiceBusLite.Conformance/SettlementLoadTests.cs), [recovery](../tests/ServiceBusLite.Conformance/RestartRecoveryTests.cs) | Tested: [queue CRUD](../tests/ServiceBusLite.Conformance/Administration/QueueAdministrationTests.cs), [listing boundaries](../tests/ServiceBusLite.Conformance/Administration/QueuePaginationTests.cs), [subscriptions and rules](../tests/ServiceBusLite.Conformance/Administration/SubscriptionRuleAdministrationTests.cs) |
| [Python 7.15.0](../tests/python/requirements.txt) | Partial: [send, peek-lock, complete, missing queue](../tests/python/smoke_test.py) | Unverified SDK. The smoke uses Python `urllib` for queue creation and deletion. |
| [JavaScript 7.10.0](../tests/javascript/package.json) | Partial: [send, peek-lock, complete](../tests/javascript/smoke.js) | Partial: [queue CRUD and pagination](../tests/javascript/smoke.js); topic and rule administration unverified. |
| Java 21, `azure-messaging-servicebus` 7.19.2 | Tested: [live suite](../tests/java/README.md) covers send, receive, peek, settlement, DLQ metadata and routing. | Unsupported with this client: requires HTTPS and drops the custom port. |
| Go 1.27.5, `azservicebus` 1.11.0 | Partial: [loopback suite #203](https://github.com/tombiddulph/servicebus-lite/pull/203) covers settlement, DLQ metadata and SQL routing. Missing entities return raw AMQP errors. | Unsupported with this client: requires HTTPS. |

### Frameworks and packaging

| Integration | Evidence and limits |
|---|---|
| Aspire 17.0.2, .NET 11 AppHost | Tested: [orders sample](../samples/Aspire/README.md), dynamic ports, health and isolated local resources. The [Azure adapter](aspire-azure.md) is a prototype. |
| MassTransit.Azure.ServiceBus.Core 8.5.13 | Partial: [topology probe](../tests/masstransit/README.md) covers provisioning, forwarding, fault routing, SQL routing, request/response, retry and SQLite restart. Use separate AMQP and HTTP clients, `_` as namespace separator, stable bus naming and `AutoDeleteOnIdle = TimeSpan.MaxValue`. |
| Azure Functions 4.1055.300.4, isolated Worker 2.52.0, Service Bus extension 5.24.0 | Tested locally: [Docker bridge probe](functions.md), AMQP/TCP via `messaging`, mixed-case paths, retry, DLQ and host restart with Azurite 3.38.0. |
| .NET Testcontainers 4.17.0 | Tested locally: [private fixtures](../tests/testcontainers/README.md), dynamic loopback ports, optional SQLite, parallel isolation and cleanup. |
| .NET 11 private reset fixture | Tested locally: [generation replacement](private-reset.md) on fresh loopback endpoints with SQLite. Only available to the owning test fixture. |
| [Diagnostics](telemetry.md) | Tested: [redacted JSON operation logs](../tests/ServiceBusLite.Conformance/OperationLogTests.cs) and [Prometheus scraping](../tests/ServiceBusLite.Conformance/PrometheusMetricsTests.cs). Both are disabled by default and work independently of OTLP. |
| Linux amd64 | Tested: [executable, installed tool, non-root image, offline Chromium and packed Aspire checks](https://github.com/tombiddulph/servicebus-lite/actions/runs/50997777204). Reproduce with the [integration commands](release.md#reproduce-and-review). |
| Windows x64 | Partial: [local results](release.md). Native screen reader validation remains [open](explorer-accessibility.md). |
| Linux ARM64 and Apple Silicon | Unverified until [native execution #187](https://github.com/tombiddulph/servicebus-lite/issues/187). A multi-architecture base image alone establishes no host support. |

### Differences from Azure

One local namespace accepts placeholder credentials. Use only isolated networks
and synthetic data. AMQP WebSockets, partitioned entities and Entra authentication
are unsupported. Configured queues seed missing entries; configured topics and
their children are read-only. Use SDK-created topology for provisioning tests.
In-memory state disappears on shutdown; [SQLite](../README.md) retains messages
and dynamic topology. Capacity depends on resources. [Protocol limits](#listener-and-storage-limits)
and the [SQL subset](filters.md) still apply. See [scope](scope.md) for advanced
features and [reference traces](reference-traces.md) for the separate emulator
comparison. Local regression tests do not establish Azure parity.

### Reviewing version changes

For each SDK, runtime or packaging update, compare pins in the linked manifests,
run the [Test workflow](../.github/workflows/test.yml) and repeat the affected
[integration lanes](../.github/workflows/integration.yml). Record the commit,
toolchain, platform, storage mode, transport, pass/skip counts and run link.
Review messaging and administration separately. Mark untested combinations
unverified, link failures to an issue and update this table before using it in
release notes. The [release checklist](release.md) tracks separate artifact decisions.

## Platforms

Recorded local coverage includes Linux amd64 for standalone, installed-tool and container checks, plus prior Windows x64 local coverage (see [release.md](release.md)). The base images include `linux/arm64`, but native ARM64 remains unverified in [#187](https://github.com/tombiddulph/servicebus-lite/issues/187); see [native ARM64 verification](arm64.md) for the architecture guard, manual checklist and current limits. Emulated or cross-architecture runs are refused and do not establish support. Multi-architecture publishing remains subject to [#147](https://github.com/tombiddulph/servicebus-lite/issues/147).

## Public reference

Official emulator overview and documented limitations:
<https://learn.microsoft.com/en-us/azure/service-bus-messaging/overview-emulator>

Public emulator installer repository (config format and connection strings):
<https://github.com/Azure/azure-service-bus-emulator-installer>

## Executable checks

The separate [Functions isolated Docker probe](functions.md) exercises the
Functions host and broker on a local bridge with a network alias.

Run `dotnet test -c Release` from the repository root with the .NET 11 SDK. Tests start isolated loopback servers; no Azure account or emulator container is required. CI runs Python and JavaScript smoke tests in parallel jobs alongside .NET, plus an independent Java live suite job. Each job packs and installs the .NET tool locally, starts its own broker, waits for `/health` readiness, and stops the broker afterward. A failure in one SDK job does not cancel the other. The Java job pins Temurin 21.0.13 and uses a SHA-512 verified Maven 3.9.11 wrapper (`tests/java/mvnw`); `tests/java/run-live.sh` starts a fresh broker on ports 15673/15303, polls `/health`, runs the suite, and cleans up the broker and temporary files on exit. The suite blocks and records any non-loopback socket connect, including an explicit SDK attempt to an external address.

| Package | Tested scenario |
|---|---|
| `Azure.Messaging.ServiceBus` 7.21.0 | HTTP queue metadata create/get/list/update/delete, missing/duplicate errors and SQLite metadata reopen. Configured and dynamic queue enumeration at 0, 1, 99, 100, 101, 200 and 201 items; empty and full pages of topics, subscriptions and rules. |
| `Azure.Messaging.ServiceBus` 7.21.0 | AMQP send, peek-lock receive, complete and empty receive. Create via HTTP, use via AMQP, delete and verify subsequent sends fail. |
| `Azure.Messaging.ServiceBus` 7.21.0 | Reuse the same sender and receiver after an idle period, close both and open replacements on the same client, and verify WebSocket connection failure. |
| `Azure.Messaging.ServiceBus` 7.21.0 | AMQP batch send, abandon/redelivery, receive-and-delete, and dead-letter receive. Publish to a configured topic and receive from default and SQL-filtered subscriptions, with SQL actions isolated to the matching subscription. |
| `Azure.Messaging.ServiceBus` 7.21.0 | Queue peek of active messages, scheduling via send and the management API, scheduled message cancellation, and message lock renewal. |
| `Azure.Messaging.ServiceBus` 7.21.0 | Configured topic scheduling via send and the management API, cancellation, and fan-out after a SQLite restart. |
| `Azure.Messaging.ServiceBus` 7.21.0 | Topic, subscription, and rule administration over HTTP, immediate AMQP routing after edits, and SQLite restart recovery of SDK-created topology and pending schedules. |
| `Azure.Messaging.ServiceBus` 7.21.0 | Defer and retrieve queue messages by sequence number. Batch retrieval is atomic in peek-lock and receive-and-delete; a missing sequence leaves the other messages deferred. |
| `Azure.Messaging.ServiceBus` 7.21.0 | Typed errors for missing entities and deferred messages, lost locks, oversized messages, busy storage, and invalid dead-letter settlement. A failed SQLite commit leaves no partial topic fan-out and can be retried. |
| `Azure.Messaging.ServiceBus` 7.21.0 | Tagged differential scenarios against isolated in-memory and SQLite local brokers: lock expiry and renewal, deferred retrieval, DLQ settlement, TTL, schedule cancellation, routing, subscription updates and typed errors. Opt-in dedicated reference targets are separate and never run in normal CI; see [differential conformance](differential-conformance.md). |
| `Azure.Messaging.ServiceBus` 7.21.0 | Queue and subscription auto-forwarding (`ForwardTo` and `ForwardDeadLetteredMessagesTo`) between local queues and topics, including ordered batches, action-modified copies, chains, SQLite restart, duplicate-enabled source/intermediate/destination checks, mixed topic routes, bounded transactional forwarding expansion, atomic rollback/success of copies and duplicate history, and validation of cycles, missing targets and cross-namespace addresses. |
| `Azure.Messaging.ServiceBus` 7.21.0 | Opt-in reference smoke: send an SDK batch, abandon and redeliver one tagged message, then complete the tagged messages on an explicitly authorized empty dedicated queue. |
| `Azure.Messaging.ServiceBus` 7.21.0 | Local `TransactionScope` transactions with `IsolationLevel.Serializable`: commit and rollback of send, complete, abandon, defer and dead-letter, topic fan-out, cross-entity send/complete, forwarding chains and topic targets with duplicate checks, transactional dead-letter forwarding, and rollback after settlement or forced SQLite commit failure. |
| `azure-servicebus` 7.15.0 | Live smoke: send, peek-lock receive, complete and empty receive on `orders`; create an HTTP-admin queue, use it over AMQP with different casing, delete it, and verify the SDK reports the missing entity. |
| `@azure/service-bus` 7.10.0 | Live smoke: send, peek-lock receive, complete and empty receive on `orders`. Queue administration over HTTP: create, get, list across one-item pages, update, read back and delete. |
| `MassTransit.Azure.ServiceBus.Core` 8.5.13 (Apache-2.0) | Live probe: official SDK `ForwardTo` forwarding for a topic subscription and queue; MassTransit default queue consume topology with `ForwardTo` and `AutoDeleteOnIdle = MaxValue`, separate AMQP/HTTP clients, queue/topic/subscription/SQL-rule provisioning, queue send/consume, filtered publish/consume, request/response, retries, fault/error routing to `_error`, and unchanged topology across bus and SQLite broker restarts. The blockers probe reproduces default host administration port failure, slash topic 404, and finite subscription `AutoDeleteOnIdle` 400. Requires local-only overrides; see [tests/masstransit/README.md](../tests/masstransit/README.md). |
| `azure-messaging-servicebus` 7.19.2 | Live suite over plain AMQP TCP with `UseDevelopmentEmulator=true`: send with properties, management peek without locking or consuming, peek-lock receive, complete and empty-receive timeout; abandon/redelivery and dead-letter move with matching disposition acknowledgements and preserved custom reason/description; routed topic default plus SQL-filtered subscription with SQL action isolation; WebSocket transport rejection; timed missing-entity failures; and loopback-only network guard. Official `ServiceBusAdministrationClient` is present but hardcodes `https://{host}` and drops the emulator HTTP port, so administration is recorded as unsupported. |

### Java SDK limitations (7.19.2)

The broker preserves unsigned AMQP message-id types on management responses, echoes the requested
settlement outcome type for settlement acknowledgements, and accepts both symbol-keyed (.NET) and
string-keyed (Java/Go) dead-letter reason/description error-info maps. The live Java suite still
exercises and records these remaining interoperability gaps separately from verified messaging
support; see [`tests/java/README.md`](../tests/java/README.md) for the copyable quick-start,
versions, and test links.

| Area | Observed behaviour |
| --- | --- |
| Missing entity | Timed send raises `ServiceBusException` with reason `GENERAL_ERROR` and a cause containing `status-code: NOT_FOUND` / `No processor was found`; timed receive raises a terminated-receiver `RuntimeException` wrapping the same AMQP cause. Java 7.19.2 does not surface `MESSAGING_ENTITY_NOT_FOUND` for this link-detach text. |
| Administration | The official Java `ServiceBusAdministrationClient` exists in 7.19.2 but always targets `https://{host}` and drops the port from the emulator connection string, so it cannot reach the local HTTP administration endpoint. Raw HTTP administration is used only to prepare disposable test entities; administration support for this broker remains verified through the other SDK suites. |

Queue Atom IDs use the listener's loopback address and port for identity. Continue
using the configured administration endpoint for requests from containers.
Sparse descriptions include SDK defaults in responses. The 1024 MiB size field
is compatibility metadata; the broker does not enforce a queue size quota.

### Transactions

Local AMQP transactions are supported through `System.Transactions.TransactionScope` with
`IsolationLevel.Serializable`, using the coordinator link emitted by the official SDK. Sends
and settlements are staged until discharge: commit applies every staged send and settlement in
one transaction, while rollback discards all of them with no partial effect. Complete, abandon,
defer and dead-letter settlements are supported across queues, topics and subscriptions, and
cross-entity transactions work when `ServiceBusClientOptions.EnableCrossEntityTransactions` is
enabled. Transaction IDs are scoped to the declaring AMQP connection; another connection cannot
reuse or discharge them. Duplicate-detection probes are staged with transactional sends and are
rolled back on rollback or commit failure in both stores. Transactional sends through `ForwardTo`
queues, topics and subscription chains expand local forwarding while staging and include source,
intermediate and destination queues, tables and duplicate histories in the same atomic commit or
rollback. Transactional dead-letter settlements with `ForwardDeadLetteredMessagesTo` also restore
destination state on rollback or failure. Global transaction identifiers are rejected.

Transactions cover AMQP sends and settlements staged on the coordinator connection. HTTP/Explorer
sends and redrive, administration changes, scheduled activation, and backlog moved when enabling
forwarding are not transaction participants. Transactional dead-letter forwarding is applied at
commit and counts as one staged settlement rather than pre-expanding destination fan-out. Internal
forwarding and dead-letter moves outside transactions still check destination duplicate detection.

The AMQPNetLite listener implements the coordinator and transactional states using its public
listener APIs and public `Amqp.Transactions` wire types; it does not patch or rely on internal
library members. Closing a coordinator link rolls back its pending transactions.

Transaction staging is bounded per connection and per transaction:

| Bound | Limit |
| --- | --- |
| Pending declared transactions per AMQP connection | 16 |
| Staged operations per transaction | 64 |
| Staged deliveries per transaction | 100 |
| Staged bytes per transaction | 4 MiB |

Each transactional send transfer or settlement counts as one staged operation. Each prepared
queue message, scheduled envelope, topic marker or copy, forwarded subscription copy, and each
settlement counts as one staged delivery. Forwarding chains and topic fan-out are expanded during
staging before the transfer is accepted, so every expanded destination copy counts toward the
staged delivery and byte limits. Staged bytes include encoded payload and captured diagnostic
bytes for every staged delivery, plus staged settlement lock-token and reason/description
metadata bytes.

Exceeding the pending-transaction bound rejects the declare with
`amqp:resource-limit-exceeded` without creating a transaction. Exceeding a per-transaction bound
rejects that transfer or settlement with `amqp:resource-limit-exceeded`, discards the
transaction's staged work, and prevents commit; rolling back that transaction still succeeds.
No part of the over-limit operation or earlier staged work is committed, and source or destination
duplicate-detection history is not consumed. The SDK surfaces quota failures as
`ServiceBusFailureReason.QuotaExceeded`.

### Local TLS and SAS validation

TLS and SAS policy validation are opt-in and apply to the AMQP listener only. The default plaintext listener and unvalidated development credentials remain unchanged when none of the variables below are set. Enable them together for authenticated local AMQP transport:

- `SERVICEBUSLITE_TLS_CERT_PATH`: PEM certificate file. The listener switches from `amqp` to `amqps` and rejects plaintext connections. TLS 1.2 and 1.3 are enabled.
- `SERVICEBUSLITE_TLS_KEY_PATH`: PEM private key file when the key is not in the certificate file. The key may also be stored in the same PEM file as the certificate.
- `SERVICEBUSLITE_TLS_KEY_PASSWORD`: optional password for an encrypted PEM private key.
- `SERVICEBUSLITE_SAS_POLICIES_PATH`: JSON file defining local SAS policies. SAS validation requires the TLS certificate variables and `SERVICEBUSLITE_SAS_NAMESPACE_HOST`; setting only this variable fails startup.
- `SERVICEBUSLITE_SAS_NAMESPACE_HOST`: explicit expected local namespace hostname (for example `127.0.0.1`, `localhost` or the container service alias), without a scheme, port or path. Both the token resource host and the CBS audience host must match it case-insensitively. Missing, malformed or mismatched configuration fails closed.

Relative file paths resolve from the process working directory. Startup fails closed if a TLS variable is incomplete, the certificate or key cannot be loaded, the certificate has no private key or is not currently valid, the policy file is missing or malformed, or no policies are defined. Invalid or incomplete configuration never falls back to a plaintext or unauthenticated listener. Error messages name the variables and JSON paths without echoing keys, tokens or passwords.

The policy file has a strict shape (unknown properties, duplicate names and empty values are rejected):

```json
{
  "Policies": [
    {
      "Name": "local-synthetic-policy",
      "Key": "<synthetic-shared-access-key>",
      "Rights": ["Manage", "Send", "Listen"]
    }
  ]
}
```

`Key` is the `SharedAccessKey` string; signatures use HMAC-SHA256 over the URL-encoded resource, a newline and the Unix expiry, matching the official SDK. Use only isolated synthetic credentials and restrict file permissions. `Rights` may be a string such as `"Send,Listen"` or an array of `Send`, `Listen` and `Manage`; no right implies another.

SAS validation checks CBS `put-token` requests of type `servicebus.windows.net:sastoken`: the policy name must exist, the signature must match, the token must not be expired, the audience host must match the token resource host and the configured `SERVICEBUSLITE_SAS_NAMESPACE_HOST`, and the token resource path must cover the requested entity.

- `Send` authorizes sends, scheduling and cancellation.
- `Listen` authorizes receives, peek, deferred receive, lock renewal and settlement. It also permits session enumeration, session lock renewal and reading or writing session state. Renewal and state operations require the owning session link.
- `Manage` authorizes other AMQP management operations.

Invalid tokens receive a CBS `401 Unauthorized` response, which the .NET SDK surfaces as `UnauthorizedAccessException`. Connections with no token fail closed for send, receive and management operations. Expiry is checked again at operation time without a clock-skew allowance, so keep client and broker clocks aligned.

With the official .NET SDK, omit `UseDevelopmentEmulator=true` because that flag disables TLS. Use the normal `sb://` connection string with `SharedAccessKeyName` and `SharedAccessKey` and a hostname matching `SERVICEBUSLITE_SAS_NAMESPACE_HOST`, set `ServiceBusClientOptions.CustomEndpointAddress` to `amqps://127.0.0.1:<port>` when the port is not 5671, and trust the configured certificate with `CertificateValidationCallback` or a local trust store. For example:

```csharp
var options = new ServiceBusClientOptions
{
    CustomEndpointAddress = new Uri("amqps://127.0.0.1:5672"),
    CertificateValidationCallback = (_, certificate, _, _) =>
        certificate?.GetCertHashString(HashAlgorithmName.SHA256) == "<local-certificate-sha256>"
};
var client = new ServiceBusClient(
    "Endpoint=sb://127.0.0.1;SharedAccessKeyName=local-synthetic-policy;SharedAccessKey=<synthetic-key>;",
    options);
```

Limitations:

- Only AMQP is secured. HTTP administration and Explorer remain plaintext and unauthenticated; keep them on loopback and do not treat TLS/SAS as protecting administrative endpoints.
- Only Service Bus HMAC-SHA256 SAS tokens and local static policies are supported. Microsoft Entra ID, JWT tokens, RBAC, entity-level administration UI, policy rotation/reload, mTLS and client-certificate authentication are not implemented. Restart to change policies.
- Authorization is enforced when send, receive and management operations execute; an AMQP link may finish attaching before its first operation is rejected. A denied receiver gets no message, while the SDK may observe a closed link and return an empty receive before the next operation reports the authorization error.
- Certificates must be PEM and valid at startup; certificate hostname/trust validation is the client's responsibility. Policy keys are held in the process environment/file as plaintext, so use synthetic credentials only.
- This is a local development facility, not a production authentication or multi-tenant boundary.

### Entity suspension

Set `Status` in `Config.json` entity properties, use the SDK administration
client, or edit an entity in Explorer. Configured topics and their subscriptions
remain read-only. [Azure's suspension rules](https://learn.microsoft.com/azure/service-bus-messaging/entity-suspend)
define which operations each state disables:

| Entity | Allowed states besides `Active` | Effect |
|---|---|---|
| Queue | `SendDisabled`, `ReceiveDisabled`, `Disabled` | Block sends, receives, or both respectively. |
| Topic | `SendDisabled`, `Disabled` | Block new publications. Existing subscriptions can still drain. |
| Subscription | `ReceiveDisabled`, `Disabled` | Block receives. Matching publications still accumulate, and siblings keep working. |

Local behaviour: blocked SDK sends and receiver attaches return
`MessagingEntityDisabled`. A receive already waiting as the link detaches may
finish empty. Messages already prefetched are on the client. Complete or renew
existing locks before requesting another delivery. Peek and inspection remain
available. Receive restrictions include the DLQ, deferred retrieval and local
removal. Send restrictions include scheduling and cancellation. Earlier schedules,
TTL and lock expiry continue to run. Set `Active` to resume without replacing the
entity. SQLite retains the status of dynamic entities across restarts.
The [Explorer browser test](../tests/ServiceBusLite.UI.Tests/EntitySettingsTests.cs)
suspends a populated queue, checks the SDK error, resumes receives and settles
the original message. Run `dotnet test tests/ServiceBusLite.UI.Tests -c Release
--filter FullyQualifiedName~Suspend_and_resume` after [Chromium setup](../tests/ServiceBusLite.UI.Tests/README.md).

### MassTransit local-only overrides

The `masstransit` integration lane starts a fresh broker on loopback ports 15671
(AMQP) and 15301 (HTTP administration). `MassTransit.Azure.ServiceBus.Core`
8.5.13 remains best effort with local-only overrides: separate `ServiceBusClient`
and `ServiceBusAdministrationClient` instances because `Host(connectionString)`
sends administration HTTP to the AMQP port; a namespace separator other than `/`
because entity names containing `/` return HTTP 404; and
`AutoDeleteOnIdle = TimeSpan.MaxValue` on receive endpoints because MassTransit
copies a finite queue `AutoDeleteOnIdle` (`P427D`) onto its subscription and
finite subscription values return HTTP 400. `ForwardTo` subscription topology
and fault/error routing to the `_error` queue are supported without disabling
consume topology. Queue `AutoDeleteOnIdle` is accepted but not enforced, so a
stable bus endpoint queue name avoids duplicate queues across restarts.
MassTransit 9.3.1 requires a license and is not pinned. See
[tests/masstransit/README.md](../tests/masstransit/README.md) for the minimal
configuration, verified scenarios and reproducible blocker output.

### Local auto-forwarding

`ForwardTo` and `ForwardDeadLetteredMessagesTo` are supported on queues and
subscriptions for local queue or topic targets. Use a bare entity name or a
loopback URI; SDK-generated loopback addresses are normalized to the local
entity name. An empty value clears the setting. Topic and subscription rules,
including SQL actions, run before a forwarded copy reaches a target topic.

- Messages sent to a queue or matching subscription with `ForwardTo` are routed
  to the terminal local target in the same transaction. Batches and chains keep
  their source order at each target. Forwarded messages are not retained in the
  source queue or subscription.
- Dead-lettered messages move atomically to `ForwardDeadLetteredMessagesTo` and
  retain `DeadLetterReason` and `DeadLetterErrorDescription`. If the target is
  missing, disabled or a topic matches no subscriptions, the message stays in
  the source dead-letter queue instead of being dropped.
- Enabling `ForwardTo` on an existing entity drains its stored messages in order
  before later sends proceed. If a target rejects an item, that item and the
  remaining backlog stay in the source entity.
- Saving a topology rejects missing targets, self-references, forwarding cycles
  (including dead-letter edges), non-loopback or cross-namespace URIs, and
  targets that are neither a queue nor a topic. Deleting an entity that is the
  target of another entity's forwarding setting is rejected until the reference
  is cleared.
- Duplicate detection is applied at the source entity and each queue or topic
  traversed by a forwarded publication, including the destination. Destination
  history and probes roll back with the forwarded writes when a commit fails.
  Dead-letter forwarding and backlog draining also check destination duplicates;
  a rejected item stays in the source dead-letter queue or source backlog.
  Transactional sends expand forwarding when staging and include forwarded
  destinations and their duplicate histories in the same commit or rollback and
  in staging bounds. [Duplicate detection](duplicate-detection.md) details the
  interaction.
- Scheduling a message on a source queue with `ForwardTo` is rejected.
  Forwarding to a subscription is not supported. `Config.json` and the official
  administration client manage the fields; Explorer edits preserve stored
  forwarding settings but do not expose separate fields for them.

### Sessions

Session-enabled queues and subscriptions (configured with `RequiresSession` or the
administration client) accept messages carrying `SessionId`. Verified with
`Azure.Messaging.ServiceBus` 7.21.0: ordered delivery within a session on a queue and
topic subscription, exclusive session locks and `SessionCannotBeLocked` for competing
receivers, `AcceptSessionAsync`, `AcceptNextSessionAsync`, `ServiceBusSessionProcessor`
automatic lock renewal, session lock expiry losing the lease, release on receiver close,
session state get/set, session listing and SQLite persistence of session messages and
state across restart. Session receivers are exclusive; non-exclusive session locking is
rejected. Deferred retrieval is scoped to the owning session lock: another session sees
`MessageNotFound` for a foreign sequence, expiry loses the lease with `SessionLockLost`,
and completion of management-retrieved deferred messages is session-lock-aware. Peek and
management disposition requests require the receiver's active session lock and session
ID; renewing an individual message lock through management is rejected for session
entities. `RequiresDuplicateDetection` works with session-enabled queues and topic
subscriptions: duplicate history is entity-wide across session IDs and persists in SQLite
alongside session messages and state. Session messages must be sent through the messaging
SDK with `SessionId`; local management/Explorer send does not expose a session ID.
Session IDs are preserved through transactional sends, queue and topic forwarding, and
dead-letter forwarding to session-enabled targets; forwarding a message without a
`SessionId` to a session-enabled queue is rejected. Transactional settlements on session
receivers are not supported and are explicitly rejected, leaving the message locked and
redeliverable after the session closes. Management session operations bind the supplied
`associated-link-name` to the active owning AMQP connection and link rather than trusting
the session ID alone; a different connection or a closed/missing owner link receives
`SessionLockLost`. The >5-minute real-time processor check is opt-in with
`SERVICEBUSLITE_SESSION_LONG_RUNNING=YES`; routine CI uses a deterministic broker clock
and a short-lock processor renewal test.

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

The wider tagged differential lifecycle suite and its separately opted-in, explicitly authorized dedicated Azure and Microsoft emulator targets are documented in [differential conformance](differential-conformance.md). Normal CI runs only its local memory and SQLite cases.

### Recorded Microsoft emulator reference

On 2026-12-21, `Azure.Messaging.ServiceBus` 7.21.0 passed the opt-in reference smoke against Microsoft Service Bus Emulator **2.0.1** (`sha256:5a96d893b245031740f7d46e0fe5ff282d24b78c4b7d761dd57590f3f010a9b3`) with SQL Server 2022. The same SDK probe passed against `servicebus-lite`.

| Endpoint | Observed result on Microsoft's emulator |
|---|---|
| AMQP, loopback port 5672 | Sent a two-message batch, received both tagged messages in peek-lock, abandoned one, observed its redelivery and incremented delivery count, and completed both. |
| HTTP administration, loopback port 5300 | Created a disposable queue, got and listed it, updated `MaxDeliveryCount` from 8 to 9, verified the update, deleted the queue, and verified it no longer existed. |

This was a local Docker reference run. Normal CI does not start Microsoft's emulator or SQL Server. The run did not cover live Azure or compare every lifecycle edge case.

See [local SDK reference traces](reference-traces.md) for a separate, reproducible breakdown of CBS, AMQP management and settlements, HTTP administration, and the observed SDK failures.

## How we establish compatibility

1. Write a conformance scenario once (send/receive, peek-lock, dead-letter, subscription fan-out, filter matching, scheduled message, admin CRUD).
2. Use opt-in reference runs against isolated test entities. Resolve differences in order: published Azure contract, observed Azure behaviour, official emulator behaviour. Capture HTTP administration separately from AMQP messaging. Use synthetic payloads and redact secrets before sharing diagnostics.
3. Run the same scenario against `servicebus-lite`; differences become issues or documented deviations.
4. Pin SDK versions for required CI tests. Track pending scenarios separately and run SDK upgrade checks independently. Include batches, processor prefetch, competing consumers, and immediate AMQP use of an HTTP-created queue.

## SQL parser limits

The SQL filter/action parser defaults to 1024 characters and 64 expressions. Developers can override these startup limits with `SERVICEBUSLITE_SQL_MAX_LENGTH` (3–4096) and `SERVICEBUSLITE_SQL_MAX_EXPRESSIONS` (1–256). Values must be positive decimal integers; an invalid value stops startup with the variable name and allowed range. The same limits apply to `Config.json` rules, SDK HTTP rule/subscription administration, persisted-rule reload, and live subscription routing. If existing persisted rules exceed a new lower limit, startup fails without removing them.

## Listener and storage limits

The listener treats an AMQP `flow` incoming window of `4294967295` as
`2147483647`. This avoids a session counter wrap when a loopback peer returns
credit before AMQPNetLite 2.5.5 finishes accounting for the previous transfer.
Link credit and smaller incoming windows are unchanged.

AMQP frames and encoded queue or topic deliveries are limited to 256 KiB each. The listener checks the frame limit before reading the frame body and the delivery limit before storing a complete message.

For in-flight assembly, the listener assigns AMQPNetLite's supported `ConnectionListener.BufferManager` to a bounded `IBufferManager`. AMQPNetLite reads each frame through that manager and grows a fragmented delivery through `RefCountedByteBuffer.DuplicateBuffer`, which also requests buffers from the same manager. Any single buffer request over 1 MiB is rejected before allocation with an `amqp:link:message-size-exceeded` error. That conservative cap covers a first-frame prefix up to the 256 KiB frame limit plus a 256 KiB payload, doubled for buffer growth. It is not an exact 256 KiB cutoff for incomplete deliveries: an oversized incomplete transfer can grow to roughly 1 MiB before rejection, and a growth copy can briefly hold the old and new buffers together. The cap applies to each AMQPNetLite buffer request, not to the aggregate memory of concurrent deliveries, links or connections. Completed deliveries still have their separate 256 KiB encoded-message check before storage. Assembly errors use a fixed description and never include payload or credentials. Use the development listener with trusted clients.

SQLite writes that encounter lock contention return a transient `ServiceBusy` error. Other storage failures return a generic error without disclosing database details. In SQLite mode, a publish is acknowledged only after its transaction commits.
