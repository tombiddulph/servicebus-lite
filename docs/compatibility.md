# SDK compatibility

To move an existing Microsoft emulator setup to this broker, see the
[migration and troubleshooting guide](migration.md).

## Target contract

Clients connect with a connection string in the documented local emulator form, for example:

```
Endpoint=sb://localhost;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
```

The messaging endpoint uses AMQP 1.0 over TCP (port 5672 by default), without TLS. The local listener accepts the SDK's SAS/CBS handshake with placeholder credentials and does not validate them.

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
| MassTransit.Azure.ServiceBus.Core 8.5.13 | Partial: [topology probe #210](https://github.com/tombiddulph/servicebus-lite/pull/210) covers provisioning, SQL routing, request/response, retry and SQLite restart. Use separate AMQP and HTTP clients, `_` as namespace separator and explicit subscription endpoints. Default topology fails. |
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
| `Azure.Messaging.ServiceBus` 7.21.0 | Opt-in reference smoke: send an SDK batch, abandon and redeliver one tagged message, then complete the tagged messages on an explicitly authorized empty dedicated queue. |
| `azure-servicebus` 7.15.0 | Live smoke: send, peek-lock receive, complete and empty receive on `orders`; create an HTTP-admin queue, use it over AMQP with different casing, delete it, and verify the SDK reports the missing entity. |
| `@azure/service-bus` 7.10.0 | Live smoke: send, peek-lock receive, complete and empty receive on `orders`. Queue administration over HTTP: create, get, list across one-item pages, update, read back and delete. |
| `MassTransit.Azure.ServiceBus.Core` 8.5.13 (Apache-2.0) | Live probe: automatic queue/topic/subscription/SQL-rule provisioning with separate AMQP and HTTP clients, queue send/consume, filtered publish/consume, request/response, retries, and unchanged topology across bus and SQLite broker restarts. The blockers probe reproduces default host administration port failure, slash topic 404, and subscription `ForwardTo`/`AutoDeleteOnIdle` 400. Requires local-only overrides; see [tests/masstransit/README.md](../tests/masstransit/README.md). |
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
(AMQP) and 15301 (HTTP administration). MassTransit support is not default
configuration support: `MassTransit.Azure.ServiceBus.Core` 8.5.13 requires
separate `ServiceBusClient` and `ServiceBusAdministrationClient` instances
because `Host(connectionString)` sends administration HTTP to the AMQP port; a
namespace separator other than `/` because entity names containing `/` return
HTTP 404; and a `SubscriptionEndpoint` or `ConfigureConsumeTopology = false`
because default queue subscriptions and fault routing use `ForwardTo` and a
finite `AutoDeleteOnIdle`, which return HTTP 400. Queue `AutoDeleteOnIdle` is
accepted but not enforced, so a stable bus endpoint queue name avoids duplicate
queues across restarts. MassTransit 9.3.1 requires a license and is not pinned.
See [tests/masstransit/README.md](../tests/masstransit/README.md) for the
minimal configuration and reproducible blocker output.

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

AMQP frames and encoded queue or topic deliveries are limited to 256 KiB each. The listener checks the frame limit before reading the frame body and the delivery limit before storing a complete message.

For in-flight assembly, the listener assigns AMQPNetLite's supported `ConnectionListener.BufferManager` to a bounded `IBufferManager`. AMQPNetLite reads each frame through that manager and grows a fragmented delivery through `RefCountedByteBuffer.DuplicateBuffer`, which also requests buffers from the same manager. Any single buffer request over 1 MiB is rejected before allocation with an `amqp:link:message-size-exceeded` error. That conservative cap covers a first-frame prefix up to the 256 KiB frame limit plus a 256 KiB payload, doubled for buffer growth. It is not an exact 256 KiB cutoff for incomplete deliveries: an oversized incomplete transfer can grow to roughly 1 MiB before rejection, and a growth copy can briefly hold the old and new buffers together. The cap applies to each AMQPNetLite buffer request, not to the aggregate memory of concurrent deliveries, links or connections. Completed deliveries still have their separate 256 KiB encoded-message check before storage. Assembly errors use a fixed description and never include payload or credentials. Use the development listener with trusted clients.

SQLite writes that encounter lock contention return a transient `ServiceBusy` error. Other storage failures return a generic error without disclosing database details. In SQLite mode, a publish is acknowledged only after its transaction commits.
