# Native protocol, SDK and test baseline (issue #52)

Baseline inventory for [migration #51](https://github.com/tombiddulph/servicebus-lite/issues/51)
and work item [#52](https://github.com/tombiddulph/servicebus-lite/issues/52).
It records the current AMQP listener, test, SDK and dependency surface before
the Native AOT cutover; it does not change production behaviour or pin new
packages.

- **Code revision:** `fee79f6b4aacf7eb5200d68468ff7c7acf8690d4` (merged #48).
  Branch `native/52-baseline` is at
  `93383f0814f84f61cfbfe55d13ebbab9a0dfc7ef`; the diff from `fee79f6` contains
  only the ADR/documentation and docs navigation change, so the executable and
  tests are identical to `fee79f6`.
- **Host used for observations:** Debian GNU/Linux 13, `linux-x64`, .NET SDK
  `11.0.101`, runtime `11.0.1`, `Microsoft.Data.Sqlite` `11.0.1` with SQLite
  `3.53.4`. Microsoft's `libe_sqlite3` asset was present in test output.
- **Scope:** SDK/test/transport baseline only. Explorer UI, private-channel
  contract and browser inventory belong to [#63](https://github.com/tombiddulph/servicebus-lite/issues/63);
  release artifact/CI matrix belongs to the release owner; AOT build graph and
  package pinning are implemented with #52's build work, not in this inventory.
- **Data and access:** loopback-only synthetic tests, placeholder credentials
  and synthetic tokens/certificates. No cloud credentials, external Service Bus
  targets, container pulls or GitHub writes were used.

## Reproduction and verified results

Observed on the revision above with the repository's `.NET 11` settings:

| Command | Result |
|---|---|
| `dotnet test tests/ServiceBusLite.Conformance/ServiceBusLite.Conformance.csproj -c Release` | **395 passed, 13 skipped, 0 failed (408 total)**, 1 m 23 s |
| Targeted protocol-edge filter below (`--no-build`) | **76 passed, 0 skipped, 0 failed** |
| `bash tests/embedded/run.sh` | **Embedded broker example passed** (packs `ServiceBusLite.Testing` into a temporary feed, restores it as the selected local package and runs the quick-start example) |

Targeted filter used for the protocol-edge observations:

```sh
dotnet test tests/ServiceBusLite.Conformance/ServiceBusLite.Conformance.csproj -c Release --no-build \
  --filter "FullyQualifiedName~ErrorMappingTests|FullyQualifiedName~InflightDeliveryLimitTests|FullyQualifiedName~AmqpClientTrackingTests|FullyQualifiedName~LocalSecurityTests|FullyQualifiedName~SyntheticIdentityTests|FullyQualifiedName~SessionOwnershipTests|FullyQualifiedName~ManagementEnvelopeTests|FullyQualifiedName~BatchRoundTripTests|FullyQualifiedName~TransactionLimitsTests|FullyQualifiedName~TransactionConnectionScopeTests|FullyQualifiedName~EmbeddedHostTests"
```

A small reproduction wrapper lives at
[`tests/native-baseline/run.sh`](../../tests/native-baseline/run.sh). It clears
reference/long-run opt-in variables, runs the conformance suite and embedded
host sequentially, and supports `conformance`, `targeted` and `embedded` as
optional selectors.

**Build note:** running the conformance test and `tests/embedded/run.sh`
concurrently in one worktree makes both builds write the same
`staticwebassets` `blazor.server.js` file and fails with `MSB4018` (file in
use). Run them sequentially; both pass unmodified. This is a build concurrency
artifact, not a test failure.

### Existing claims versus verified results

The counts above are the only results re-verified for this baseline. The
following are existing repository claims and were **not** re-run here:

- Full solution `dotnet test -c Release`: `651 passed, 21 skipped, 0 failed` on
  native macOS ARM64 (`.NET SDK 11.0.101`), recorded in
  [compatibility.md](../compatibility.md) and [arm64.md](arm64.md).
- Python, JavaScript, Java, Go, Rust, MassTransit, Azure Functions, synthetic
  managed identity, UI/Playwright, Docker/OCI, Aspire, Testcontainers and
  HTTPS administration lanes described in [compatibility.md](../compatibility.md)
  and the per-lane READMEs under `tests/`.
- Linux ARM64 native runs in [arm64.md](arm64.md).
- Strict Native AOT failure list in [startup-packaging.md](startup-packaging.md)
  (AMQPNetLite `Amqp.Serialization` IL2070/IL3050 blockers) was not re-run as
  part of this test inventory.

## Known skips

The 13 conformance skips below are all opt-in tests, not failures:

| Count | Tests | Gate / reason |
|---:|---|---|
| 1 | `OfficialSdkReferenceQueueTests.Official_sdk_batches_and_redelivers_messages_on_an_opt_in_reference_queue` | Requires `SERVICEBUS_REFERENCE_CONNECTION_STRING`, `SERVICEBUS_REFERENCE_QUEUE` and `SERVICEBUS_REFERENCE_ALLOW_DEDICATED_QUEUE=YES`; no credentials/reference target used here. |
| 10 | `Differential.ReferenceDifferentialTests.*` (`LockExpiryRenewal`, `SessionProcessor`, `LongSessionProcessor`, `DeferredRetrieval`, `DlqSettlement`, `Ttl`, `ScheduleCancellation`, `Routing`, `SubscriptionUpdates`, `ErrorTypes`) | Require `SERVICEBUS_DIFFERENTIAL_TARGET=MicrosoftEmulator` or `Azure` plus dedicated-target consent variables; `LongSessionProcessor` additionally requires `SERVICEBUS_DIFFERENTIAL_LONG_REFERENCE=YES`. `SubscriptionUpdates` is also known-skipped on `MicrosoftEmulator` for emulator issue #161. |
| 1 | `Differential.QueueLifecycleLocalDifferentialTests.Session_processor_completes_after_five_minutes_on_both_stores` | Requires `SERVICEBUS_DIFFERENTIAL_LONG_LOCAL=YES`; real-time five-minute check. |
| 1 | `SessionTests.Official_sdk_session_processor_completes_after_handler_longer_than_five_minutes` | Requires `SERVICEBUSLITE_SESSION_LONG_RUNNING=YES`; real-time elapsed check. Deterministic short-time coverage exists separately. |

Other skip sites are outside this run: Aspire image/tool tests gated by
`SERVICEBUSLITE_TEST_IMAGE_TAG` / `SERVICEBUSLITE_TEST_TOOL_FEED`, and UI
benchmark/walkthrough tests gated by `SBL_BENCHMARK=1` / Aspire walkthrough.
They remain documented in their lane READMEs. Do not convert a skip into a
pass by weakening or deleting its gate; any skip change belongs in the
qualification record for #65.

The conformance suite is in-process IL (`new AmqpHost`, `ServiceBusLiteHost`,
`QueueAdministrationServer`). It does not by itself qualify a published native
executable; #52's external process driver and #65's external qualification
remain required.

## Supported SDK and framework matrix

`Verified here` is deliberately narrow; other rows are pinned repository
claims from the linked tests/docs.

| Client / integration | Pinned version / transport | Status and evidence | Verified here? |
|---|---|---|---|
| .NET `Azure.Messaging.ServiceBus` | `7.21.0`, AMQP 1.0/TCP by default; `AmqpWebSockets` rejected | **Tested** in conformance: round trip, batches, settlement, error mapping, management, sessions, transactions, topics, forwarding, SQLite recovery, embedded host. Admin over HTTP in [Administration](../../tests/ServiceBusLite.Conformance/Administration/). | **Yes** (conformance + embedded) |
| .NET synthetic identity | `Azure.Identity` `1.21.0` + `Azure.Messaging.ServiceBus` `7.21.0`, opt-in AMQPS | Existing claim: [managed-identity.md](../managed-identity.md), [IdentityProbe](../../tests/identity/Program.cs); isolated local and Docker probe. | No (existing claim) |
| Python `azure-servicebus` | `7.15.0` (`tests/python/requirements.txt`), plain AMQP/TCP; admin over HTTP with a scheme-rewriting transport | **Tested**: send, peek-lock, complete, abandon/redelivery, DLQ metadata, deferred retrieval, missing queue, and official `ServiceBusAdministrationClient` queue/topic/subscription/rule CRUD, pagination and runtime properties ([smoke_test.py](../../tests/python/smoke_test.py)). | No (existing claim) |
| JavaScript `@azure/service-bus` | `7.10.0` (`tests/javascript/package.json`), plain AMQP/TCP | **Tested**: send/peek-lock/complete, abandon/redelivery, DLQ metadata, deferred retrieval, namespace lookup, queue/topic/subscription/rule CRUD, pagination and runtime properties ([smoke.js](../../tests/javascript/smoke.js)). | No (existing claim) |
| Java `com.azure:azure-messaging-servicebus` | `7.19.2` on Java 21 (`tests/java/pom.xml`), plain AMQP/TCP; admin SDK unsupported (hardcodes `https://` and drops custom port) | **Tested** messaging: send, receive, peek, settlement, deferred retrieval, DLQ metadata, SQL routing; missing-entity send maps to `MESSAGING_ENTITY_NOT_FOUND` and receive wraps `NOT_FOUND` ([tests/java/README.md](../../tests/java/README.md)). | No (existing claim) |
| Go `azservicebus` | `1.11.0`, Go `1.27.5`, `go-amqp` `1.7.0` (`tests/go/go.mod`), plain AMQP/TCP; admin requires HTTPS and is unsupported | **Tested**: settlement, deferred retrieval, DLQ metadata, SQL routing, empty timeout; missing entities and completed deferred sequences map to `azservicebus.Error` `CodeNotFound` ([tests/go/README.md](../../tests/go/README.md)). | No (existing claim) |
| Rust `azure_messaging_servicebus` | `0.22.0` Git `da945e0` (`tests/rust/Cargo.lock`), AMQPS 5671 only with synthetic token/cert | **Partial**: body/properties, peek-lock, abandon/redelivery, complete, DLQ inspection after closing first link. SDK reuses container ID/empty link name and sends bare rejection (`DeadLettered` fallback reason). Management/topics/sessions/admin outside probe ([tests/rust/README.md](../../tests/rust/README.md)). | No (existing claim) |
| MassTransit | `MassTransit.Azure.ServiceBus.Core` `8.5.13`, .NET 11 | **Partial** with local overrides (separate AMQP/HTTP clients, namespace separator `_`, stable bus queue name, `AutoDeleteOnIdle = TimeSpan.MaxValue`); provisioning, forwarding, fault routing, SQL routing, request/response, retry and SQLite restart ([tests/masstransit/README.md](../../tests/masstransit/README.md)). | No (existing claim) |
| Azure Functions isolated | Worker `2.52.0`, Service Bus extension `5.24.0`, Functions host `4.1055.300.4`, `Azure.Messaging.ServiceBus` `7.21.0` | Existing local Docker bridge probe: mixed-case paths, retry, DLQ, restart with Azurite; `linux/amd64` only ([tests/functions/README.md](../../tests/functions/README.md)). | No (existing claim) |
| Aspire / Testcontainers / embedded testing | Aspire `17.0.2`, Testcontainers `4.17.0`, `ServiceBusLite.Testing` .NET 11 | Embedded host **verified here** via `tests/embedded/run.sh` and `EmbeddedHostTests`; Aspire/Testcontainers are existing claims in [compatibility.md](../compatibility.md). | Embedded yes; others no |
| HTTPS administration | .NET `7.21.0` admin SDK over HTTPS | Existing claim: queue CRUD/list in [HttpsAdministrationTests](../../tests/ServiceBusLite.Conformance/HttpsAdministrationTests.cs); HTTPS listener/invalid PEM paths appear in conformance. | No separate re-run here |

Protocol notes that must survive the transport replacement: default plaintext
AMQP/TCP on loopback; `AmqpWebSockets` fails explicitly; HTTP administration is
a separate endpoint; Java and Go admin clients are unsupported against local
plain HTTP; Rust uses the broker's startup queue/AMQPS because it has no
emulator connection-string mode; SDK-specific error types and message-ID typed
values differ and are part of the observed contract.

## Transport and native dependency inventory

Verified from project files, `dotnet list <project> package --include-transitive`
and `obj/project.assets.json` for the baseline revision:

| Project | Direct transport / relevant packages | Resolved transport/native graph |
|---|---|---|
| `src/ServiceBusLite` | `AMQPNetLite` **2.5.5** (direct); `Microsoft.Data.Sqlite` `11.0.1`; `OpenTelemetry.Exporter.OpenTelemetryProtocol` `1.22.0`; project refs Broker, Management, **Explorer** | `Amqp.Net.dll` 2.5.5; SQLitePCLRaw bundle/config/provider/core `3.0.5` + SQLite `3.53.4` (`libe_sqlite3.so` per RID); ASP.NET Core/static web assets from `Microsoft.NET.Sdk.Web` + Razor/Explorer. No `Microsoft.Azure.Amqp` reference in the host at baseline. |
| `src/ServiceBusLite.Testing` | `AMQPNetLite` **2.5.5** (direct); `Azure.Messaging.ServiceBus` `7.21.0`; `Microsoft.Data.Sqlite` `11.0.1`; OTel OTLP `1.22.0`; `FrameworkReference Microsoft.AspNetCore.App`; private host project ref | `Microsoft.Azure.Amqp` **2.7.0** and `Azure.Core.Amqp` `1.3.1` transitively through SDK `7.21.0`; `Amqp.Net.dll` 2.5.5 also ships to package consumers. |
| `src/ServiceBusLite.Broker` | `Microsoft.Data.Sqlite` `11.0.1` only | `IsAotCompatible=true`; transport-free; SQLitePCLRaw `3.0.5`/SQLite `3.53.4`. |
| `src/ServiceBusLite.Management` | None | Dependency-free management contracts; no AMQP, HTTP or SQLite packages. |
| `src/ServiceBusLite.Explorer` | `FrameworkReference Microsoft.AspNetCore.App`; Management project ref | Razor/Blazor assets; no direct transport package. |
| `src/ServiceBusLite.Aspire.Hosting` | `Aspire.Hosting` `17.0.2`; `YamlDotNet` `18.1.2` | Hosting integration only; no AMQP transport. |
| `tests/ServiceBusLite.Conformance`, `tests/ServiceBusLite.UI.Tests` | SDK `7.21.0`; project refs | Transitively contain both `AMQPNetLite` 2.5.5 and `Microsoft.Azure.Amqp` 2.7.0 (via host/Testing/SDK). |
| `tests/ServiceBusLite.Tests`, `tests/ServiceBusLite.Management.Tests` | Broker / Management only | No transport package; SQLite only in Broker tests. |
| `tools/TraceReference.cs` (file-based app) | `#:package Azure.Messaging.ServiceBus@7.21.0` | Uses `Microsoft.Azure.Amqp` 2.7.0 transitively for trace helpers. |

**Version scope:** the baseline SDK `Azure.Messaging.ServiceBus` `7.21.0`
resolves `Microsoft.Azure.Amqp` **2.7.0** transitively. The new
`ServiceBusLite.Native` project pins **2.7.5** directly. Keep the SDK client
independent of this server pin during external tests.

`THIRD-PARTY-NOTICES.md` and `tools/release/generate_notices.py` currently
record `AMQPNetLite` 2.5.5 as a runtime dependency. #64 must remove the
assembly, package references, notices entry and test usages together; a
production/tool/testing/image dependency audit should verify no `Amqp.Net.dll`
remains.

## AMQPNetLite-bound production and test surface

Production source files importing AMQPNetLite namespaces (`Amqp.*`):

- Listener/link/session lifecycle: `AmqpHost.cs`, `AmqpHost.Session.cs`,
  `AmqpHost.Transactions.cs`, `AnonymousListenerProfile.cs`,
  `SessionEndBarrier.cs`, `BoundedBufferManager.cs`, `CbsLinkProcessor.cs`,
  `TransactionCoordinator.cs`, `TopicEndpoint.cs`, `QueueManagement.cs`.
- Codec/envelope/management mapping: `BatchDecoder.cs`, `ManagementEnvelope.cs`,
  `ManagementSend.cs`, `ManagementResponse.cs`, `AmqpStorageError.cs`.
- Security/diagnostics: `Security/LocalAuthorization.cs`,
  `Diagnostics/AmqpClientTracker.cs`; `Diagnostics/AmqpSnapshot.cs` documents
  a listener limitation. `ServiceBusLite.Testing/ServiceBusLiteHost.cs`
  documents an AMQPNetLite port-binding retry behaviour.

Version-specific 2.5.5 workarounds that must be re-evaluated (not blindly
ported) during #53/#54/#64:

| Location | Current workaround / dependency reason | Issue |
|---|---|---|
| `AnonymousListenerProfile.cs` | Client-first SASL transition avoids rhea/AMQPNetLite buffering the header/OPEN with SASL outcome; rewrites an unbounded flow `incoming-window` (`uint.MaxValue`) to `int.MaxValue` for loopback wrap; accounts for eager header/OPEN write. | #53, #54, #56, #64 |
| `SessionEndBarrier.cs` | Holds read pump until queued `END` is written because 2.5.5 frees a channel before queued transfer/END ordering completes. | #53, #58, #64 |
| `AmqpHost.cs` / `AmqpHost.Session.cs` (`DrainableSource`, `DrainableSessionSource`) | `OnFlow` acknowledges repeated zero-credit drains because 2.5.5 skips the receive pump when drain repeats the current delivery limit. | #53, #55, #58, #64 |
| `BoundedBufferManager.cs` | Caps AMQPNetLite's growable assembly buffer at `4 * MaxMessageSize` (1 MiB) with safe `MessageSizeExceeded`. | #53, #54, #64 |
| `ManagementResponse.cs` | Sends management reply directly to preserve non-string message IDs; `RequestContext.Complete` casts `Properties.MessageId` to string and corrupts unsigned IDs used by Java. | #54, #57, #64 |
| `Security/LocalAuthorization.cs` | Pending deliveries are released after link closure, matching AMQPNetLite notification order. | #56, #64 |
| `Diagnostics/AmqpSnapshot.cs` | Listener does not expose remaining credit or unsettled count; snapshot leaves these null. | #53, #61, #64 |

Tests that are AMQPNetLite-specific or tied to its internals (map for #64;
each keeps independent negative assertions/timeouts, not blanket exclusion):

| File / helper | Dependency and existing coverage | Issues |
|---|---|---|
| `AmqpClientTrackingTests.cs` | `Amqp.*` raw connections/sessions/links, abrupt socket disconnect, snapshot truncation/redaction, injected time provider. | #53, #61, #64 |
| `BatchRoundTripTests.cs` (`RejectsMalformedBatchMessageEncoding`) | Uses AMQPNetLite `Message` + `BatchDecoder`; other tests use SDK. | #54, #64 |
| `CompetingConsumerTests.cs` | `Amqp.*` raw stalled receiver with exhausted credit alongside SDK receiver. | #53, #55, #64 |
| `ErrorMappingTests.cs` | `Amqp.*` connection for oversized raw delivery; raw `Microsoft.Azure.Amqp` frame encoding for SASL handshake/oversized frame test. | #53, #54, #55, #64 |
| `InflightDeliveryLimitTests.cs` | Raw `Microsoft.Azure.Amqp` frame peer plus internal `AnonymousListenerProfile.LimitIncomingWindow` and `BoundedBufferManager` calls; drain/fragmentation/oversize/window tests. | #53, #54, #64 |
| `LocalSecurityTests.cs` | Raw `Amqp.*` TLS/SASL/CBS/coordinator/receiver links for rights, injection time, listen expiry, transaction authorization. | #56, #57, #58, #59, #64 |
| `ManagementEnvelopeTests.cs` | AMQPNetLite `Message`/sections to encode typed envelopes and corrupt bytes. | #54, #57, #64 |
| `SessionOwnershipTests.cs` | Raw `Amqp.*` management request/response owner/link binding and spoofed links. | #57, #58, #64 |
| `SyntheticIdentityTests.cs` | Raw anonymous AMQPS link rejection without identity grant. | #56, #64 |
| `TopicEndpointTests.cs` | AMQPNetLite `Message`/`Data`/`Properties` wire copies and action isolation. | #54, #60, #64 |
| `TransactionConnectionScopeTests.cs`, `TransactionLimitsTests.cs`, `TransactionRawClient.cs` | Raw `Amqp.*` coordinator `Declare`/`Discharge`, staged limits, connection scope. | #59, #64 |
| `SessionTests.cs` | Uses AMQPNetLite `Amqp.Trace` listener to pause a transfer and prove session `END` ordering. | #53, #58, #64 |
| `tools/TraceReference.cs` | Uses `Microsoft.Azure.Amqp` and SDK event tracing for the optional reference smoke. | #54, #65, #64 |
| `tests/ServiceBusLite.UI.Tests/InspectorTests.cs` | Uses `Azure.Core.Amqp` message model (Explorer-owned inventory). | #63, #64 |

**Shared-library caveat:** most SDK conformance tests use
`Azure.Messaging.ServiceBus` `7.21.0`, which itself uses
`Microsoft.Azure.Amqp` 2.7.0. They are useful lifecycle evidence but are not an
independent wire oracle for the replacement transport. #53/#54/#55/#56/#65
still need non-.NET clients or an independent raw fixture for attach, credit,
drain, CBS, settlement outcomes and codec bytes.

## Concrete synthetic protocol observations (verified)

All observations below passed in the full conformance run and the 76-test
targeted subset. Values are synthetic loopback data.

| Area | Observed behaviour on `fee79f6` | Existing test(s) | Issues |
|---|---|---|---|
| Attach/entity lifecycle | Receiving from missing queue surfaces `MessagingEntityNotFound`; deleting an admin queue invalidates the sender and fresh sends return `MessagingEntityNotFound`; disabled statuses block send/receive/deferred/schedule/cancel with `MessagingEntityDisabled` and preserve stored messages; session-required queue rejects missing `SessionId` and requires session filter on attach. | `ErrorMappingTests`, `ServiceBusRoundTripTests`, `SubscriptionRuleAdministrationTests`, `SessionTests` | #53, #55, #57, #58, #60 |
| Connections/links/detach | Idle connection with 5 s heartbeat remains usable with same connection/link IDs; closed links are replaced with new IDs; abrupt socket disconnect clears snapshot entries; same client/link names on reconnect leave no stale entries; snapshot overflow truncates while links still send. | `ServiceBusRoundTripTests`, `AmqpClientTrackingTests` | #53, #61 |
| Frame/transfer limits | `256 KiB + 1` frame length is rejected before body read and listener accepts a new SDK connection; oversized incomplete transfer closes with `amqp:link:message-size-exceeded` without echoing private payload and without disrupting another connection; raw 257 KiB delivery is rejected with `amqp:link:message-size-exceeded` and nothing is stored. | `ErrorMappingTests`, `InflightDeliveryLimitTests` | #53, #54, #55 |
| Fragmentation/buffer cap | Multi-frame payload (~254 KiB split into 60 KiB + 100 KiB + remainder) is assembled, received and completed; single buffer request above 1 MiB raises safe `MessageSizeExceeded` without payload text. | `InflightDeliveryLimitTests` | #53, #54 |
| Flow/credit/drain | Flow `incoming-window=uint.MaxValue` is reduced to `int.MaxValue`, smaller/zero windows untouched; transfer payload bytes that resemble a flow frame are untouched; repeated drain with zero credit receives a `FLOW` response with `link-credit=0` and `delivery-count=0`; stalled receiver with exhausted credit does not block another receiver. | `InflightDeliveryLimitTests`, `CompetingConsumerTests` | #53, #55 |
| Message/settlement errors | Reused lock token and expired 2 s lock return `MessageLockLost`; abandon issues a new lock token and increments delivery count; dead-lettering an already-DLQ message is rejected; busy SQLite returns transient `ServiceBusy` and retry succeeds; WebSockets transport fails with `WebSocketException`. | `ErrorMappingTests`, `ServiceBusRoundTripTests`, `PeekLockReconnectTests` | #55, #60 |
| Deferred/peek/schedule/renew | Peek, schedule, cancel, locked peek and renewal pass through official SDK; absent deferred sequence returns `MessageNotFound`; batch deferred retrieval is atomic when one sequence is missing and preserves requested order/duplicates rejection. | `AmqpQueueManagementTests`, `AmqpDeferredMessageTests`, `ManagementReceiverTests` | #55, #57 |
| Batches/envelopes | Batch preserves per-message order and properties; two 100 KiB bodies round-trip; malformed batch format `0x80013700` fails `InvalidDataException`; envelope decoding preserves data-section boundaries, typed null/binary/long/double/timestamp/offset values, binary message IDs and typed correlation IDs; missing/corrupt envelopes fail safely without echoing payload. | `BatchRoundTripTests`, `ManagementEnvelopeTests` | #54, #57 |
| SASL/TLS/CBS/rights | Optional TLS listener rejects plaintext header and unauthenticated raw link with `amqp:unauthorized-access`; SAS invalid/wrong key/expired/wrong audience reject with `UnauthorizedAccessException`; rights enforce send/listen separately; CBS `put-token` returns `Accepted` and CBS response `status-code` `202` then `401` when injected clock advances; denied management response preserves `ulong 42` correlation ID and status `401`; listen expiry detaches pending deliveries and blocks commit; no secret appears in snapshot/errors. | `LocalSecurityTests`, `SyntheticIdentityTests`, `AmqpClientTrackingTests` | #56, #57, #59, #61 |
| Synthetic identity | Disabled by default and ignores ambient `IDENTITY_*`; invalid settings fail closed without echoing header; occupied identity port fails rather than falling back; bearer is local-scoped/expires; anonymous AMQPS without grant cannot send; only loopback App Service-shaped request gets ticket. | `SyntheticIdentityTests` | #56 |
| Session ownership | Owner connection/link `get-session-state` returns 200; second connection using same link returns 410 `com.microsoft:session-lock-lost`; missing owner returns 410; competing SDK accept returns `SessionCannotBeLocked`; session state, lock expiry, close release, FIFO, deferred, duplicate detection and SQLite restart covered. | `SessionOwnershipTests`, `SessionTests`, `SessionTransactionForwardingTests` | #57, #58, #62 |
| Transactions | Commit/rollback of sends and settlements, cross-entity and topic fan-out atomicity; connection scoping rejects foreign/unknown transaction IDs with `TransactionUnknownId`; pending limit 16 per connection, 64 staged operations, 100 staged deliveries, 4 MiB staged bytes all fail with `ResourceLimitExceeded`/`QuotaExceeded`, roll back without consuming duplicate IDs; failed durable commit keeps original lock. | `TransactionTests`, `TransactionLimitsTests`, `TransactionConnectionScopeTests`, `ForwardingTransactionTests` | #58, #59, #60, #62 |
| Codec/routing copies | Topic wire routing keeps actionless copies separate from acted copies; binary properties are isolated; 250 KiB payload copied without mutation; duplicate IDs suppressed before fan-out; failed routing does not record duplicate history; forwarding preserves order/cycles/session IDs and rollback. | `TopicEndpointTests`, `DuplicateDetectionTests`, `AutoForwardingTests`, `ForwardingDuplicateDetectionTests`, `SessionTransactionForwardingTests` | #54, #60, #62 |
| Embedded host | Parallel hosts have separate clocks/queues; manual time drives schedule, lock expiry, TTL/DLQ and duplicate window in memory and SQLite; configured topic publishes on time advance; SQLite survives host disposal. Embedded package run prints `hello` from packed `ServiceBusLite.Testing`. | `EmbeddedHostTests`, `tests/embedded/run.sh` | #62, #64, #65 |

## Test-to-issue map (#53–#65)

| Issue | Baseline tests and assets to preserve | Gaps / handoff from this inventory |
|---|---|---|
| [#53](https://github.com/tombiddulph/servicebus-lite/issues/53) listener/lifecycle | `ServiceBusRoundTripTests` (missing/deleted/idle/WebSockets), `ErrorMappingTests` (missing queue, oversized frame), `InflightDeliveryLimitTests` (drain/fragmentation/oversize/window), `AmqpClientTrackingTests`, `CompetingConsumerTests`, `SessionTests.Reopening_receiver_waits_for_previous_session_end_behind_transfer`, `SubscriptionRuleAdministrationTests` disabled/deleted behavior. | No independent wire fixture yet; explicit connection-limit and port-reuse tests and native-process shutdown/active-link tests are follow-ups. Do not carry AMQPNetLite's drain/window/session-END workarounds blindly. |
| [#54](https://github.com/tombiddulph/servicebus-lite/issues/54) codec/envelope/batch | `BatchRoundTripTests`, `ManagementEnvelopeTests`, `TopicEndpointTests`, `ManagementSendTests` typed properties, `LocalSecurityTests` typed message ID, `ServiceBusLite.Tests` payload/property round trips. | Need golden wire fixtures from independent clients, all AMQP message-ID types, unknown/described values, malformed/truncated input and 256 KiB boundary allocations. Current direct codec tests use AMQPNetLite encoding; migrate to independent bytes. |
| [#55](https://github.com/tombiddulph/servicebus-lite/issues/55) delivery/settlement/DLQ | `ServiceBusRoundTripTests`, `BatchRoundTripTests`, `AmqpDeferredMessageTests`, `PeekLockReconnectTests`, `CompetingConsumerTests`, `SettlementLoadTests`, `QueueConcurrencyTests`, `SingleQueueFastPathTests`, `ErrorMappingTests`, `DifferentialScenarios` local memory/SQLite scenarios. | Add early Python/JS smoke and Java/Go settlement cases against an external process; raw outcome validation for DLQ reason/description and duplicate/stale/disconnect settlement. |
| [#56](https://github.com/tombiddulph/servicebus-lite/issues/56) TLS/SASL/CBS/auth | `LocalSecurityTests`, `SyntheticIdentityTests`, `HttpsAdministrationTests` (HTTP TLS), existing identity probe claim in `docs/managed-identity.md`. | No explicit `MSSBCBS` negotiation test found (ANONYMOUS raw/SDK paths are exercised); add independent ANONYMOUS/MSSBCBS order and cross-connection grant isolation. Recheck certificate loading and expiry before commit/settlement in native process. |
| [#57](https://github.com/tombiddulph/servicebus-lite/issues/57) AMQP management | `AmqpQueueManagementTests`, `AmqpDeferredMessageTests`, `ManagementEnvelopeTests`, `SessionOwnershipTests`, `LocalSecurityTests.Denied_management_response_preserves_typed_message_id`, `Differential` deferred/error scenarios. `ManagementReader/Receiver/Send/RedriveTests` exercise the in-process management contract (HTTP/Explorer side), not AMQP `$management`. | Validate correlated concurrent AMQP replies, stale/missing targets, Java/Go numeric IDs and DLQ subqueue paths against native process; keep typed response IDs and ownership checks. |
| [#58](https://github.com/tombiddulph/servicebus-lite/issues/58) sessions | `SessionTests` (FIFO, exclusivity, state, renewal, expiry, close release, deferred, duplicate restart, SQLite reopen), `SessionOwnershipTests`, `SessionTransactionForwardingTests`, `LocalSecurityTests` session/expiry cases; unit `MessageQueueSessionTests` in Broker tests (not re-run here). | Preserve forged/foreign link and unauthorized-release guarantees; add native-process connect/close/cancellation and long-running/restart coverage; keep rejected transactional session cases. |
| [#59](https://github.com/tombiddulph/servicebus-lite/issues/59) transactions | `TransactionTests`, `TransactionLimitsTests`, `TransactionConnectionScopeTests`, `TransactionRawClient`, `ForwardingTransactionTests`, `SessionTransactionForwardingTests`, `LocalSecurityTests` transaction authorization/time-provider cases. | Preserve connection scope, 16/64/100/4 MiB limits, duplicate-history rollback and disconnect rollback; repeat under native process and integrated routing. |
| [#60](https://github.com/tombiddulph/servicebus-lite/issues/60) routing/schedule/duplicates/forwarding | `TopicEndpointTests`, `TopicSchedulingTests`, `TopicSchedulerConcurrencyTests`, `DuplicateDetectionTests`, `AutoForwardingTests`, `ForwardingDuplicateDetectionTests`, `ForwardingTransactionTests`, `SessionTransactionForwardingTests`, `ConfiguredTopicSubscriptionTests`, topic admin tests, `Differential` `Routing`/`SubscriptionUpdates`/`ErrorTypes`/`ScheduleCancellation`/`Ttl`. | Preserve action/no-action isolation and payload sharing, SQL/correlation semantics, schedule cancellation/restart, hop/cycle limits, session-preserving forwarding and duplicate rollback under native host. |
| [#61](https://github.com/tombiddulph/servicebus-lite/issues/61) native HTTP/config/telemetry | `Administration/*` (`ManagementApi`, `ManagementWorkflow`, `EntityManager`, queue/topic/subscription/rule/pagination/seed/preview), `HttpsAdministrationTests`, `HostMetricsTests`, `PrometheusMetricsTests`, `OperationLogTests`, `TelemetryTests`, `TraceCorrelationTests`, `ActivityReaderTests`, `LocalMetricSamplerTests`, `TimeProviderConformanceTests`, `ExplorerHostingTests` boundary/disabled-route checks. | Native publish must replace reflection JSON/hosting paths; source-generation/trim/AOT gates not exercised here. Private local channel is not implemented; agree contract with Explorer owner. |
| [#62](https://github.com/tombiddulph/servicebus-lite/issues/62) SQLite/native assets/fidelity | `RestartRecoveryTests`, `DurablePublishTests`, persistence cases in `DuplicateDetectionTests`, `AutoForwardingTests`, `SessionTests`, `TopicSchedulingTests`, `ManagementReceiver/Redrive/SendTests`, `EmbeddedHostTests`; Broker tests `DurableMessageQueueTests`, `SqliteQueueStoreTests`, `MessageQueueIndexTests` (not re-run here). | Baseline native `libe_sqlite3` asset per RID and previous-preview corpus/fidelity checks are not captured here; #62 owns disposable `fee79f6` database reopen/corruption/abrupt-exit fixture. |
| [#63](https://github.com/tombiddulph/servicebus-lite/issues/63) separate Explorer/browser safety | Owned by Explorer agent; baseline boundary is `ServiceBusLite.Explorer` project ref + Razor/static assets in host, `ExplorerHostingTests`, `tests/browser-safety/requests.json`, `ServiceBusLite.UI.Tests` (existing claims, not run here). | Direct management/command/diagnostic/receive/export/session dependency inventory and private-channel contract remain with #63 owner; host must stay out of Razor/SignalR graph. |
| [#64](https://github.com/tombiddulph/servicebus-lite/issues/64) remove AMQPNetLite | Production files and AMQPNetLite-specific tests listed above; `THIRD-PARTY-NOTICES.md`, `tools/release/generate_notices.py`, `ServiceBusLite.Testing` package contents, `tests/ServiceBusLite.Conformance`/`UI.Tests` resolved graph. | No AMQPNetLite assembly/dependency may remain in broker, tool, Testing or images. Migrate raw tests to independent wire fixtures without losing negative assertions/timeouts; update notices and architecture checks. |
| [#65](https://github.com/tombiddulph/servicebus-lite/issues/65) external qualification | Existing per-language lanes (`tests/python`, `javascript`, `java`, `go`, `rust`), MassTransit/Functions/identity probes, embedded host, conformance matrix above; optional reference differential scenarios. | Need reusable external process driver with bounded readiness/shutdown, fresh ports/disposable data; run every supported SDK against native process; publish per-RID evidence, failure cleanup, known skips and parity table tied to candidate commit. No credentials in committed fixtures. |

## Official sources consulted

- Microsoft Service Bus Emulator and local testing:
  [overview](https://learn.microsoft.com/en-us/azure/service-bus-messaging/overview-emulator),
  [test locally](https://learn.microsoft.com/en-us/azure/service-bus-messaging/test-locally-with-service-bus-emulator),
  [installer repository](https://github.com/Azure/azure-service-bus-emulator-installer).
- Azure Service Bus AMQP guidance:
  [AMQP protocol guide](https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-amqp-protocol-guide),
  [request/reply and management](https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-amqp-request-response),
  [AMQP .NET client](https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-amqp-dotnet).
- OASIS AMQP 1.0 core:
  [specification overview](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-overview-v1.0-os.html),
  [complete specification PDF](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-complete-v1.0-os.pdf).
- Transport dependencies:
  [AMQPNetLite v2.5.5](https://github.com/Azure/amqpnetlite/tree/v2.5.5),
  [Microsoft.Azure.Amqp v2.7.5](https://github.com/Azure/azure-amqp/tree/v2.7.5).
- Official SDK repositories/tests pinned by this repository:
  [.NET `Azure.Messaging.ServiceBus` 7.21.0 tests](https://github.com/Azure/azure-sdk-for-net/tree/Azure.Messaging.ServiceBus_7.21.0/sdk/servicebus/Azure.Messaging.ServiceBus/tests),
  [Python `azure-servicebus` 7.15.0 tests](https://github.com/Azure/azure-sdk-for-python/tree/azure-servicebus_7.15.0/sdk/servicebus/azure-servicebus/tests),
  [JavaScript `@azure/service-bus` 7.10.0 tests](https://github.com/Azure/azure-sdk-for-js/tree/@azure/service-bus_7.10.0/sdk/servicebus/service-bus/test),
  [Java `azure-messaging-servicebus` 7.19.2 commit](https://github.com/Azure/azure-sdk-for-java/tree/ac581645bd2fb279eeaca090089d3cc34036348e/sdk/servicebus/azure-messaging-servicebus/src/test),
  [Go `azservicebus` v1.11.0](https://github.com/Azure/azure-sdk-for-go/tree/sdk/messaging/azservicebus/v1.11.0/sdk/messaging/azservicebus),
  [Rust `da945e0`](https://github.com/Azure/azure-sdk-for-rust/tree/da945e06fc9716314091db83eb0c7d1695339b32/sdk/servicebus/azure_messaging_servicebus).
- Repository evidence:
  [compatibility.md](../compatibility.md),
  [differential conformance](differential-conformance.md),
  [reference traces](reference-traces.md),
  [startup packaging](startup-packaging.md),
  [ARM64 verification](arm64.md),
  [testing guide](../testing.md),
  [ADR](../design/adr-native-aot.md).

## Handoff risks and blockers

- **Version audit:** recheck transitive dependencies and notices when moving
  the managed host and Testing package to the replacement library.
- **AMQPNetLite AOT blocker:** production has 17 files importing `Amqp.*` and
  Testing ships `Amqp.Net.dll` 2.5.5; existing
  [startup-packaging.md](startup-packaging.md) records ILC `IL2070/IL3050`
  failures in AMQPNetLite `Amqp.Serialization`. This baseline did not re-run
  strict publish.
- **In-process conformance:** full conformance and embedded host checks are
  managed/in-process evidence. Use the #52 driver for external process checks
  and extend them to the full native SDK matrix in #65.
- **Independent wire coverage:** .NET SDK tests share `Microsoft.Azure.Amqp`
  with the replacement. Keep a non-.NET/raw oracle for attach, drain, CBS,
  settlement and codec bytes.
- **Targeted gaps to add during implementation:** explicit `MSSBCBS`
  negotiation, connection-limit/port-reuse and malformed attach/frames beyond
  current coverage, golden codec corpus/unknown values, native SQLite asset
  and previous-preview corpus recovery, and private Explorer channel/browser
  isolation.
