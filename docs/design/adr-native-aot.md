# ADR: Native AOT broker and separate Explorer

**Status:** Accepted direction for [migration #51](https://github.com/tombiddulph/servicebus-lite/issues/51).
The [current architecture](architecture.md) implements this decision.
It supersedes the in-process hosting decision in [Explorer hosting](adr-blazor-hosting.md).

## Decision

Replace AMQPNetLite with **Microsoft.Azure.Amqp**, starting with stable 2.7.5.
Ship the headless broker as a .NET 11 Native AOT executable and use the same
source for managed debugging, the .NET tool and `ServiceBusLite.Testing`.
Keep one listener, codec and set of messaging semantics. Do not add a provider
interface, runtime transport selector, or parallel production implementation.
Keep the SDK's normal compiler settings, including tiering and dynamic PGO
where applicable to managed builds. Runtime Async is a separate experiment.

`ServiceBusLite.Broker` owns queues, deadlines, locks, filters and storage.
The host owns AMQP links, authorization, wire encoding, administration and
diagnostics. Keep transport types out of Broker and the dependency-free
Management contracts. Adapt the host directly to the new library's public APIs.
Preserve the existing queue-family locks, sorted multi-entity acquisition,
atomic waiter registration and deadline notifications. Never hold an entity
lock across network I/O or asynchronous suspension.

## Evidence and limits

The [initial headless investigation](../maintainers/startup-packaging.md)
identified AMQPNetLite serialization diagnostics. The [replacement experiment](https://github.com/tombiddulph/servicebus-lite/issues/49)
published a minimal Linux x64 listener with strict Native AOT, reused
`MessageQueue` and exercised core queue operations with the official .NET SDK.
The demo accepted synthetic tokens without validation. It did not establish
full CBS authorization, sessions, transactions, management, durable recovery
or cross-language parity. Dead-letter settlement succeeded after correcting
the acknowledgement; DLQ retrieval remains a separate requirement.

The minimal executable and full broker have different features. Compare
equivalent builds, measure startup separately from sustained throughput and
report allocations in the correct process. Early JIT measurements include
tiering costs. Treat a 20 MiB deployed application, 50 MiB image, 45 MiB idle
RSS and 250 ms first AMQP connection as investigation targets, not guarantees.
State architecture, included native dependencies, image size convention,
sample counts, warm-up and variance alongside results.

## Explorer and local safety

Move the offline Blazor Interactive Server app to a separate managed process.
Keep the broker independent of Razor, SignalR and Explorer assets. Only the
broker may open its store or own message/session locks. Inventory reads,
commands, diagnostics, exports and long-lived receives before moving the UI.
Translate calls through explicit, bounded management contracts. Preserve
server-side validation, ownership and cancellation on disconnect.

The existing [browser safety policy](../browser-safety.md) couples the JSON
API to the UI switch. Keep the broker's health and Atom routes available
without Explorer. Do not silently expose the management API on the admin
listener when the UI is off. Use an explicitly enabled private local channel
between the two processes with a fixed broker destination and authenticated
peer access. Define endpoint discovery, process lifetime, credential handling,
version negotiation and container/Aspire networking before implementing it.
Do not trust loopback headers as authentication. Retain same-origin browser
checks, antiforgery, route isolation, inert payload rendering, size limits and
redaction. Remote administration is out of scope. Document launch, port,
environment variable and dashboard changes before changing defaults.

## Cutover and verification

1. Branch from `fee79f6` (merged #48). Freeze observable behaviour with
   synthetic fixtures and external SDK tests. Establish strict publish and
   launch checks on Linux x64 and native ARM64. Agree artifact ownership and
   the release inventory early. Replace the listener, codec and basic delivery path
   together on the integration branch. A limited milestone must stay loopback
   only and fail closed on unsupported security settings or operations.
2. Prove attach rejection, credit, drain, settlement, CBS and request/reply
   with real clients early. Include a non-.NET client because the .NET SDK
   shares the replacement library. Use public APIs and documented extension
   points only. Add sessions, transaction coordination, topic
   routing and forwarding to this implementation. Preserve wire types and
   SDK-specific error semantics. If a necessary public API is missing, record
   a minimal reproducer and revisit the dependency decision before proceeding.
3. Complete native HTTP/Atom administration, telemetry, storage and Explorer
   separation. Use source-generated JSON and supported trim-safe APIs. Run
   strict native publish with compiler, trimming and ILC warnings as errors
   from the first executable milestone. No blanket roots, warning downgrades
   or runtime code generation to bypass the gate.
4. Run [SDK compatibility](../compatibility.md) scenarios against the actual
   native process, plus managed tests of the same engine. Keep an independent
   wire oracle for edge cases. Compare against captured fixtures or a prior
   release in isolated runs. Replace transport-specific tests without losing
   assertions. No AMQPNetLite dependency may ship in the broker.
5. Verify offline packages, native SQLite assets, container signals, Aspire
   integration and platform-specific builds. Begin with Linux x64 and ARM64;
   qualify macOS ARM64 and other standalone targets on native runners before
   advertising support. Follow the [release policy](../maintainers/release-policy.md)
   and update its artifact inventory and approval checks before publishing.

## Compatibility and rollback

Preserve the [documented SDK matrix](../compatibility.md), local development
connection string and existing security modes. Internal APIs may change.
Keep AMQP wire bytes as the SQLite payload format. Try a database from the
previous preview on a disposable copy. For an incompatible format, fail
before destructive writes and document backup, fresh storage and restore.
Preserve restart behaviour within the new version. There is no requirement
for a general preview database migration framework.

Keep `main` releasable while work lands on `feature/native-aot`. Gate the
cutover on the linked issues and record exceptions explicitly. Roll back by
redeploying the previous release with its matching stopped-broker backup,
including WAL sidecars. Native runtime security updates require rebuilding
and redistributing the binaries.

## Work tracking

The [epic](https://github.com/tombiddulph/servicebus-lite/issues/51) tracks
the dependency graph and evidence required for each work item. Start with
[build and baseline verification](https://github.com/tombiddulph/servicebus-lite/issues/52).
The [foundation guide](../maintainers/native-foundation.md) defines the first
integration gate, component ownership and proposed release inventory.
Use [native conformance](https://github.com/tombiddulph/servicebus-lite/issues/65)
and [release rehearsal](https://github.com/tombiddulph/servicebus-lite/issues/66)
as the final gates. Publication requires separate approval.
