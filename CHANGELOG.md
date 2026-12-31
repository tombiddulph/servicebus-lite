# Changelog

Unreleased entries describe work merged on `main`; published releases follow
[docs/maintainers/release-policy.md](docs/maintainers/release-policy.md).

## [Unreleased]

## [0.3.0](https://github.com/tombiddulph/servicebus-lite/releases/tag/v0.3.0)

### Added

- Start the .NET tool with `--tui` to browse entities and inspect messages and dead letters.
- Run containerised broker tests with `ServiceBusLite.Testcontainers` on .NET 10 and 11.
- Search messages in Explorer, page through missing entities in MCP and follow the MassTransit and Wolverine integration guides.

### Changed

- Improved throughput for transactions, forwarding, topic routing and SQLite writes.
- **Back up SQLite before upgrading from 0.2.0.** Startup migrates message bodies to a separate table. Rollback requires the pre-upgrade backup. See the [upgrade notes](docs/release-notes/0.3.0.md#upgrade-notes).

### Fixed

- Preserve delivery attempts on unclaimed AMQP transfers and handle .NET decimal and DateTimeOffset properties consistently in SQL routing.
- Enforce exclusive SQLite writer access across hosts and preserve session delivery order after restart.

## [0.3.0-preview.2](https://github.com/tombiddulph/servicebus-lite/releases/tag/v0.3.0-preview.2)

### Added

- The .NET tool can start the broker with a [read-only terminal dashboard](docs/dotnet-tool.md#terminal-dashboard) using `servicebus-lite --tui`. Browse queues, topics and subscriptions, watch recent activity and inspect messages and dead letters.

## [0.3.0-preview.1](https://github.com/tombiddulph/servicebus-lite/releases/tag/v0.3.0-preview.1)

### Added

- `ServiceBusLite.Testcontainers` NuGet package targeting `.NET 10` (LTS) and
  `.NET 11`, depending only on `Testcontainers` and defaulting to
  `ghcr.io/tombiddulph/servicebus-lite:0.3.0-preview.1` with dynamic loopback AMQP
  and HTTP administration ports, `/health` readiness checks and `Config.json` seeding.
- Cursor-based pagination for `get_missing_entities` in `ServiceBusLite.Mcp`
  (`includeResolved`, `limit`, `cursor`, `totalCount`, `unresolvedCount` and
  truncation flags).
- Scoped and incremental local management metrics (`LocalMetricsQuery` with entity
  scope and `SinceUtc`), inline entity counts (`EntityQuery.IncludeCounts`),
  in-place UTF-8 message body and property search (`IMessageSearch`), and inline
  custom property columns on Explorer message summary pages.
- Isolated .NET messaging framework integration suites and compatibility guides for
  MassTransit `8.5.13` and Wolverine `6.68.4`, plus documented NServiceBus
  prerequisites.

### Changed

- Aspire defaults `AddServiceBusLite` to
  `ghcr.io/tombiddulph/servicebus-lite:0.3.0-preview.1`, `AddServiceBusLiteTool`
  resolves `ServiceBusLite@0.3.0-preview.1`, and `ServiceBusLiteBuilder` defaults
  to `DefaultImageTag = "0.3.0-preview.1"`.
- SQLite persistence separates message bodies into `queue_message_payloads`
  (automatically migrating legacy inline `queue_messages.payload` blobs on startup
  and dropping the unused `ix_queue_messages_state` index), coordinates in-process
  write transactions across `QueueMetadataStore` and `SqliteQueueStore` with
  `PRAGMA busy_timeout=5000` configured ahead of WAL setup, and batches scheduled
  activations, TTL and lock expiry, multi-credit AMQP delivery, lock renewals,
  forwarding drains, dead-letter redrives and dirty-tracked activity flushes.
- Replaced full-queue cloning on transactions and topology reloads with an
  incremental copy-on-write undo journal across `MessageQueue` and
  `DuplicateHistory`, raised default `MaxOutboundInFlight` to `10,000` with
  re-entrancy-guarded `ReceiveAndDelete` delivery, lossless unsent batch rollback
  and opportunistic inbound send coalescing, added unlocked-session, per-session
  and message-state queue indexes, pre-compiled `TopicRoutingIndex` equality
  buckets with zero-allocation filter evaluation and exact-case collision fallback,
  instance-scoped `RoutingVersion` forwarding tracking with indexed
  `QueueMetadataStore` forwarding graphs, and multiplexed async local management
  IPC in `Explorer.Host`.

### Fixed

- Preserve delivery attempts when an AMQP receiver returns a transfer between
  batch receives. This prevents unclaimed Wolverine replies from reaching the
  dead-letter queue before the caller can receive them.
- Evaluate `.NET` SDK `decimal` (`decimal128` scale `0–28`) and `DateTimeOffset`
  (`com.microsoft:datetime-offset` UTC ticks) application properties consistently
  across live SQL routing and `preview_routing`.
- Share the exclusive `<database>.lock` SQLite writer lease across standalone,
  `ServiceBusLite.Testing` and in-process Aspire hosts; recover unlocked SQLite
  session deliveries in sequence order after restart; preserve live queues when a
  SQLite snapshot restore fails; and persist `AutoDeleteOnIdle` activity across
  abrupt SQLite restarts while honouring `SERVICEBUSLITE_SQLITE_SYNCHRONOUS`.
- Apply `Config.json` reloads atomically against final forwarding routes while
  locking newly registered entities during backlog drains, re-verify transaction
  forwarding closures after lock acquisition, keep branched forwarding paths
  independent, validate scheduled enqueue times before staging, roll back
  intermediate in-memory duplicate history when a forwarded move inserts zero
  messages, and prevent retrying scheduled topic deliveries from delaying due
  messages on other topics.
- Enforce FIFO ordering between pipelined sender `TRANSFER(txn-id)` frames and
  `$coordinator` `Discharge` requests, drain clean peer `DETACH` inbound transfers,
  wake sleeping receivers when retrieved deferred `PeekLock` messages expire, fix
  administration and delete/restore lock ordering, enforce local management
  deadlines and concurrency slots without oversized metric frames, decouple
  `ServiceBusLite.Testing` flow tracking from diagnostic ring-buffer eviction, and
  record Prometheus `/metrics` counters and durations from standalone startup.

### Compatibility

- `ServiceBusLite.Testcontainers` binds loopback host ports on local Docker daemons
  and requires a loopback `Hostname` for host-side HTTP administration (or
  `SERVICEBUSLITE_ADMIN_ALIAS` on a shared Docker network). `.NET` SDK `decimal`
  values outside 96-bit scale `0–28` and invalid `DateTimeOffset` ticks remain
  opaque for ordering and equality. See [compatibility](docs/compatibility.md),
  [filters](docs/filters.md) and [framework integrations](docs/integrations/index.md).

### Upgrade notes

- Stop clients, AppHosts, containers, Explorer, MCP and brokers, and back up each
  SQLite database together with its `-wal` and `-shm` sidecars before upgrading.
  `0.3.0-preview.1` automatically migrates inline payloads to
  `queue_message_payloads` on startup; rolling back to `0.2.0` requires restoring
  the pre-upgrade SQLite backup.
- Pin matching `0.3.0-preview.1` versions across `ServiceBusLite`,
  `ServiceBusLite.Mcp`, `ServiceBusLite.Aspire.Hosting`, `ServiceBusLite.Testing`,
  `ServiceBusLite.Testcontainers`, container images, native archives and Explorer.
  Dispose `ServiceBusLiteHost` instances before reopening the same SQLite
  `DatabasePath`. See the [release notes](docs/release-notes/0.3.0-preview.1.md).

### Documentation

- Added the [Testcontainers guide](docs/testcontainers.md), [configuration reference](docs/configuration.md)
  and [.NET messaging framework compatibility matrix](docs/integrations/index.md),
  added Bash/PowerShell command tabs, and standardised documentation on British
  English.

## [0.2.0](https://github.com/tombiddulph/servicebus-lite/releases/tag/v0.2.0)

### Added

- Read-only `ServiceBusLite.Mcp` .NET 11 tool over stdio, with bounded diagnostics
  for namespace and entity inspection, message peeks and searches, dead-letter
  delivery attempts, SQL routing explanations and recursive forwarding previews,
  cross-entity message traces, lifecycle evidence, waiting entities, missing-entity
  startup diagnostics, metrics and activity.
- Named process-local snapshots and destructive restore, opt-in fault injection,
  opt-in `Config.json` hot reload and editing, and standalone opt-in manual broker
  clock mode for deterministic TTL, schedule and lock testing.
- Offline `servicebus-lite validate Config.json`, with `--json` diagnostics for CI.
- Explorer application dependency graph and filters, receiver counts and available
  credit, waiting entities, dead-letter delivery history, cross-entity traces and
  lifecycle evidence, SQL predicate explanations in routing previews, session IDs in
  the composer, and confirmed advances to manual-clock deadlines.
- Batch message deletion, queue/topic/subscription `AutoDeleteOnIdle`,
  transactional settlement on session receivers, expanded SQL filters and actions,
  and accepted and validated partition metadata.
- Opt-in AMQP over WebSockets at `/$servicebus/websocket` on the administration
  listener.
- Bundled Explorer container image for Aspire container `.WithManagementUi()`, MCP
  discovery of live Aspire tool brokers by AppHost directory and resource, and
  companion waiting for its own management channel.
- `ServiceBusLite.Testing` additions: message assertions and inspection, message-flow
  tracing, scoped flow recording and baseline comparison, opt-in JSON event shape
  comparison, reusable deterministic fault scenarios, `AssertJourneyAsync`,
  `RoutingContractComparer`, broker recovery tests and an opt-in SDK compatibility
  matrix.

### Changed

- Cross-SDK administration, error mapping and settlement compatibility, including
  Java and Go HTTPS administration on port 443, broader Python and JavaScript
  administration coverage, and MassTransit provisioning without the
  `AutoDeleteOnIdle = TimeSpan.MaxValue` override.
- Aspire defaults `AddServiceBusLite` to
  `ghcr.io/tombiddulph/servicebus-lite:0.2.0` and `AddServiceBusLiteTool` to
  `ServiceBusLite@0.2.0`; container `.WithManagementUi()` selects the bundled
  Explorer image, and each AppHost run gets a fresh tool management instance.
- Expanded SQL filters and actions and enforced finite `AutoDeleteOnIdle`; partition
  metadata is accepted and validated without simulating partitioned storage.

### Fixed

- .NET SDK settlement, rule, scheduling and administration conformance; expose
  active, deferred and scheduled message state and preserve `DeadLetterSource` on
  dead-letter forwarding; recheck queue deadlines after early timer wake-ups.

### Compatibility

- AMQP over WebSockets is opt-in and WSS requires a trusted certificate. Partitioned
  entities remain compatibility metadata only. Java HTTPS administration requires
  port 443 and Go uses HTTPS. See [compatibility](docs/compatibility.md) and
  [filters](docs/filters.md).
- Retained trace and dead-letter history is bounded in memory per broker run and
  trace cursors are invalidated by restarts or eviction. Manual clock mode is
  in-memory only and rejects SQLite. Snapshots and fault rules are process-local and
  reset on restart. Configuration watching and editing remain opt-in. MCP is
  read-only and limited to the same-user local management channel. Azure comparisons
  are opt-in and Azure Standard/Premium remain unverified.

### Upgrade notes

- Stop clients, Explorer, MCP, AppHosts and brokers. Back up SQLite databases with
  their WAL sidecars and allow the broker to create its `.lock` file; use fresh
  storage or a backup across schema changes. Review [SQL filters and actions](docs/filters.md)
  and validate configurations with `servicebus-lite validate Config.json --json`.
- Update the broker, Explorer, MCP tool, Aspire and Testing packages, and pinned
  images together to `0.2.0`; rebuild applications and test projects against
  `0.2.0`. See the [release notes](docs/release-notes/0.2.0.md) for installation,
  Aspire, MCP availability and migration, compatibility and rollback guidance.
- Aspire assigns a new management instance per run, so replace saved instance names
  with `--apphost "/absolute/path/to/AppHost" --resource <name>` or use
  `--instance <management-instance>` for a specific live run. Container
  `.WithManagementUi()` now pulls the separately published
  `ghcr.io/tombiddulph/servicebus-lite-explorer:0.2.0` image and exposes its loopback
  UI; pass `false` to stay headless.
- `ServiceBusLite.Mcp` is now a separately published stable package on NuGet.org.
  Host brokers require `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true` and the same OS
  user; the headless broker image does not include MCP. Use the optional bundled
  Explorer container for container-local MCP via `docker exec`.
- Configuration watching, editing, fault injection, manual clock mode and AMQP over
  WebSockets are opt-in and off by default. Snapshot restore is destructive and
  snapshots are not a backup. If upgrading from 0.1.0 or earlier, apply the
  [0.1.1 upgrade notes](docs/release-notes/0.1.1.md) first.

### Documentation

- Added configuration validation, manual clock, message journey assertions,
  dependency graph and local recovery guides; documented MCP, Aspire migration,
  compatibility and release workflows.

## [0.2.0-preview.4](https://github.com/tombiddulph/servicebus-lite/releases/tag/v0.2.0-preview.4)

### Added

- Offline `servicebus-lite validate Config.json`, with `--json` for CI.
- MCP trace summaries and pagination, lifecycle evidence, SQL predicate explanations
  and forwarding analysis in routing previews.
- Explorer application dependency graph and confirmed advances to manual clock deadlines.
- Aspire management discovery for MCP, scoped message journey assertions and routing
  contract comparisons in `ServiceBusLite.Testing`.
- Broker recovery tests and an opt-in SDK compatibility matrix.

### Changed

- Aspire now assigns a fresh management instance per run. Explorer waits for the
  selected broker during startup. See the [upgrade notes](docs/release-notes/0.2.0-preview.4.md#upgrade-notes).

## [0.2.0-preview.3](https://github.com/tombiddulph/servicebus-lite/releases/tag/v0.2.0-preview.3)

### Added

- Dead-letter delivery attempts and settlement drill-down in Explorer and read-only
  MCP (`inspect_dead_letter_attempts`), distinguishing original deliveries from
  later redrives and flagging missing or evicted history without inferring causes
  from delivery count alone.
- Cross-entity message tracing in Explorer and MCP (`trace_message`) across topic
  copies, forwarding hops, settlements, and correlated or W3C-traced sends.
- Receiver counts, available credit, and waiting entities reporting in Explorer
  and MCP (`list_waiting_entities`), plus startup missing-entity diagnostics
  (`get_missing_entities`).
- Optional recursive routing preview across chained forwarding hops in Explorer
  and MCP (`preview_routing` with `recursive=true`).
- Opt-in standalone manual broker clock mode for deterministic TTL, schedule, and
  lock-expiry testing.
- `ServiceBusLite.Testing` additions: scoped message-flow recording and baseline
  comparison, opt-in JSON event shape comparison, and reusable deterministic fault
  scenarios.

See the [release notes](docs/release-notes/0.2.0-preview.3.md) for installation and upgrade instructions.

## [0.2.0-preview.2](https://github.com/tombiddulph/servicebus-lite/releases/tag/v0.2.0-preview.2)

### Added

- First NuGet release of the read-only [MCP tool](docs/mcp.md).
- Bundled Explorer container for Aspire `WithManagementUi()` on GHCR.
- Opt-in [AMQP over WebSockets](docs/compatibility.md#amqp-over-websockets).

See the [release notes](docs/release-notes/0.2.0-preview.2.md) for installation and upgrade instructions.

## [0.2.0-preview.1](https://github.com/tombiddulph/servicebus-lite/releases/tag/v0.2.0-preview.1)

### Added

- Named process-local snapshots and destructive restore in Explorer; opt-in fault
  injection for resilience testing; and opt-in Config.json hot reload and editing.
- Testing assertions, message inspection and message-flow tracing; session IDs
  in the Explorer message composer.
- Source-only [MCP host](docs/mcp.md) with ten bounded, read-only diagnostics
  tools over the local management channel; no MCP package is included in the
  standard release.
- Batch message deletion, queue/topic/subscription AutoDeleteOnIdle, session
  receiver transactional settlement, and expanded SQL filters and actions.

### Changed

- Accept partitioning metadata and validate partition keys for compatibility;
  this does not implement partitioned storage.
- Improve cross-SDK administration, error mapping and settlement compatibility,
  including Java and Go HTTPS administration on port 443.

### Fixed

- Correct .NET SDK settlement, rule, scheduling and administration behavior;
  expose message state for active, deferred and scheduled messages and preserve
  dead-letter source on forwarding.
- Recheck queue deadlines after early timer wake-ups.

### Compatibility

- See [compatibility](docs/compatibility.md) for SDK coverage and limits and
  [filters](docs/filters.md) for supported SQL expressions.

### Upgrade notes

- Stop brokers and back up SQLite databases and WAL sidecars before upgrading;
  update the tool, Aspire package, image and Explorer together. Config editing,
  hot reload and fault injection are opt-in. Snapshot restore replaces state.
- See the [release notes](docs/release-notes/0.2.0-preview.1.md) for installation,
  compatibility and rollback guidance.

## [0.1.1](https://github.com/tombiddulph/servicebus-lite/releases/tag/v0.1.1) - 2026-12-24

Published from [commit `d0e827e`](https://github.com/tombiddulph/servicebus-lite/commit/d0e827e766025ec3ecebe424aad72398605c6bc7).

### Added

- Standalone macOS broker for Apple Silicon (`osx-arm64`).
  Download `servicebus-lite-0.1.1-osx-arm64.tar.gz` and keep the bundled
  SQLite library beside the executable. See the
  [release notes](docs/release-notes/0.1.1.md).

### Changed

- `AddServiceBusLite` defaults to `ghcr.io/tombiddulph/servicebus-lite:0.1.1`,
  and `AddServiceBusLiteTool` resolves `ServiceBusLite@0.1.1`.

### Fixed

- SQL filters and actions match property names case-insensitively and accept
  quoted identifiers and signed numbers. Numeric comparisons preserve precision,
  `LIKE` supports `ESCAPE`, and successive `SET` clauses see earlier updates.
- Sends with a past or default `ScheduledEnqueueTime` now route and forward
  immediately. For these sends and past `ScheduleMessageAsync` requests,
  TTL starts when the broker accepts the message.
- `AddServiceBusLiteTool` with `.WithManagementUi(true)` starts on macOS and Linux:
  the broker no longer redirects the Unix domain socket temp root into its deep
  per-run directory, so the local management pipe binds within the macOS
  `sockaddr_un.sun_path` limit and stays reachable from Explorer and other host clients.

### Compatibility

- On Intel Macs, continue to use the .NET tool or Docker.

### Upgrade notes

- Review [SQL rules](docs/filters.md) for reserved property names that now
  require quoting and `LIKE` patterns that rely on implicit backslash escaping.
- Update the .NET tool, Aspire package and Explorer together so the default image
  tag and management channel match.
- Stop the broker and back up SQLite files with their WAL sidecars before
  upgrading; the broker needs to create a `.lock` file beside the database.

## [0.1.0](https://github.com/tombiddulph/servicebus-lite/releases/tag/v0.1.0) - 2026-12-24

### Added

- The .NET administration client can read the local namespace name and
  live queue, subscription and topic counts, including in list responses.
- Instance-scoped local management pipes (`SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE`)
  allow multiple host-process brokers and Explorer instances per OS user.
- `ServiceBusLite.Aspire.Hosting` adds `.WithLocalImage(tag)` for local Docker
  builds, `WithDataBindMount`, `WithOperationLogs`, full fluent topology
  properties, TypeScript-exported `withSimpleCorrelationRule`,
  `WaitFor(entity)`, live Atom entity counts, and **Pause Receives** /
  **Resume** dashboard commands, and expands `AddServiceBusLiteTool` with
  optional NuGet resolution, fluent topology, `WithConfigFile`, `WithDataPath`,
  `WithDiagnostics`, `WithOperationLogs`, and companion Explorer launching.
- Source-only repository modules (`<ProjectReference>`, not published to NuGet):
  `ServiceBusLite.Aspire.Hosting.Azure` (`.RunAsServiceBusLite()` run-mode
  adapter for `AddAzureServiceBus`) and `ServiceBusLite.Aspire.Hosting.InProcess`
  (`AddInProcessServiceBusLite` with companion Explorer,
  `AdvanceServiceBusTime`, and `ResetServiceBusAsync`).
- [Native downloads](docs/native-binaries.md) include standalone brokers for Windows and Linux
  (x64 and Arm64) and a separate Explorer archive. On macOS, use the .NET tool or Docker.
  See the [release notes](docs/release-notes/0.1.0.md).

### Changed

- The headless container now runs a .NET 11 Native AOT broker. The managed
  tool and embedded host share its Microsoft.Azure.Amqp implementation.
- Explorer and its JSON API run in a separate managed process on port 5301.
  The broker still serves health and Atom administration on port 5300.
- `AddServiceBusLite` now defaults to `ghcr.io/tombiddulph/servicebus-lite:0.1.0`
  (`ImagePullPolicy.Missing`) instead of `servicebus-lite:local`
  (`ImagePullPolicy.Never`), and container `.WithManagementUi()` /
  `.WithExplorerLink()` no longer expose Explorer dashboard links.

### Fixed

- Scheduling and cancellation reject receive-only subscription addresses.
- Explorer releases management connections when removal reviews close.

### Upgrade notes

- Remove `SERVICEBUSLITE_UI_ENABLED=true`. To use Explorer, start the broker
  with `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true` (and optional matching
  `SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE`) and launch the
  [Explorer host](docs/management-ui.md) as the same local user. A host
  Explorer cannot connect across a Docker container boundary.
- In Aspire AppHosts running locally built Docker images, add `.WithLocalImage()`
  or replace `.WithImageTag(tag)` with `.WithLocalImage(tag)` so Aspire clears
  the GHCR registry and uses `ImagePullPolicy.Never`; use
  `AddServiceBusLiteTool` with `.WithManagementUi(true, explorerPath)` for a
  host-process broker with companion Explorer.
- Stop the previous broker and back up SQLite data before upgrading. The
  broker needs permission to create a `.lock` file beside the database.

## [0.1.0-preview.2] - 2026-12-23

### Added

- `ServiceBusLite.Testing` starts an isolated broker inside a .NET 11 test
  process. Set `InitialTime` and call `AdvanceTime` to test broker deadlines
  without waiting for wall time.
- Opt-in HTTPS administration (`SERVICEBUSLITE_ADMIN_HTTPS_PEM`).
- Experimental synthetic managed identity for local AMQPS clients using
  `ManagedIdentityCredential` or `DefaultAzureCredential`.

### Compatibility

- Verified MassTransit topology provisioning over HTTPS and added a loopback
  probe for the pinned development version of the Azure Rust SDK.
- Documented Apple Silicon and Docker Desktop ARM64 results and limitations.

### Documentation

- Added the [documentation site](https://tombiddulph.github.io/servicebus-lite/).
  See the [preview.2 release notes](docs/release-notes/0.1.0-preview.2.md)
  for installation, upgrade and rollback instructions.

## [0.1.0-preview.1] - 2026-12-22

### Added

- Exclusive sessions, local transactions, duplicate detection, and ordered
  auto-forwarding. See [docs/scope.md](docs/scope.md#supported-features) for
  supported combinations.
- Optional AMQP TLS and SAS policy validation, Prometheus scraping and redacted
  operation logs.
- Java and Go SDK suites, MassTransit and Azure Functions probes, Testcontainers
  fixtures, and private reset support.
- Local Azure Service Bus emulator with queues, topics, subscriptions, rules,
  batches, scheduling, deferred messages, dead-lettering, and SQLite persistence.
- Offline Explorer, OTLP diagnostics, .NET tool packaging, Aspire 17 integration,
  and Docker image build.
- NuGet package READMEs, Apache-2.0 metadata, and bundled third-party notices
  for the .NET tool, Aspire library, and container image.

### Fixed

- Administration pagination and entity suspension, receiver drain and session
  window handling, and JavaScript SASL handoff.

### Compatibility

- .NET 11 SDK/runtime, `Aspire.Hosting` 17.0.2, and verified SDK smokes with
  `Azure.Messaging.ServiceBus` 7.21.0, Python `azure-servicebus` 7.15.0, and
  JavaScript `@azure/service-bus` 7.10.0.
- Known differences are listed in [docs/compatibility.md](docs/compatibility.md)
  and summarised in the
  [preview release notes](docs/release-notes/0.1.0-preview.1.md).

### Upgrade notes

- This preview has no published predecessor; use fresh local directories and
  synthetic data.
- Stop the broker before moving a SQLite database and its WAL sidecars, and back
  up files before testing another build.
- See [SECURITY.md](SECURITY.md) for local safety limits.

### Documentation

- See [docs/roadmap.md](docs/roadmap.md) for next steps and
  [docs/maintainers/release-runbook.md](docs/maintainers/release-runbook.md) for
  release verification.
