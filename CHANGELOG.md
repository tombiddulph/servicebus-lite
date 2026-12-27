# Changelog

Unreleased entries describe work merged on `main`; published releases follow
[docs/maintainers/release-policy.md](docs/maintainers/release-policy.md).

## [Unreleased]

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
