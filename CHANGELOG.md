# Changelog

Unreleased entries describe work merged on `main`; published releases follow
[docs/maintainers/release-policy.md](docs/maintainers/release-policy.md).

## [Unreleased]

### Added

- Exclusive sessions, local transactions, duplicate detection, and ordered
  auto-forwarding. See [docs/scope.md](docs/scope.md#supported-features) for
  supported combinations.
- Optional AMQP TLS and SAS policy validation, opt-in HTTPS administration
  (`SERVICEBUSLITE_ADMIN_HTTPS_PEM`), Prometheus scraping, and redacted
  operation logs.
- `ServiceBusLite.Testing` for isolated in-process .NET integration tests with
  dynamic loopback ports and deterministic manual broker time (`InitialTime` and
  `AdvanceTime`).
- Java and Go SDK suites, MassTransit and Azure Functions probes, Testcontainers
  fixtures, and private reset support.
- Automated offline release rehearsal and artefact verification in
  `tools/release/private_rehearsal.py`.

### Fixed

- Administration pagination and entity suspension, receiver drain and session
  window handling, and JavaScript SASL handoff.

### Documentation

- Documented separate release-owner approvals and manual promotion for the .NET
  tool, Aspire NuGet package, and OCI image.

## [0.1.0-preview.1] - Unreleased

### Added

- Local Azure Service Bus emulator with queues, topics, subscriptions, rules,
  batches, scheduling, deferred messages, dead-lettering, and SQLite persistence.
- Offline Explorer, OTLP diagnostics, .NET tool packaging, Aspire 17 integration,
  and Docker image build.
- NuGet package READMEs, Apache-2.0 metadata, and bundled third-party notices
  for the .NET tool, Aspire library, and container image.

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
