# Changelog

Format: keep a changelog-style entries with an `Unreleased` section followed by
released versions. Each version heading is `## [<version>] - <date>` (or `Unreleased`)
and uses the categories `Added`, `Changed`, `Fixed`, `Security`, `Compatibility`,
`Upgrade notes` and `Documentation`. See [release policy](docs/release-policy.md).
Unreleased entries describe work merged on `main`; a published release is created
only after the approvals described in the policy and #147.

## [Unreleased]

### Added

- Exclusive sessions, local transactions, duplicate detection and ordered forwarding (#15–18). See [scope](docs/scope.md#available-post-mvp-features) for supported combinations.
- Optional AMQP TLS and SAS policy validation, Prometheus scraping and redacted operation logs (#19, #20, #189).
- Java and Go SDK checks, MassTransit and Functions probes, Testcontainers fixtures and private reset (#181–186).

- Private offline release rehearsal and artifact verification in `tools/release/private_rehearsal.py`, covering version consistency, checksums, inventories, generated notice coverage, provenance, release notes, workflow publication safety, new-only `0700` staging path guards (existing/symlink/repository paths rejected without deletion), NuGet signature verification and negative verification cases (#192).
- Version policy, release decision criteria, rollback procedure, upgrade notes and draft preview release notes (#192).

### Fixed

- Administration pagination and entity suspension (#175–177), receiver drain and session window handling (#219, #221), and JavaScript SASL handoff (#215).

### Documentation

- Document separate release-owner approvals and manual promotion for the .NET tool, Aspire NuGet package and OCI image (#192).

## [0.1.0-preview.1] - Unreleased

### Added

- Local Azure Service Bus emulator with queues, topics, subscriptions, rules, batches, scheduling, deferred messages, dead-lettering and SQLite persistence.
- Offline Explorer, OTLP diagnostics, .NET tool packaging, Aspire 17 integration and Docker image build.
- Local release checks for the .NET tool, Aspire NuGet package and OCI image from one commit (#147, #152).
- Private release rehearsal, version policy, changelog and draft release notes (#192).

### Compatibility

- .NET 11 SDK/runtime, `Aspire.Hosting` 17.0.2, and verified SDK smokes with `Azure.Messaging.ServiceBus` 7.21.0, Python `azure-servicebus` 7.15.0 and JavaScript `@azure/service-bus` 7.10.0.
- Known compatibility differences are listed in [docs/compatibility.md](docs/compatibility.md) and summarized in the [preview release notes](docs/release-notes/0.1.0-preview.1.md).

### Upgrade notes

- This preview has no published predecessor. Use fresh local directories and synthetic data.
- Stop the broker before moving a SQLite database and its WAL sidecars; back up the files before trying another build.
- Do not use this preview for production or publicly exposed listeners.

### Documentation

- See [docs/roadmap.md](docs/roadmap.md) for priorities and [docs/release.md](docs/release.md) for local evidence.
