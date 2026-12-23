# Release policy

This document defines versioning, changelog, approval, and rollback policy for Service Bus Lite. Public prerelease promotion is governed by GitHub Environment approvals in the [release runbook](release-runbook.md#protected-promotion). Offline candidate verification and local gate rehearsal are provided by [`tools/release/private_rehearsal.py`](../../tools/release/README.md).

## Versioning policy

All four distribution artefacts share one Semantic Versioning 2.0.0 version built from a single clean commit:

- .NET tool package `ServiceBusLite` (`PackageVersion`)
- Aspire NuGet package `ServiceBusLite.Aspire.Hosting` (`PackageVersion`)
- Embedded host NuGet package `ServiceBusLite.Testing` (`PackageVersion`)
- Headless Native AOT OCI image `servicebus-lite` (`org.opencontainers.image.version` label)

Rehearsal also validates the separate managed Explorer publish directory.
Explorer has no approved registry destination. Keep it out of all four
artefacts until a separate distribution decision is recorded.

Do not version these artefacts independently. Pre-1.0 releases use `0.MINOR.PATCH` and previews use `0.MINOR.PATCH-preview.N` (starting at `0.1.0-preview.1`). Breaking changes may increment `MINOR` with an explicit **Upgrade notes** entry; patches carry compatible fixes; new candidates increment the preview number. Build metadata is never used to distinguish published artefacts. Promoting to a stable release requires a separate recorded release-owner decision.

## Changelog and release notes

- Maintain [`CHANGELOG.md`](../../CHANGELOG.md) with an `## [Unreleased]` section and one heading per release candidate using categories: `Added`, `Changed`, `Fixed`, `Security`, `Compatibility`, `Upgrade notes`, and `Documentation`. Describe user-visible behaviour only; omit payloads, credentials, lock tokens, and local paths.
- Draft release notes in `docs/release-notes/<version>.md` covering summary, artefacts, checksum/provenance references, upgrade notes, known compatibility differences, rollback, and approval status. Committed drafts do not claim a release date or approval; staging adds the candidate SHA and artefact SHA-256 digests.

## Release cadence and criteria

Releases are event-driven with no promised calendar dates. A preview candidate is eligible only when all of the following hold:

1. **Clean candidate:** Built from one clean commit with matching versions across all four artefacts.
2. **Test workflow green:** Release build (`-warnaserror`), .NET unit and conformance suites, and Python, JavaScript, Java, Go and Rust SDK checks pass.
3. **Integration lanes green:** Browser safety, manual accessibility, OCI persistence and negative version checks, Aspire isolated AppHosts, and native ARM64 checks pass for the candidate SHA (with any skips recorded explicitly).
4. **Offline rehearsal verified:** `private_rehearsal.py verify` and its negative cases pass (rejecting version mismatches, checksum tampering, missing notices, invalid approval config, failing tests, and unsafe workflow changes).
5. **Licensing and notices approved:** Licence expressions (`Apache-2.0`), bundled `LICENSE` / `THIRD-PARTY-NOTICES.md` / `README.md`, base-image terms, and package contents have recorded owner review.
6. **Separate registry approvals:** NuGet.org and GitHub Packages each require one approval covering the .NET tool, Aspire and Testing packages. Docker Hub and GHCR each require a separate image approval. The final GitHub prerelease requires its own approval after all four registry jobs succeed.

## Artefact, notice, and workflow invariants

- **Checksums and inventories:** Every staged artefact, inventory, notice file, provenance file, and release note is covered by `checksums.sha256`. Package/archive inventories must match exact bytes and contain no runtime data, build outputs, or prerelease dependencies.
- **Licences and notices:** All three NuGet packages declare `Apache-2.0` and ship root `README.md`, `LICENSE`, and `THIRD-PARTY-NOTICES.md`. The OCI image carries matching `LICENSE` and `THIRD-PARTY-NOTICES.md` under `/app` plus the candidate `org.opencontainers.image.revision` label.
- **Provenance:** Local `provenance.json` records commit, tree, versions, SDK, input/artefact hashes, and `publicationAuthorized: false`. It is local evidence, not a hosted attestation.
- **Workflow safety:** Pull requests use read-only permissions. Only manually dispatched promotion and registry-check workflows may access registry credentials. The reviewed Pages workflow can deploy documentation from `main` to the `github-pages` environment. Changes to these three workflows require review and updated hashes in `private_rehearsal.py`.

For staging directory guards, offline build boundaries, and the optional offline approval-record JSON schema, see [`tools/release/README.md`](../../tools/release/README.md).

## Upgrade notes and compatibility differences

Every release note must include current upgrade guidance and compatibility notes:

- **Upgrade notes:** Stop the broker before moving or backing up SQLite databases (keep `.db` and WAL sidecars together). Pin matching tool, Aspire package, and image digest versions. Use fresh storage or restore a backup across schema changes.
- **Known compatibility differences:** Plaintext AMQP/TCP on loopback by default (optional local TLS/SAS; HTTP administration unauthenticated; no WebSockets), separate same-user Explorer with host/origin checks, documented SQL filter/action limits, no fixed quota ceilings, opt-in SQLite durability, and best-effort Java/Go coverage. See [compatibility.md](../compatibility.md) for the verified matrix, sessions, transactions, duplicate detection, and forwarding limits.

## Rollback procedure

1. Stop affected broker instances, AppHosts, and container clients.
2. Record the failed version, commit SHA, artefact SHA-256 digests, and redacted failure logs.
3. Restore the previous known-good pinned tool/Aspire version or image digest. Never retag or overwrite a published version; issue a new version for fixes.
4. Restore the pre-upgrade SQLite backup (with WAL sidecars) if the older build cannot read the store.
5. Where a registry supports it, unlist or deprecate the faulty version without deleting audit evidence. Keep unaffected destinations untouched.
