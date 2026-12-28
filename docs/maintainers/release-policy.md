# Release policy

This document defines versioning, changelog, approval, and rollback policy for Service Bus Lite. Public release promotion is governed by GitHub Environment approvals in the [release runbook](release-runbook.md#protected-promotion). Offline candidate verification and local gate rehearsal are provided by [`tools/release/private_rehearsal.py`](../../tools/release/README.md).

## Versioning policy

The six registry artefacts and all GitHub Release downloads share one Semantic Versioning 2.0.0 version built from a single clean commit. Registry artefacts:

- .NET tool package `ServiceBusLite` (`PackageVersion`)
- Aspire NuGet package `ServiceBusLite.Aspire.Hosting` (`PackageVersion`)
- Embedded host NuGet package `ServiceBusLite.Testing` (`PackageVersion`)
- Read-only MCP .NET tool `ServiceBusLite.Mcp` (`PackageVersion`, starting with `0.2.0-preview.2`)
- Testcontainers NuGet package `ServiceBusLite.Testcontainers` (`PackageVersion`, targets `net11.0;net10.0`, depends only on `Testcontainers`, pins `DefaultImageTag`)
- Headless Native AOT OCI image `servicebus-lite` (`org.opencontainers.image.version` label)

The `0.1.1` GitHub Release adds an Apple Silicon broker to the `0.1.0`
downloads without changing registry destinations:

- `servicebus-lite-{version}-{rid}.zip` for `win-x64` and `win-arm64`.
- `servicebus-lite-{version}-{rid}.tar.gz` for `linux-x64`, `linux-arm64` and `osx-arm64`.
- `servicebus-lite-{version}-explorer.zip` for the portable managed host.

Each native archive pairs `ServiceBusLite.Native` (`.exe` on Windows) with its
platform SQLite library. Keep Explorer separate from every broker distribution.

Do not version these artefacts independently. Pre-1.0 releases use `0.MINOR.PATCH` (starting at `0.1.0`) and previews use `0.MINOR.PATCH-preview.N` (starting at `0.1.0-preview.1`); previews remain supported. Breaking changes may increment `MINOR` with an explicit **Upgrade notes** entry; patches carry compatible fixes; new candidates increment the preview number. Build metadata is never used to distinguish published artefacts. A stable `0.MINOR.PATCH` GitHub Release publishes with `prerelease: false` and `make_latest: true` and stays immutable; previews remain non-latest prereleases. Docker images always use the exact version tag and omit `:latest`. Promoting to a stable release requires a separate recorded release-owner decision.

## Changelog and release notes

- Maintain [`CHANGELOG.md`](../../CHANGELOG.md) with an `## [Unreleased]` section and one heading per release candidate using categories: `Added`, `Changed`, `Fixed`, `Security`, `Compatibility`, `Upgrade notes`, and `Documentation`. Describe user-visible behaviour only; omit payloads, credentials, lock tokens, and local paths.
- Draft release notes in `docs/release-notes/<version>.md` covering summary, artefacts, checksum/provenance references, upgrade notes, known compatibility differences, rollback, and approval status. Committed drafts do not claim a release date or approval; staging adds the candidate SHA and artefact SHA-256 digests.

## Release cadence and criteria

Releases are event-driven with no promised calendar dates. A release candidate is eligible only when all of the following hold:

1. **Clean candidate:** Built from one clean commit with matching versions across registry artefacts and downloads.
2. **Test workflow green:** Release build (`-warnaserror`), .NET unit and conformance suites, and Python, JavaScript, Java, Go and Rust SDK checks pass.
3. **Integration and Native AOT green:** Browser safety, manual accessibility, OCI persistence and negative version checks, Aspire isolated AppHosts, Testcontainers packed-package and live container checks, and native ARM64 checks pass for the candidate SHA (with any skips recorded explicitly). All distributed broker platforms must pass in one Native AOT `main` push run on that SHA; the macOS archive must come from the successful verified hybrid upload. Only `0.1.0` defers `osx-arm64` due to historical hosted runner capacity, and its macOS CI job remains advisory. Other versions require all five platforms and a successful run.
4. **Offline rehearsal verified:** `private_rehearsal.py verify` and its negative cases pass (rejecting version mismatches, checksum tampering, missing notices, invalid approval config, failing tests, and unsafe workflow changes).
5. **Licensing and notices approved:** Licence expressions (`Apache-2.0`), bundled `LICENSE` / `THIRD-PARTY-NOTICES.md` / `README.md`, base-image terms, and package contents have recorded owner review.
6. **Separate registry approvals:** NuGet.org and GitHub Packages each require one approval covering both .NET tools and the Aspire, Testing, and Testcontainers libraries. Docker Hub and GHCR each require a separate image approval. The final GitHub release requires its own approval after all four registry jobs succeed.

## Artefact, notice, and workflow invariants

- **Checksums and inventories:** Local `checksums.sha256` covers staged artefacts, inventories, notices, provenance and release notes. For `0.1.1`, GitHub Release `SHA256SUMS` covers the other 14 assets, including five native archives and Explorer (15 assets total); with `ServiceBusLite.Mcp` and `ServiceBusLite.Testcontainers` included, `SHA256SUMS` covers the other 16 assets (17 assets total). Verify exact inventories and reject runtime data, unintended build outputs and prerelease dependencies.
- **Licences and notices:** All five NuGet packages declare `Apache-2.0` and ship root `README.md`, `LICENSE`, and `THIRD-PARTY-NOTICES.md`. The OCI image carries matching `LICENSE` and `THIRD-PARTY-NOTICES.md` under `/app` plus the candidate `org.opencontainers.image.revision` label.
- **Provenance:** Local `provenance.json` records commit, tree, versions, SDK, input/artefact hashes, and `publicationAuthorized: false`. It is local evidence, not a hosted attestation.
- **Workflow safety:** Pull requests use read-only permissions. Only manually dispatched promotion and registry-check workflows may access registry credentials. The reviewed Pages workflow can deploy documentation from `main` to the `github-pages` environment. The hybrid reader has read access to private Actions artifacts on trusted `main` only. Review changes to all workflows in `PROTECTED_WORKFLOW_SHA256` before updating their hashes in `private_rehearsal.py`.
- **Build inputs:** Only successful `main` pushes for the candidate commit can supply release packages and native downloads. Preserve the artifact IDs and checksums of the approved preparation through promotion and recovery. An expired or unverifiable input stops preparation. A new preparation requires a fresh approval.

For staging directory guards, offline build boundaries, and the optional offline approval-record JSON schema, see [`tools/release/README.md`](../../tools/release/README.md).

## Upgrade notes and compatibility differences

Every release note must include current upgrade guidance and compatibility notes:

- **Upgrade notes:** Stop the broker before moving or backing up SQLite databases (keep `.db` and WAL sidecars together). Pin matching tool, Aspire package, Testcontainers package, and image digest versions. Use fresh storage or restore a backup across schema changes.
- **Known compatibility differences:** Plaintext AMQP/TCP on loopback by default (optional local TLS/SAS and WebSockets; HTTP administration unauthenticated), separate same-user Explorer with host/origin checks, documented SQL filter/action limits, no fixed quota ceilings, opt-in SQLite durability, and best-effort Java/Go coverage. See [compatibility.md](../compatibility.md) for the verified matrix, sessions, transactions, duplicate detection, and forwarding limits.

## Rollback procedure

1. Stop affected broker instances, AppHosts, and container clients.
2. Record the failed version, commit SHA, artefact SHA-256 digests, and redacted failure logs.
3. Restore the previous known-good pinned packages, image digest or matching broker and Explorer installations. Never retag or overwrite a published version; issue a new version for fixes.
4. Restore the pre-upgrade SQLite backup (with WAL sidecars) if the older build cannot read the store.
5. Where a registry supports it, unlist or deprecate the faulty version without deleting audit evidence. Keep unaffected destinations untouched.
