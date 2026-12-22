# Release policy

The [source visibility checklist](public-source.md) is separate from artifact
release approval. Use the [protected Actions workflow](#protected-promotion)
for prereleases. GitHub records the owner dispatch and environment approvals.
Keep sensitive evidence outside this repository. The optional local rehearsal gate requires an explicit trusted approval-record
configuration mapping each destination to its exact record URL. If that
configuration is missing or invalid, or an approval's `record_url` does not
exactly match it, the gate fails closed. After any repository migration, update
and verify the configuration before accepting evidence from the new location.

This policy applies to the private rehearsal and any future publication tracked by
[the roadmap](roadmap.md). It does not authorize publishing. Preview gates,
release evidence and license decisions use private release records configured
explicitly for the rehearsal.

## Version policy

ServiceBus Lite uses Semantic Versioning 2.0.0 for all three distribution
artifacts:

- .NET tool package `ServiceBusLite`
- Aspire NuGet package `ServiceBusLite.Aspire.Hosting`
- OCI image `servicebus-lite`

The tool and Aspire packages share their `PackageVersion` in their project files;
the Dockerfile `org.opencontainers.image.version` label must match them. The .NET
tool `PackageVersion` is the candidate version. All three artifacts are built
from one clean commit and must carry that exact version. Do not version the
image, tool and Aspire package independently.

While the project is pre-1.0, releases use `0.MINOR.PATCH` and previews use
`0.MINOR.PATCH-preview.N` (the first candidate is `0.1.0-preview.1`). A breaking
change may bump the minor version with an explicit **Upgrade notes** entry. A
patch release contains compatible fixes. Preview increments are for a new
candidate that changes artifacts or release notes. Build metadata is not used
to distinguish published artifacts. A stable or public release requires a
separate, recorded release-owner decision.

Run the private rehearsal after the version bump and before requesting approval:

```sh
staging="${TMPDIR:-/tmp}/sbl-dry-private-$(date +%Y%m%d-%H%M%S)-$$"
python3 tools/release/private_rehearsal.py rehearse --staging "$staging" \
  --approval-record-config /path/to/private/approval-records.json
```

Staging must be a new directory path whose parent already exists. Preparation
creates it with mode `0700` and rejects existing paths, symlinks (including a
symlinked parent component), paths inside the repository and repository
ancestors. It never deletes or overwrites existing user paths; use a fresh
unique path for each run. NuGet package signature verification remains enabled.
The rehearsal writes only to the new private staging directory. It never creates
a GitHub release, uploads a package or image, pushes a registry tag, or edits
workflows, secrets or visibility.

## Changelog and release notes

`CHANGELOG.md` is the running record. Use an `## [Unreleased]` section and, for
each release candidate, a version heading. Categories are `Added`, `Changed`,
`Fixed`, `Security`, `Compatibility`, `Upgrade notes` and `Documentation`.
Describe user-visible behaviour and link relevant public issues when available;
do not include payloads, credentials, lock tokens, local paths or private data.
Release notes are drafted in `docs/release-notes/<version>.md` with summary,
artifacts, checksums and provenance references, upgrade notes, known
compatibility differences, rollback and outstanding approvals. The staging rehearsal adds the exact
candidate SHA and artifact SHA-256 values; the committed draft does not claim a
release date or approval.

## Release cadence and decision criteria

There is no calendar cadence or promised date. Releases are event-driven. A
preview candidate is considered only when all of these are true:

1. The candidate commit is clean, tested and recorded with exact SHA, versions,
   platforms and evidence in the private release record.
2. Required Test workflow checks pass: Release build with warnings as errors,
   .NET unit/conformance tests and Python, JavaScript, Java and Go SDK checks.
3. Required Integration lanes pass for the changed scope: browser safety and
   manual accessibility, OCI persistence/negative version checks, and Aspire
   isolated AppHosts. Record skips and outstanding follow-ups explicitly.
4. `python3 tools/release/private_rehearsal.py verify` passes along with
   the negative cases, distribution notice checks and multi-platform verification.
   Actions requires separate environment approvals. The offline `gate` command
   tests the private record format. Negative cases must reject mismatched versions,
   missing approvals, missing or invalid approval-record configuration,
   inexact approval record URLs, failing tests, missing notices and checksum
   tampering.
5. License expressions, required notices, base image/runtime terms and package
   contents have a recorded release-owner decision in the private release
   record. Standalone and Aspire decisions stay separate.
6. Review the preview prerequisites and record any outstanding items in the
   private release record. No publication is authorized until the corresponding
   release owner records approval.

## Artifacts, checksums, inventories, notices and provenance

The private rehearsal verifies all three artifacts from one commit:

- **Checksums**: `checksums.sha256` covers every staged artifact, inventory,
  notice file, provenance file and release note; unexpected or missing files
  fail verification.
- **Inventories**: package file inventory, nuspec metadata, dependency/license
  inventory and OCI archive/layer/label inventory must match the artifact bytes.
  Forbidden runtime data, build files and prerelease dependencies fail.
- **Notices**: generated `notices/*.NOTICE.txt` files must cover every
  dependency and resolved license. Both NuGet packages must include a README,
  `LICENSE`, `THIRD-PARTY-NOTICES.md` and Apache-2.0 metadata. Check the
  same licence and notices under `/app` in the final image filesystem.
  Verify the OCI revision against the candidate SHA and review the pinned
  base image and runtime terms separately for each architecture.
- **Provenance**: records the clean candidate commit/tree, version, build SDK,
  input file hashes, artifact hashes and `publicationAuthorized: false`. It is
  local evidence, not a hosted attestation or signature.
- **Workflow safety**: PR and ordinary push workflows must remain read-only with
  no publication commands, registry login, secrets or write permissions. The
  verifier rejects publication patterns if a workflow changes.

The OCI archive is built from the repository root Dockerfile with
`docker build --pull=false` using a unique local tag, saved with `docker save`,
and removed with scoped cleanup of only that tag. If the pinned base images are
not available in the local Docker/BuildKit cache the build fails closed; no
substitute image is built. Dependency restore is allowed during the Dockerfile
build, but no registry pull, upload, release creation or publication occurs.
The rehearsal inspects the saved archive but does not run the container smoke
suite, so the full Test/Integration lanes, manual accessibility checks and
owner approvals remain required.

## NuGet trusted publishing

Configure [NuGet trusted publishing](https://www.nuget.org/account/trustedpublishing)
for GitHub owner `tombiddulph`, repository `servicebus-lite`, workflow filename
`nuget.yml` and environment `nuget`. Include the environment in the policy.
Limit new package and version permissions to `ServiceBusLite` and
`ServiceBusLite.Aspire.Hosting`, one ID per line in **Glob Patterns and Packages**.
Leave unrelated permissions unchecked. After
initial publication, restrict permissions to new versions of the owned IDs.

Store the policy creator's NuGet profile name in the `nuget` environment
secret `NUGET_USER`. Never store a password or API key. Allow only the `main`
branch, require the repository owner's review and disable administrator bypass.
Self-review is enabled for the sole maintainer.

The owner can dispatch **Preview release** on `main`
with `login` mode. Only the login job runs. It requests
`id-token: write` and runs the pinned NuGet login action without checkout,
build or upload. The temporary key expires after one hour. Authentication
does not establish package ownership or authorize a release.

## Registry mirrors

Use **Verify registry access** on `main` for one destination at a time.
Require owner review in each environment and disable administrator bypass.

| Environment | Destination | Authentication check |
|---|---|---|
| `github-packages` | Both NuGet packages at `https://nuget.pkg.github.com/tombiddulph/index.json` | Read the service index with the job token. |
| `ghcr` | `ghcr.io/tombiddulph/servicebus-lite` | Sign in with the job token. |
| `dockerhub` | `docker.io/tombiddulph/servicebus-lite` | Use environment variable `DOCKERHUB_USERNAME` and environment secret `DOCKERHUB_TOKEN`. |

GitHub registry checks request only `packages: read`. For a personal Docker Hub
account, use a short-lived token with read and write access for publication.
Delete access is unnecessary. Enter it directly
in GitHub environment settings. Never commit credentials or send them in chat.
For a Docker Team or Business organization, review an
[OIDC connection](https://docs.docker.com/security/authentication/oidc-connections/)
before changing the workflow. These checks do not verify write access.

Review and approve each mirror separately before enabling any uploads.
The three artifact approvals below do not grant permission for additional
registries. Record the exact namespace, package ID or image digest, visibility
and approval for each destination in the private release record.

## Optional offline approval rehearsal

Each destination has its own approval file supplied by the release owner outside
version control (normally in the private staging `approvals/` directory, ignored
by verification unless explicitly supplied). The rehearsal never creates these
files and no approval exists by default. Each file is JSON with format
`servicebus-lite-release-approval/v1` and must include:

- `destination`: one of `nuget-tool`, `nuget-aspire`, `oci-image`
- `artifact`: exact artifact filename
- `version`, `commit`, `artifact_sha256`: must match the staged candidate
- `owner`: the approving release owner
- `decision`: `approved`
- `record_url`: exact trusted URL configured for that destination
- `approved_at`: ISO date/time

Supply the trusted URL configuration explicitly for `gate` and `rehearse` with
`--approval-record-config PATH` or `SBL_APPROVAL_RECORD_CONFIG`. The configuration
file lives outside version control and has format
`servicebus-lite-approval-record-config/v1`:

```json
{
  "format": "servicebus-lite-approval-record-config/v1",
  "records": {
    "nuget-tool": "https://tracker.example/private-records/123",
    "nuget-aspire": "https://tracker.example/private-records/123",
    "oci-image": "https://tracker.example/private-records/123"
  }
}
```

All three destinations are required, each value must be an exact HTTPS URL
without credentials or whitespace, and unknown or missing destinations fail
closed. Each approval's `record_url` must equal the configured URL for its
destination exactly; substring matches, wrapped query URLs and obsolete URLs
are rejected. Missing or malformed configuration blocks the gate before any
approval can be accepted. No real approval records or private URLs belong in this
repository.

The gate requires one distinct approval for each destination; extra, duplicate,
malformed or mismatched records fail. Test evidence is a separate
`evidence/tests.json` file with format `servicebus-lite-test-evidence/v1`,
candidate commit, `status: passed`, `exit_code: 0`, positive `passed`, zero
`failed`, command and timestamp.

## Protected promotion

The owner runs [Preview release](../.github/workflows/nuget.yml) from `main`.
PRs and ordinary pushes cannot publish. This workflow uses GitHub environment
reviews instead of offline approval files, SSH signatures or temporary URLs.

1. Wait for **Test** on the merged SHA. Run **Integration** with `all` and
   `arm64` on the same SHA. The release workflow checks all 13 jobs, the
   current `main` commit and the absence of an existing version tag.
2. Run the default `rehearse` mode. It builds and checks the NuGet packages,
   notices, OCI image, two-platform index, checksums and release notes.
   It ends without uploading artifacts, creating a tag or using registry credentials.
3. Review the [release checklist](release.md), rights, manual accessibility
   evidence and `docs/release-notes/<version>.github.md`. Check that immutable
   releases are still enabled in repository settings. The Actions token cannot
   read this admin setting. Select `publish`, enter the exact prerelease
   version without `v` and confirm the checks. Approving `release-candidate`
   authorizes a **publicly downloadable** Actions artifact retained for seven
   days. Only the eight release files are included.
4. Review the new build's SHA and checksums. Approve each intended environment:
   `nuget`, `github-packages`, `dockerhub` and `ghcr`. Both NuGet feeds get
   the tool and Aspire library. Both image registries get the same OCI index.
   Every job downloads the same artifact ID, verifies the checksum file against
   the build job output and checks the exact file set. It never rebuilds.
   Avoid external writers during the release: checking for an existing image
   tag cannot prevent another writer racing the copy.
5. After all six uploads succeed, verify registry visibility and consumer
   access. Approve `github-release` only if immutable releases remain enabled.
   This final job creates `v<version>` at the tested SHA, opens a draft,
   attaches the packages, multi-platform archive, index report, licence,
   notices, release notes and `SHA256SUMS`, and verifies GitHub's asset digests.
   It publishes a prerelease without marking it latest, then checks the tag,
   assets and `immutable` flag. This final check cannot undo publication.
6. If any step fails, inspect the destination, tag and draft before recovery.
   A failed workflow can leave published packages, a tag or a partial draft.
   Do not retry automatically or overwrite existing versions. Preserve the
   evidence and use a new version for corrections to published assets.

## Upgrade notes and known compatibility differences

Include these in every release note and update them for each candidate:

- **Upgrade notes**: preview versions have no published predecessor. Stop the
  broker before moving or backing up SQLite files and their WAL sidecars; use
  fresh storage or restore a backup when changing storage schema or build.
  Pin the exact tool version, Aspire package version and image digest together.
- **Known compatibility differences**: plaintext AMQP/TCP on loopback by default
  (no WebSockets or TLS/SAS validation), Explorer opt-in in containers with host
  and origin checks, documented SQL filter/action limits, no fixed quota
  ceilings, SQLite persistence versus in-memory mode, no sessions or duplicate
  detection, and best-effort Java/Go coverage. See
  [compatibility.md](compatibility.md) for the verified matrix and deviations.

## Rollback procedure

This repository has no published release yet; rollback applies to local
candidates now and future published versions later.

1. Stop the affected broker instance and any AppHost or container clients.
2. Record the failed version, candidate commit, artifact SHA-256 values and
   observed failure; preserve the staging evidence and logs (redacted) in the
   private release record.
3. Restore the previous known-good local artifact: install the previous pinned
   tool/Aspire version from its trusted local feed, or run the previous image by
   its recorded digest. Do not retag or overwrite an approved version.
4. Restore SQLite storage from the backup taken before upgrade if the old build
   cannot read it; keep database and WAL sidecars together. For future published
   artifacts, the release owner marks the bad version deprecated/unlisted where
   the destination supports it without deleting evidence, documents the
   replacement version and checksum, and records the rollback in the private
   release record.
5. If a destination was not affected, leave its separate approval/artifact
   untouched. Decisions for the .NET tool, Aspire package and OCI image remain
   separate.
