# Release policy

The [source visibility checklist](public-source.md) is separate from artifact
release approval. Approval records belong in the private release record outside
this repository. The rehearsal gate requires an explicit trusted approval-record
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
4. `python3 tools/release/private_rehearsal.py verify` passes and `gate` passes
   only with real separate approvals, passing test evidence and complete
   distribution notices. Negative cases must reject mismatched versions,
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

The owner can dispatch **Registry promotion and NuGet login** on `main`
with the default `login` destination. Only the login job runs. It requests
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

## Separate approvals and manual promotion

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

PRs and ordinary pushes cannot publish. The owner dispatches
[Registry promotion and NuGet login](../.github/workflows/nuget.yml) on `main`
once per approved artifact and registry. Run **Test** on the merged SHA and
dispatch **Integration** with `all` and `arm64` on that same SHA.
Select `check-ci` to verify all 13 jobs without accessing release credentials.
Every promotion checks these results before environment review and again
after receiving the artifact. A changed `main` requires a fresh candidate.

1. Complete the private rehearsal, evidence, owner approvals and rights review
   above. For images, also [build and verify the multi-platform archive](../tools/release/README.md#multi-platform-container-rehearsal).
   Review the two native manifests and distribution index separately. Approval
   for the single-platform rehearsal archive alone cannot authorize the index.
2. From a clean checkout, prepare one statement in a private directory outside
   the repository. The command calls the full private gate. For example:

   ```sh
   umask 077
   python3 tools/release/promotion.py prepare nuget tool \
     --staging "$STAGE" --approval-record-config "$TRUSTED_CONFIG" \
     > "$PRIVATE/approval.json"
   ```

   Choose `nuget` or `github-packages` with `tool` or `aspire`. For `ghcr`
   or `dockerhub`, select `image` and add `--multiarch "$MULTI"`. Use fresh
   filenames for each decision. Stop on a nonzero exit or empty file.
3. Review the exact destination, filename, SHA-256, index, version and commit.
   Only after authorization for that specific upload, the owner signs the
   statement with the project SSH key on the trusted local machine:

   ```sh
   ssh-keygen -Y sign -f "$SIGNING_KEY" -n servicebus-lite-promotion-v1 "$PRIVATE/approval.json"
   ```

   The workflow verifies the public key pinned in `tools/release/promotion.py`.
   Never transfer the private key. A signature authorizes this exact artifact
   until the candidate changes; retain the signature privately.
4. Arrange a temporary private HTTPS download of **only** the approved file.
   Use an expiring, read-only URL without redirects. Hosting is external to
   this repository. In the selected GitHub environment, set `CANDIDATE_URL`
   and `PROMOTION_SIGNATURE` (the entire `.sig` file) as secrets. Never put
   URLs, credentials or private approval records in dispatch inputs. Actions
   artifacts on this public repository are unsuitable for private staging.
5. Dispatch with the destination, artifact, plain file `sha256` and, for images,
   `index` including `sha256:`. Review the pending job and approve only the
   matching SHA and destination. The runner rejects reruns, altered bytes,
   missing signatures and incorrect registry choices. It never rebuilds.
   Packages are pushed individually. Image copies preserve all digests and
   verify the remote index. Only an explicit missing manifest permits copying.
   Serialize external writes too: a tag lookup cannot prevent another writer
   racing the copy. Use immutable tags where available.
6. Record the outcome, verify consumer access and registry visibility, revoke
   the URL and remove both temporary secrets even after failure. Check remote
   state before retrying a partial upload. No workflow creates Git tags or a
   GitHub release. These require separate approval.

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
