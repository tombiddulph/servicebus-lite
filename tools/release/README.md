# Private release rehearsal

Local private verification for release candidates. This directory contains no
publish, promotion, release-creation or registry-upload command and never edits
workflows, secrets or repository visibility. Nothing here authorizes public
release.

Run from the repository root on a clean commit with a local .NET 11 SDK, Docker
and the local NuGet cache (`~/.nuget/packages`, or
`SBL_OFFLINE_NUGET_SOURCE=/path/to/cache`). NuGet package signature verification
remains enabled. Direct .NET builds use only that local source (under a Linux
network namespace when available). The OCI build uses the repository root
Dockerfile with `docker build --pull=false` and allows dependency restore; no
registry pull, upload or publication occurs.

Staging must be a **new** directory path whose parent already exists. `prepare`
creates it with mode `0700`, rejects existing paths, symlinks (including a
symlinked parent), paths inside the repository and repository ancestors, and
never deletes or overwrites an existing user path. Use a fresh unique path for
every rehearsal; do not reuse or point at a sentinel directory.

```sh
staging="${TMPDIR:-/tmp}/sbl-dry-private-$(date +%Y%m%d-%H%M%S)-$$"
python3 tools/release/private_rehearsal.py rehearse --staging "$staging" \
  --approval-record-config /path/to/private/approval-records.json
```

Keep the configuration outside both the checkout and staging. For a dry run
without a trusted record, omit `--approval-record-config`. The artifact checks
still run and the promotion gate stays blocked. The tool checks the exact URL
offline; the release owner must independently verify the decision at that URL.

`rehearse` prepares private staging, verifies the candidate, runs negative
verification cases, then evaluates the promotion gate. It exits non-zero while
required approvals, candidate test evidence or distribution notices are
missing; that is expected for a rehearsal and is not a publication attempt.

Individual stages:

```sh
python3 tools/release/private_rehearsal.py prepare --staging "$staging"
python3 tools/release/private_rehearsal.py verify --staging "$staging"
python3 tools/release/private_rehearsal.py self-test --staging "$staging"
python3 tools/release/private_rehearsal.py gate --staging "$staging" \
  --approval-record-config /path/to/private/approval-records.json
```

The promotion gate requires an explicit trusted approval record configuration
outside version control, supplied with `--approval-record-config` or the
`SBL_APPROVAL_RECORD_CONFIG` environment variable. The configuration is absent
by default, and missing or invalid configuration makes the gate fail closed. The
JSON file has this shape:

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

Each destination requires an exact HTTPS URL without credentials or whitespace.
Every approval's `record_url` must exactly equal the configured URL for its
destination; substrings, query-string wrappers and obsolete URLs are rejected.
Do not commit private record URLs or real approvals.

`self-test` checks rejection of mismatched versions, checksum tampering,
mismatched commit, missing notices, missing approvals, missing or invalid
approval record configuration, approval URL substring/mismatch attempts,
missing/failing tests and workflow publication attempts, and confirms the
PR and push workflows remain read-only. Credential access is limited to the
reviewed [NuGet login](../../.github/workflows/nuget.yml) and
[registry checks](../../.github/workflows/registries.yml).
After reviewing changes to its triggers, permissions, environment, action
pin and steps, refresh the corresponding `LOGIN_WORKFLOW_SHA256` entry in `private_rehearsal.py` using
the SHA-256 of the UTF-8 file with LF line endings.

## Private staging layout

- `artifacts/`: `ServiceBusLite.<version>.nupkg`,
  `ServiceBusLite.Aspire.Hosting.<version>.nupkg`,
  `servicebus-lite-<version>.oci.tar`
- `inventories/`: package/archive entries, metadata, dependencies/licenses and
  OCI labels/layers
- `notices/`: generated third-party notice inventories and `notice-report.json`
- `provenance.json`: clean commit/tree, versions, input hashes, artifact hashes,
  build environment and `publicationAuthorized: false`
- `release-notes.md`: draft notes plus generated candidate artifact table
- `checksums.sha256`: SHA-256 for the staged artifacts and metadata
- optional `approvals/*.json` and `evidence/tests.json` supplied for gate checks

Approval and test evidence schemas and the manual promotion boundary are
documented in [docs/release-policy.md](../../docs/release-policy.md).

## Local build boundaries

The OCI archive is built from the repository root Dockerfile with
`docker build --pull=false` using a unique local tag, saved with `docker save`,
then cleaned up by removing only that tag. If the pinned base images are absent
from the local Docker/BuildKit cache, the build fails closed. Dependency
restore is allowed during the Dockerfile build; no registry pull, upload,
release creation or publication occurs. The rehearsal inspects the saved archive
but does not run the container smoke suite, and does not replace the full
Test/Integration lanes, manual accessibility checks, license decisions or owner
approvals.
