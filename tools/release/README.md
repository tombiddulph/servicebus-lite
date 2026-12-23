# Release rehearsal and promotion tools

Tools for offline candidate verification (`private_rehearsal.py`), multi-arch container packaging (`multiarch.py`), and registry copy (`copy_image.sh`, `test_copy_image.sh`).

- Policy: [`docs/maintainers/release-policy.md`](../../docs/maintainers/release-policy.md)
- Protected Actions promotion: [`docs/maintainers/release-runbook.md#protected-promotion`](../../docs/maintainers/release-runbook.md#protected-promotion)

## Local rehearsal (`private_rehearsal.py`)

Builds and verifies all four candidate artefacts offline; never publishes, uploads, creates releases, or edits workflows.

**Prerequisites:** Clean git tree, .NET 11 SDK, Docker, and local NuGet cache (`~/.nuget/packages` or `SBL_OFFLINE_NUGET_SOURCE`). Direct .NET builds run offline (`unshare -n` on Linux where available) with NuGet signature verification enabled. The OCI archive builds the strict Native AOT broker from the root `Dockerfile` using `docker build --pull=false` (failing closed if cached base images are absent; dependency restore allowed), saves a tar, and removes only its temporary tag. Rehearsal also publishes the separate managed Explorer host to verify its offline assets and broker boundary; it is not added to the four release destinations. Rehearsal does not replace Test/Integration lanes, container smoke tests, or manual accessibility checks.

**Staging path guards:** `--staging` must be a **new** path with an existing parent. `prepare` creates it with mode `0700`, rejects existing paths, symlinks (including symlinked parents), repository paths, and repository ancestors, and never deletes or overwrites user paths.

```sh
staging="${TMPDIR:-/tmp}/sbl-dry-private-$(date +%Y%m%d-%H%M%S)-$$"
python3 tools/release/private_rehearsal.py rehearse --staging "$staging" \
  --approval-record-config /path/to/private/approval-records.json
```

Omit `--approval-record-config` for a dry run (artefact checks run; the gate stays blocked). `rehearse` exits non-zero until approvals, test evidence, and notices are present. Individual stages:

```sh
python3 tools/release/private_rehearsal.py prepare --staging "$staging"
python3 tools/release/private_rehearsal.py verify --staging "$staging"
python3 tools/release/private_rehearsal.py self-test --staging "$staging"
python3 tools/release/private_rehearsal.py gate --staging "$staging" \
  --approval-record-config /path/to/private/approval-records.json
```

`self-test` verifies rejection of unsafe staging paths, version/commit/checksum mismatches, missing notices, invalid approvals/config, URL mismatches, failing tests, and unsafe workflow changes. After reviewing edits to [`docs.yml`](../../.github/workflows/docs.yml), [`nuget.yml`](../../.github/workflows/nuget.yml), or [`registries.yml`](../../.github/workflows/registries.yml), refresh the workflow’s UTF-8 LF hash in `PROTECTED_WORKFLOW_SHA256` inside `private_rehearsal.py`.

## Staging layout

- `artifacts/` — `ServiceBusLite.<version>.nupkg`, `ServiceBusLite.Aspire.Hosting.<version>.nupkg`, `ServiceBusLite.Testing.<version>.nupkg`, `servicebus-lite-<version>.oci.tar`
- `inventories/` — package/archive entries, metadata, dependency licences, OCI labels/layers
- `notices/` — `*.NOTICE.txt` files and `notice-report.json`
- `provenance.json`, `release-notes.md`, `checksums.sha256` — commit/artefact manifest (`publicationAuthorized: false`) and SHA-256 index
- `approvals/*.json`, `evidence/tests.json` — optional operator-supplied gate inputs

## Offline approval and test evidence schemas

Supply the trusted URL map outside both checkout and staging via `--approval-record-config` or `SBL_APPROVAL_RECORD_CONFIG` (missing/malformed fails closed):

```json
{
  "format": "servicebus-lite-approval-record-config/v1",
  "records": {
    "nuget-tool": "https://tracker.example/private-records/123",
    "nuget-aspire": "https://tracker.example/private-records/123",
    "nuget-testing": "https://tracker.example/private-records/123",
    "oci-image": "https://tracker.example/private-records/123"
  }
}
```

All four destinations require exact HTTPS URLs without credentials or whitespace.

- **Approval files (`approvals/*.json`):** One per destination (`nuget-tool`, `nuget-aspire`, `nuget-testing`, `oci-image`) with `format: "servicebus-lite-release-approval/v1"`, `destination`, `artifact` (exact filename), `version`, `commit`, `artifact_sha256`, `owner`, `decision: "approved"`, `record_url` (exact match to configured URL), and ISO `approved_at`.
- **Test evidence (`evidence/tests.json`):** `format: "servicebus-lite-test-evidence/v1"`, `commit`, `status: "passed"`, `exit_code: 0`, positive integer `passed`, `failed: 0`, `command`, and `recorded_at`.

## Multi-platform image build and copy

Build and verify a two-platform (`linux/amd64` + `linux/arm64`) OCI archive via Docker Buildx without pushing:

```sh
stage="$HOME/servicebus-lite-multi-$(git rev-parse HEAD)"
python3 tools/release/multiarch.py build "$stage"
python3 tools/release/multiarch.py verify "$stage"
```

`multiarch.py` builds and verifies native AOT images for `linux/amd64` and `linux/arm64`, omits Buildx attestations (exactly two manifests), requires each image to contain only `/app/ServiceBusLite.Native`, `/app/libe_sqlite3.so`, `/app/LICENSE` and `/app/THIRD-PARTY-NOTICES.md` with matching ELF architectures, and records digests in `multiarch.json`. The chiseled-extra runtime stage may not contain a shell, `dotnet`, or managed or debug runtime files. `copy_image.sh` pushes a verified index to a live registry; test it offline with `test_copy_image.sh`.
