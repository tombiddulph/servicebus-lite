# Release rehearsal and promotion tools

Tools for offline candidate verification (`private_rehearsal.py`), multi-arch container packaging (`multiarch.py`), and registry copy (`copy_image.sh`, `test_copy_image.sh`).

- Policy: [`docs/maintainers/release-policy.md`](../../docs/maintainers/release-policy.md)
- Protected Actions promotion: [`docs/maintainers/release-runbook.md#protected-promotion`](../../docs/maintainers/release-runbook.md#protected-promotion)

## Local rehearsal (`private_rehearsal.py`)

Builds and verifies the four registry artefacts locally; never publishes, uploads, creates releases, or edits workflows.

**Prerequisites:** Clean git tree, .NET 11 SDK, Docker, and local NuGet cache (`~/.nuget/packages` or `SBL_OFFLINE_NUGET_SOURCE`). Direct .NET builds run offline (`unshare -n` on Linux where available). The OCI archive builds the strict Native AOT broker from the root `Dockerfile` using `docker build --pull=false` (failing closed if cached base images are absent; dependency restore allowed), saves a tar, and removes only its temporary tag. Rehearsal also publishes the separate managed Explorer host to verify its offline assets and broker boundary. Rehearsal does not replace Test/Integration lanes, container smoke tests, or manual accessibility checks.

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

## Release workflow

Stable `0.1.0` adds six downloads to the published preview.2 inventory:

- `servicebus-lite-{version}-{rid}.zip` for `win-x64` and `win-arm64`.
- `servicebus-lite-{version}-{rid}.tar.gz` for `osx-arm64`, `linux-x64` and `linux-arm64`.
- `servicebus-lite-{version}-explorer.zip` for the portable managed host.

Each native archive contains `ServiceBusLite.Native` (`.exe` on Windows) and the matching SQLite library. Run the extracted Explorer separately with `dotnet ServiceBusLite.Explorer.Host.dll` on ASP.NET Core 11.

The [Release workflow](../../.github/workflows/nuget.yml) uploads temporary native Actions artifacts in both `rehearse` and `publish` (one-day retention). Only `publish` stages the complete seven-day Actions artifact, promotes to NuGet.org, GitHub Packages, Docker Hub and GHCR, and creates the GitHub Release after approvals. The six new downloads go only to the GitHub Release. Its `SHA256SUMS` covers all 14 other assets (15 total). Release preflight (`promotion.py preflight`) and every registry `verify` step require a successful `main` push run of the [Native AOT workflow](../../.github/workflows/native-aot.yml) with all five RID jobs (`linux-x64`, `linux-arm64`, `osx-arm64`, `win-x64`, `win-arm64`) at the candidate SHA, in addition to the existing Test and manual Integration requirements.

`recover` can finish an interrupted publication using only the original approved artifact at the same `main` SHA. It requires a fresh owner dispatch and separate approvals; see [interrupted registry publication](../../docs/maintainers/release-runbook.md#interrupted-registry-publication).

## Local staging layout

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

Download both `candidate-linux-x64` and `candidate-linux-arm64` artifacts from the same clean commit into a `native` directory, retaining the per-artifact subdirectories and checksum sidecars. Build and verify the two-platform OCI archive via Docker Buildx without pushing:

```sh
stage="$HOME/servicebus-lite-multi-$(git rev-parse HEAD)"
python3 tools/release/multiarch.py build "$stage" --candidates "$HOME/native"
python3 tools/release/multiarch.py verify "$stage" --candidates "$HOME/native"
```

`multiarch.py` assembles the images from the native archives using the pinned Dockerfile runtime without running a compiler or emulating ARM64. It verifies that both broker and SQLite binaries match the tested archives byte for byte, checks the licences and runtime layout, and records digests in `multiarch.json`. The index contains exactly two manifests without Buildx attestations. The chiseled runtime stage may not contain a shell, `dotnet`, or managed or debug runtime files. `copy_image.sh` pushes a verified index to a live registry; test it offline with `test_copy_image.sh`.
