# Release rehearsal and promotion tools

Tools for offline candidate verification (`private_rehearsal.py`), multi-arch container packaging (`multiarch.py`), and registry copy (`copy_image.sh`, `test_copy_image.sh`).

- Policy: [`docs/maintainers/release-policy.md`](../../docs/maintainers/release-policy.md)
- Protected Actions promotion: [`docs/maintainers/release-runbook.md#protected-promotion`](../../docs/maintainers/release-runbook.md#protected-promotion)

## Local rehearsal (`private_rehearsal.py`)

Builds and verifies the five NuGet packages and headless image locally; never publishes, uploads, creates releases, or edits workflows.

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

`self-test` verifies rejection of unsafe staging paths, version/commit/checksum mismatches, missing notices, invalid approvals/config, URL mismatches, failing tests, and unsafe workflow changes. After reviewing edits to any workflow listed in `PROTECTED_WORKFLOW_SHA256` in `private_rehearsal.py`, refresh its UTF-8 LF hash there.

## Release workflow

The `0.2.0` candidate includes six standalone downloads:

- `servicebus-lite-{version}-{rid}.zip` for `win-x64` and `win-arm64`.
- `servicebus-lite-{version}-{rid}.tar.gz` for `linux-x64`, `linux-arm64` and `osx-arm64`.
- `servicebus-lite-{version}-explorer.zip` for the portable managed host.

Each native archive contains `ServiceBusLite.Native` (`.exe` on Windows) and the matching SQLite library. Run the extracted Explorer separately with `dotnet ServiceBusLite.Explorer.Host.dll` on ASP.NET Core 11.

The [Release workflow](../../.github/workflows/nuget.yml) uses `ci_inputs.py`
to collect the managed output and native archives from trusted `main` pushes.
`prepare` runs `qualify.py` to dispatch and follow both Integration suites in
parallel with candidate assembly. After candidate approval, the seven-day
release artifact is publicly downloadable. `publish` consumes that prepared
artifact. `rehearse` remains a dry run. `SHA256SUMS` covers all 16 other
assets (17 total with MCP and Testcontainers). See the [runbook](../../docs/maintainers/release-runbook.md)
for approval and expiry rules.

`downloads.release_rids(version)` controls the required Native AOT jobs and archive inventory. For `0.1.0` only, the four Linux and Windows jobs must pass in a single `main` push at the candidate SHA; the macOS CI job can remain queued. Other versions require all five platforms, including the successful `Retrieve hybrid macOS archive` job and verified `native-osx-arm64` artifact.

On Actions, `private_rehearsal.py prepare --managed <directory> --multi <directory>`
uses the downloaded package feed, Explorer publish tree and the AMD64 manifest
from the candidate index. It checks the same layers, configuration and notices
as the release image. Keep the independent root Dockerfile build in the OCI
integration lane and in the default offline command above.

`recover` can finish an interrupted publication using only the original approved artifact at the same `main` SHA. It requires a fresh owner dispatch and separate approvals; see [interrupted registry publication](../../docs/maintainers/release-runbook.md#interrupted-registry-publication).

## Local staging layout

- `artifacts/` — `ServiceBusLite.<version>.nupkg`, `ServiceBusLite.Aspire.Hosting.<version>.nupkg`, `ServiceBusLite.Testing.<version>.nupkg`, `ServiceBusLite.Mcp.<version>.nupkg`, `ServiceBusLite.Testcontainers.<version>.nupkg`, `servicebus-lite-<version>.oci.tar`
- `inventories/` — package/archive entries, metadata, dependency licences, OCI labels/layers
- `notices/` — `*.NOTICE.txt` files and `notice-report.json`
- `provenance.json`, `release-notes.md`, `checksums.sha256` — commit/artefact manifest (`publicationAuthorized: false`) and SHA-256 index
- `approvals/*.json`, `evidence/tests.json` — optional operator-supplied gate inputs

## MCP tool package

The optional read-only MCP server is a separate `ServiceBusLite.Mcp` .NET tool
(`servicebus-lite-mcp`). Starting with `0.2.0-preview.2`, it travels through the
same managed feed, verification and release approvals as the other packages.
Its dependencies and notices are tracked in
[`THIRD-PARTY-NOTICES.md`](../../THIRD-PARTY-NOTICES.md) and verified by the
Test workflow's notice check and the `mcp-package` smoke job on Linux and
Windows.

For a local manual release check:

```sh
dotnet restore src/ServiceBusLite.Mcp/ServiceBusLite.Mcp.csproj
python3 tools/release/generate_notices.py --check --mcp-assets src/ServiceBusLite.Mcp/obj/project.assets.json
version=$(dotnet msbuild src/ServiceBusLite.Mcp/ServiceBusLite.Mcp.csproj -getProperty:PackageVersion)
python3 tools/release/mcp_tool.py pack --feed /tmp/sbl-mcp-feed --work /tmp/sbl-mcp-work --version "$version"
python3 tools/release/mcp_tool.py verify \
  --package "/tmp/sbl-mcp-feed/ServiceBusLite.Mcp.$version.nupkg" --version "$version"
bash .github/scripts/mcp-package-smoke.sh
```

`mcp_tool.py` verifies package metadata (`Apache-2.0`, README, `DotnetTool`
settings), root `README.md`/`LICENSE`/`THIRD-PARTY-NOTICES.md` content, required
payload entries, forbidden broker/Explorer payloads and, when
`--broker-package` is supplied, that the existing broker package remains free of
MCP dependencies. `mcp-package-smoke.sh` packs both tools to a local feed,
installs them into isolated directories, and runs the MCP test suite against
the installed command and real broker (including billing, Explorer and restart
tests when present). On trusted public `main`, the private hybrid coordinator
can invoke the stable no-argument macOS arm64 wrapper
`.github/scripts/mcp-macos-smoke.sh` to run the same steps alongside Native AOT.
No hosted macOS runner is used.

## Testcontainers package

`ServiceBusLite.Testcontainers` is the fifth lockstep-versioned NuGet package
published to NuGet.org and GitHub Packages alongside `ServiceBusLite`,
`ServiceBusLite.Aspire.Hosting`, `ServiceBusLite.Testing`, and
`ServiceBusLite.Mcp`, and attached as
`ServiceBusLite.Testcontainers.<version>.nupkg` on GitHub Releases (covered by
`SHA256SUMS`).

It targets `net11.0;net10.0`, depends only on `Testcontainers` (`4.17.0`), and
pins `DefaultImageTag` in
`src/ServiceBusLite.Testcontainers/ServiceBusLiteBuilder.cs`. `preview_edits.py`
bumps `DefaultImageTag` automatically when preparing a preview, and
`private_rehearsal.py` verifies it matches the candidate version alongside the
package metadata, `lib/net10.0` and `lib/net11.0` assemblies, root notices, and
licence inventory.

The `testcontainers` Integration lane
(`dotnet run --file tests/integration.cs -c Release -- testcontainers`) packs or
stages the package (supporting `reuse` via `SERVICEBUSLITE_CI_INPUTS`), inspects
the `.nupkg`, builds the local broker OCI image, runs
`tests/testcontainers/ServiceBusLite.Testcontainers.IntegrationTests.csproj`
against the packed `.nupkg`, and executes `tests/testcontainers/run-packed.sh`.
It runs in both `all` (`x64`) and `arm64` qualification lanes.

## Offline approval and test evidence schemas

Supply the trusted URL map outside both checkout and staging via `--approval-record-config` or `SBL_APPROVAL_RECORD_CONFIG` (missing/malformed fails closed):

```json
{
  "format": "servicebus-lite-approval-record-config/v1",
  "records": {
    "nuget-tool": "https://tracker.example/private-records/123",
    "nuget-aspire": "https://tracker.example/private-records/123",
    "nuget-testing": "https://tracker.example/private-records/123",
    "nuget-mcp": "https://tracker.example/private-records/123",
    "nuget-testcontainers": "https://tracker.example/private-records/123",
    "oci-image": "https://tracker.example/private-records/123"
  }
}
```

All six destinations require exact HTTPS URLs without credentials or whitespace.

- **Approval files (`approvals/*.json`):** One per destination (`nuget-tool`, `nuget-aspire`, `nuget-testing`, `nuget-mcp`, `nuget-testcontainers`, `oci-image`) with `format: "servicebus-lite-release-approval/v1"`, `destination`, `artifact` (exact filename), `version`, `commit`, `artifact_sha256`, `owner`, `decision: "approved"`, `record_url` (exact match to configured URL), and ISO `approved_at`.
- **Test evidence (`evidence/tests.json`):** `format: "servicebus-lite-test-evidence/v1"`, `commit`, `status: "passed"`, `exit_code: 0`, positive integer `passed`, `failed: 0`, `command`, and `recorded_at`.

## Multi-platform image build and copy

Download both `candidate-linux-x64` and `candidate-linux-arm64` artifacts from the same clean commit into a `native` directory, retaining the per-artifact subdirectories and checksum sidecars. Build and verify the two-platform OCI archive via Docker Buildx without pushing:

```sh
stage="$HOME/servicebus-lite-multi-$(git rev-parse HEAD)"
python3 tools/release/multiarch.py build "$stage" --candidates "$HOME/native"
python3 tools/release/multiarch.py verify "$stage" --candidates "$HOME/native"
```

`multiarch.py` assembles the images from the native archives using the pinned Dockerfile runtime without running a compiler or emulating ARM64. It verifies that both broker and SQLite binaries match the tested archives byte for byte, checks the licences and runtime layout, and records digests in `multiarch.json`. The index contains exactly two manifests without Buildx attestations. The chiseled runtime stage may not contain a shell, `dotnet`, or managed or debug runtime files. `copy_image.sh` pushes a verified index to a live registry; test it offline with `test_copy_image.sh`.
