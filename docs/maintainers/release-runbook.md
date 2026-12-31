# Release runbook

Operational procedures for verifying, promoting, and maintaining releases. For versioning, approval rules, and rollback policy, see [release-policy.md](release-policy.md). For local CI lane commands, see [`.github/scripts/README.md`](../../.github/scripts/README.md).

## NuGet trusted publishing

Configure [NuGet trusted publishing](https://www.nuget.org/account/trustedpublishing) for GitHub owner `tombiddulph`, repository `servicebus-lite`, workflow `nuget.yml`, and environment `nuget`:

- Scope **Glob Patterns and Packages** to `ServiceBusLite`, `ServiceBusLite.Aspire.Hosting`, `ServiceBusLite.Testing`, `ServiceBusLite.Mcp` and `ServiceBusLite.Testcontainers` (one ID per line). Before the first public release that publishes `ServiceBusLite.Testcontainers`, ensure the policy allows initial publication of `ServiceBusLite.Testcontainers` (for example via the `ServiceBusLite.*` glob and initial-publication setting), then lock the policy back to new versions of existing owned package IDs once `ServiceBusLite.Testcontainers` is owned on NuGet.org — matching the pattern used for `ServiceBusLite.Mcp`.
- Store the policy creator's NuGet profile name in the `nuget` environment secret `NUGET_USER` (never a password or API key).
- Restrict the `nuget` environment to `main`, require owner review (self-review enabled for sole maintainer), and disable administrator bypass.
- Test authentication by dispatching **Release** on `main` in `login` mode. It requests `id-token: write` without checkout, build, or upload, and issues a one-hour temporary key. Authentication alone does not establish package ownership or authorise a release.

## Optional Explorer image

After publishing an immutable GitHub release that includes `Dockerfile.explorer`,
dispatch [Explorer image](../../.github/workflows/explorer-image.yml) on `main`.
Enter its version without the `v` prefix. An empty version runs smoke tests only.
The workflow resolves the released commit, builds and tests on native Linux
AMD64 and ARM64 runners, and requires `ghcr` approval to publish the tested
images as `ghcr.io/tombiddulph/servicebus-lite-explorer:<version>`. It refuses
to overwrite an existing version. This is a separate publication from the
headless broker release. Check package visibility on first publication and
verify an anonymous pull on both platforms before announcing availability.

## Registry mirrors

Run **Verify registry access** ([`registries.yml`](../../.github/workflows/registries.yml)) on `main` for one destination at a time. Require owner review and disable administrator bypass on each environment.

| Environment | Destination | Authentication check |
|---|---|---|
| `github-packages` | `https://nuget.pkg.github.com/tombiddulph/index.json` | Reads service index using job token (`packages: read`). |
| `ghcr` | `ghcr.io/tombiddulph/servicebus-lite` | Signs in with job token (`packages: read`). |
| `dockerhub` | `docker.io/tombiddulph/servicebus-lite` | Uses `DOCKERHUB_USERNAME` env var and `DOCKERHUB_TOKEN` secret. |

For personal Docker Hub accounts, use a short-lived read/write token (no delete scope) entered directly in GitHub environment settings; for Team/Business organisations, evaluate Docker [OIDC connections](https://docs.docker.com/security/authentication/oidc-connections/). Each mirror requires separate approval and recorded namespace, ID/digest, and visibility before enabling uploads.

## Hybrid archive setup

The private coordinator and public Native AOT workflow must agree on the
handoff before enabling the disposable Mac for release builds.

1. Review and merge the private archive workflow first. Record its full
   `main` commit SHA. Confirm that the disposable builder is trusted for
   release binaries and that the Mac is running the reviewed coordinator.
2. Create the `hybrid-reader` environment in the public repository. Restrict
   it to the `main` branch, excluding tags. Configure three environment
   secrets: `HYBRID_REPOSITORY` (owner/repository), `HYBRID_REVISION` (the
   reviewed private commit) and `HYBRID_ACTIONS_READ` (a short-lived
   credential scoped to Actions read on the private repository only).
   Keep the credential in the environment, outside the repository and Mac.
3. Verify the first owner merge on `main`. The Linux reader must find one
   archive tied to the exact public SHA and Native AOT push run. Check the
   archive digest and the `native-osx-arm64` upload. Rotate the revision pin
   after reviewing any private workflow update.

The private archive expires after one day. The public `main` push retains
`managed` and the five `native-<rid>` artifacts for three days. These files
are publicly downloadable CI outputs. The protected candidate contains the
complete distribution, including the image and checksums, for seven days.
Do not put credentials or test data in any of these files.

If a handoff is missing or unverifiable, stop and investigate. A successful
status alone cannot supply a binary. There is no hosted macOS fallback: when
the standby Mac is off or does not claim a `main` push before the routing
deadline, the macOS job is skipped and no `native-osx-arm64` artifact is
produced, so that commit cannot supply a macOS release archive. Start the
standby watcher and retry **Check macOS availability** and its dependent jobs
for that push before preparation. The owner may retry **Test** or **Native
AOT** before preparation. Each artifact must have been created during its
successful producer job. Keep the push runs fixed throughout preparation and
promotion. For expired inputs, produce fresh trusted builds and qualify the
new candidate before promotion.

### Retry macOS after an unclaimed or failed hybrid push

For a merged `main` commit that includes hybrid retry support, start the
updated standby watcher and wait for its ready signal. Once the push run
finishes, retry **Check macOS availability** and its dependent jobs for a push
that was skipped or failed before a verified archive was produced. This
preserves successful Linux and Windows builds. Retrying just the macOS job
skips the routing decision.

```sh
gh run view <run-id> --json jobs --jq '.jobs[] | select(.name == "Check macOS availability") | .databaseId'
gh run rerun <run-id> --job <databaseId>
```

The retry must be initiated by the repository owner on the current `main`
push. Each attempt requires its own status and archive for the exact push SHA
and run attempt. If the private approval discovers the runner is unavailable
after posting `pending`, it publishes a trusted `macOS / hybrid` status with
the distinct description `Skipped: ` plus the exact run-and-attempt status
description; public routing returns `skip` even after pending and never treats
that status as a successful build. A fresh hybrid failure or error fails the
macOS job; an unclaimed attempt is skipped and cannot supply a release archive.
Older commits retain their original workflow.

## Prepare a preview PR

Use this step for a new public preview of the five packages, broker image
and downloads. Choose the intended stable version, e.g. `0.2.0`. Leave off
the `v` and `-preview.N`. The MCP server ships as a separate .NET tool
(`ServiceBusLite.Mcp`), and `ServiceBusLite.Testcontainers` ships in lockstep
with `DefaultImageTag` pinned to the same version.

The repository's workflow token needs read access to each of the five
GitHub NuGet packages and the GHCR image. Check each package's Actions
access if discovery fails. If repository settings prevent Actions from
creating PRs, leave `dry_run` enabled and use [local preparation](#local-preparation)
for the PR. Resolve open PRs changing the central version first.

Before opening or merging a preview version-bump PR, check whether container
(`Dockerfile*`), Aspire, Testcontainers, or framework integration (`samples/*`,
`tests/masstransit/*`, `tests/wolverine/*`, `tests/integration.cs`) paths have
changed on `main` since the last green **Integration** run. If any of those
paths changed, dispatch **Integration** (`lane=all` and `lane=arm64`) on `main`
first so `main` is proven release-ready before cutting and merging the preview
PR (`docs/testing.md` embedded consumer snippets via `tests/embedded/run.sh`
and path-filtered Explorer Playwright UI checks already run automatically in
**Test**).

1. Run [preview preparation](../../.github/workflows/preview.yml) from
   `main` as the repository owner with `dry_run` enabled. Inspect the
   proposed version, source commit and diff. The dry run reserves no number.
2. To request a PR, repeat with `dry_run` disabled. Review the new proposal
   against the dry run: another merge or publication may have changed it.
   GitHub signs the commit through `createCommitOnBranch`. The workflow
   checks the verified signature, staged tree, parent and remote branch head
   before opening the PR. If verification fails, inspect the run-specific
   branch before retrying with a fresh dispatch. Never merge an unsigned commit.
   Stop on a conflicting PR or incomplete upload and check the
   [recovery procedure](#interrupted-registry-publication) before proceeding.
3. Review the changelog and **both** release notes files. Supply any missing
   user-visible changes, compatibility and upgrade guidance. Replace the
   generated `DRAFT`, `TODO:` and human-review placeholders before merging;
   Release `prepare` rejects unfinished preview notes. Check the exact
   preview version in the tool, Aspire defaults, Testing package,
   Testcontainers `DefaultImageTag`, and image.
   Keep the public quickstarts pinned to stable until a stable release.
4. Confirm required PR checks actually ran on the reviewed commit. Actions
   triggered by a PR created with `GITHUB_TOKEN` can require approval or
   be suppressed. If checks are missing, push the reviewed edits as the owner
   to trigger CI. Never bypass required checks.
5. After merge, follow [protected promotion](#protected-promotion) using
   the **full** version, e.g. `0.2.0-preview.1`. The preparation PR does
   not dispatch Release. Release `prepare` creates a public artifact.

### Local preparation

Use a clean branch from current `origin/main`, Python 3 and authenticated
GitHub CLI access including `read:packages`. Registry discovery requires
network access. A permissions error does not mean a version is available.

```sh
git fetch origin main
git switch --no-track -c prepare-preview origin/main
python3 tools/release/preview.py --target-version 0.2.0
# Use the exact values from the reviewed proposal:
python3 tools/release/preview.py --target-version 0.2.0 --apply \
  --expected-version 0.2.0-preview.1 --expected-sha "$REVIEWED_SHA"
```

Review new files with `git status` as well as `git diff`. Run
`python3 -m unittest discover -s tools/release` and the Aspire tests,
then commit the reviewed candidate and open a PR. If an automated PR
already exists, update that branch instead of creating a competing one.

After publication, install the exact preview from each feed and verify
that a fresh stable-only install still selects stable. Check that the
previous stable release remains GitHub's latest and that both registries
serve the exact preview image tag. A stable release requires its own
decision, version change, build and approvals.

## Protected promotion

The owner dispatches [Release](../../.github/workflows/nuget.yml) from `main`. PRs and ordinary pushes cannot publish; GitHub Environment approvals govern public promotion.

1. **Confirm CI on the merged SHA:** Wait for **Test** and **Native AOT** to pass. Keep `main` fixed until publication finishes. Verify `docs/release-notes/<version>.github.md`, review distribution rights and confirm immutable releases are enabled in repository settings.
2. **Dispatch `prepare`:** Use the exact version without `v`. Approving `release-candidate` permits a **publicly downloadable** seven-day Actions artifact (15 files for `0.1.1`; 17 files once `ServiceBusLite.Mcp` and `ServiceBusLite.Testcontainers` are included). Integration `all` and `arm64` run alongside assembly and verification. Record the preparation run ID, artifact ID and `SHA256SUMS` digest. A failed preparation is ineligible even if an artifact exists. For a separate dry run, use `rehearse`; it cannot publish a release.
3. **Review and dispatch `publish`:** Verify the five packages, OCI index and image, archives, notices, checksums and notes. Supply the approved preparation and checksum with the exact version. Publication uses those files without recompiling.
4. **Approve each registry once:** Pause merges and external pushes. Record the run ID, artifact ID and `SHA256SUMS` digest. Approve `dockerhub` and `ghcr` separately. The package jobs wait for the default Aspire image index to be anonymously readable at the approved GHCR digest. Review the build SHA and checksums before approving `nuget` and `github-packages` separately. Each job pushes the tool, Aspire, Testing, MCP and Testcontainers in that order. Verify the new `ServiceBusLite.Testcontainers` package's visibility on first publication, and lock the NuGet.org Trusted Publishing policy back to existing owned package IDs once ownership is established. Smoke-test an AppHost with the default image and tool versions, install the exact MCP version, and verify `ServiceBusLite.Testcontainers` against the published image.
5. **Publish GitHub release:** After all uploads succeed, verify registry visibility and consumer installs, confirm immutable releases are still enabled, and approve `github-release`. This creates `v<version>` at the tested SHA, uploads five packages, the multi-platform archive, index report, licence, notices, release notes, selected native archives, Explorer ZIP and `SHA256SUMS`, verifies GitHub asset digests, and checks the `immutable` flag. A stable `0.MINOR.PATCH` release publishes with `prerelease: false` and `make_latest: true`; a `0.MINOR.PATCH-preview.N` release stays a non-latest prerelease.
6. **Handle failures conservatively:** Never auto-retry or overwrite published versions. Inspect destinations, tags, and drafts, preserve evidence, and cut a new version for fixes.

### Interrupted registry publication

Use **Release → recover** only for an interrupted upload of an unchanged, approved candidate. This mode **can publish**. Do not use GitHub's re-run button.

1. Confirm the original `publish` run has finished unsuccessfully, its build succeeded, `main` still points to the candidate, and no tag or draft exists. Resolve ambiguous responses and wait for registry indexing before proceeding. Keep merges and competing uploads paused.
2. Read `release-source-<sha>` on the interrupted publish run to locate the approved preparation. Independently compare the preparation summary and its seven-day `release-<sha>` artifact (`sha256sum SHA256SUMS` and `sha256sum -c SHA256SUMS`). Publication does not reset the preparation's expiry. For older publications without a source record, the artifact is attached directly to the publish run. Record existing registry versions and digests. Stop if the artifact expired, a destination differs, or any evidence is uncertain.
3. Dispatch a fresh `recover` from `main` with the same version, explicit confirmation, `original_run` set to the original **publish** run ID and `checksum` set to its 64-character `SHA256SUMS` digest. Repeat candidate, registry and final approvals. Recovery uses the original artifact ID throughout. It skips matching OCI indexes and packages, allowing NuGet.org's repository signature, and uploads missing items only. An error stops the affected job.
4. Recheck all destinations and consumer installs before approving `github-release`. If a tag or draft already exists, stop for manual review. Recovery never edits a partial GitHub Release or moves a tag.

## Release verification checklist

### Candidate inventory (`0.1.1`)

- [ ] **Native broker:** Extract `servicebus-lite-{version}-{rid}.zip` (`win-x64`, `win-arm64`) or `servicebus-lite-{version}-{rid}.tar.gz` (`linux-x64`, `linux-arm64`, `osx-arm64`) on each matching platform. Launch `ServiceBusLite.Native` (`.exe` on Windows) with its bundled SQLite library and verify persistence across restart.
- [ ] **Explorer:** Extract `servicebus-lite-{version}-explorer.zip` separately. Run `dotnet ServiceBusLite.Explorer.Host.dll` with the ASP.NET Core 11 runtime and verify the same-user channel against the matching broker.
- [ ] **Checksums:** For `0.2.0-preview.2`, confirm `SHA256SUMS` covers the other 15 files, including all six archives, exactly once. Once `ServiceBusLite.Testcontainers` is included, confirm `SHA256SUMS` covers the other 16 files (17 total).

- [ ] **.NET tool (`ServiceBusLite.0.1.1.nupkg`):** Install from a local feed, run `servicebus-lite`, and verify the README .NET SDK example.
- [ ] **MCP tool (`ServiceBusLite.Mcp.<version>.nupkg`):** Follow the [package checks](../../tools/release/README.md#mcp-tool-package) and verify the installed `servicebus-lite-mcp` command against the matching broker.
- [ ] **Aspire hosting library (`ServiceBusLite.Aspire.Hosting.0.1.1.nupkg`):** Restore `samples/Aspire` from a local feed across both target frameworks (`net10.0` and `net11.0`).
- [ ] **Testing library (`ServiceBusLite.Testing.0.1.1.nupkg`):** Run `bash tests/embedded/run.sh /absolute/path/to/feed 0.1.1` with the candidate package.
- [ ] **Testcontainers library (`ServiceBusLite.Testcontainers.<version>.nupkg`):** Run `bash tests/testcontainers/run-packed.sh /absolute/path/to/feed <version>` with the candidate package to verify `net10.0` and `net11.0` assets and live Docker consumption (private rehearsal and builder unit tests verify `DefaultImageTag`).
- [ ] **Linux image (`servicebus-lite:0.1.1`):** Confirm non-root user, OCI revision label, `/app` notices, and loopback startup.

### Pre-promotion checks

- [ ] Confirm NuGet package ID and container registry namespace ownership. Before the first public release publishing `ServiceBusLite.Testcontainers`, confirm the NuGet.org Trusted Publishing policy allows initial publication of `ServiceBusLite.Testcontainers` (then lock it back to existing owned package IDs once owned).
- [ ] Push the exact version tag only (never `latest`; the image tag is the exact version and omits `:latest`).
- [ ] Keep credentials and approvals outside the checkout and Docker build context.
- [ ] Verify exact artefact bytes and SHA-256 checksums before upload (any rebuild requires fresh checksums and approval).
- [ ] Record published digests after promotion.

### Standalone verification

- [ ] **Test** workflow green (Release build, .NET conformance, installed-tool Python/JS/Java/Go/Rust checks).
- [ ] **Native AOT** `main` push green for all five broker RIDs (`linux-x64`, `linux-arm64`, `win-x64`, `win-arm64`, `osx-arm64`).
- [ ] **Integration → `browser`** green, including host/origin checks, manual accessibility ([explorer-accessibility.md](explorer-accessibility.md)), and opt-in backlog benchmark ([management-performance.md](management-performance.md)).
- [ ] **Integration → `oci`** green (persistence, startup failures, negative version tests and headless broker checks).
- [ ] **Integration → `testcontainers`** green (packed `.nupkg` inspection, `lib/net10.0` + `lib/net11.0`, notices, live container tests, and `tests/testcontainers/run-packed.sh`).
- [ ] Local API automation ([management-api.md](../management-api.md)) and Explorer recovery walkthrough ([management-ui.md](../management-ui.md)) verified.

### Aspire and ARM64 verification

- [ ] **Integration → `aspire`** green (packed library, isolated AppHosts, dynamic endpoints, container client, generated APIs) and `samples/Aspire` verified from a fresh directory.
- [ ] Native Linux ARM64 workflow green ([arm64.md](arm64.md)); emulated runs do not count as native evidence.

### Distribution and licence review

- [ ] Confirm version coherence across manifests, `.nuspec`, executable, live broker, and OCI labels (`tests/integration.cs` checks filenames, dependencies, and zero prereleases in the standalone tool).
- [ ] Inspect package/image contents and CI logs for sensitive data (use release build commands—plain `dotnet pack` can embed local paths).
- [ ] Review NuGet security advisories, third-party licences, notices, and base-image/runtime terms.
- [ ] Rebuild the offline JSON editor ([`tools/json-editor/README.md`](../../tools/json-editor/README.md)), compare the bundle output, and run `npm audit`.

## Dependency and GitHub Actions maintenance

- [Dependabot](../../.github/dependabot.yml) checks the five Service Bus SDK manifests and GitHub Actions weekly (no auto-merge). Review each update separately, keep lockfiles and pins consistent, inspect release notes for transport/retry changes, and update [compatibility.md#sdks](../compatibility.md#sdks) with the tests actually run.
- Keep all GitHub Actions pinned to full commit SHAs. Whenever a workflow action changes, regenerate and verify [`.github/workflows/actions.lock`](../../.github/workflows/actions.lock) from the repository root (never edit it by hand):

```sh
gh extension install github/gh-actions-lock  # once
gh actions-lock --no-narrow && gh actions-lock --verify
```

Review locked commits, tags, and repository IDs alongside the workflow diff. `sha-as-ref` warnings are expected for explicit SHA pins; investigate all other warnings and resolve verification errors before merging.
