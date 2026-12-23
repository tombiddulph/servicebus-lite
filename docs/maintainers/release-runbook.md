# Release runbook

Operational procedures for verifying, promoting, and maintaining releases. For versioning, approval rules, and rollback policy, see [release-policy.md](release-policy.md). For local CI lane commands, see [`.github/scripts/README.md`](../../.github/scripts/README.md).

## NuGet trusted publishing

Configure [NuGet trusted publishing](https://www.nuget.org/account/trustedpublishing) for GitHub owner `tombiddulph`, repository `servicebus-lite`, workflow `nuget.yml`, and environment `nuget`:

- Scope **Glob Patterns and Packages** to `ServiceBusLite`, `ServiceBusLite.Aspire.Hosting` and `ServiceBusLite.Testing` (one ID per line). Before preview.2, permit first publication of `ServiceBusLite.Testing`. After publication, restrict permissions to new versions of owned IDs.
- Store the policy creator's NuGet profile name in the `nuget` environment secret `NUGET_USER` (never a password or API key).
- Restrict the `nuget` environment to `main`, require owner review (self-review enabled for sole maintainer), and disable administrator bypass.
- Test authentication by dispatching **Preview release** on `main` in `login` mode. It requests `id-token: write` without checkout, build, or upload, and issues a one-hour temporary key. Authentication alone does not establish package ownership or authorise a release.

## Registry mirrors

Run **Verify registry access** ([`registries.yml`](../../.github/workflows/registries.yml)) on `main` for one destination at a time. Require owner review and disable administrator bypass on each environment.

| Environment | Destination | Authentication check |
|---|---|---|
| `github-packages` | `https://nuget.pkg.github.com/tombiddulph/index.json` | Reads service index using job token (`packages: read`). |
| `ghcr` | `ghcr.io/tombiddulph/servicebus-lite` | Signs in with job token (`packages: read`). |
| `dockerhub` | `docker.io/tombiddulph/servicebus-lite` | Uses `DOCKERHUB_USERNAME` env var and `DOCKERHUB_TOKEN` secret. |

For personal Docker Hub accounts, use a short-lived read/write token (no delete scope) entered directly in GitHub environment settings; for Team/Business organisations, evaluate Docker [OIDC connections](https://docs.docker.com/security/authentication/oidc-connections/). Each mirror requires separate approval and recorded namespace, ID/digest, and visibility before enabling uploads.

## Protected promotion

The owner dispatches [Preview release](../../.github/workflows/nuget.yml) from `main`. PRs and ordinary pushes cannot publish; GitHub Environment approvals govern public promotion.

1. **Confirm CI on the merged SHA:** Wait for **Test** to pass, then run **Integration** with `all` and `arm64` on the same SHA. The workflow checks 14 named jobs, `main` HEAD, and the absence of an existing version tag.
2. **Optional separate `rehearse` dispatch (default mode):** Checks the three NuGet packages, notices, OCI image, two-platform index, checksums and release notes without uploading or tagging. The `publish` build also runs candidate verification and negative tests before staging.
3. **Review and dispatch `publish`:** Complete the checklist below, verify `docs/release-notes/<version>.github.md`, and confirm immutable releases remain enabled in repository settings (Actions cannot inspect this admin setting). Dispatch `publish` with the exact prerelease version (without `v`). Approving `release-candidate` publishes a **publicly downloadable** 7-day Actions artifact containing only the nine release files.
4. **Approve destination environments:** Verify the build SHA and checksums, then approve each intended environment (`nuget`, `github-packages`, `dockerhub`, `ghcr`). Each job downloads the same artifact ID, verifies checksums and the exact file set, and never rebuilds. Avoid concurrent external pushes while copying image tags.
5. **Publish GitHub prerelease:** After all uploads succeed, verify registry visibility and consumer installs, confirm immutable releases are still enabled, and approve `github-release`. This creates `v<version>` at the tested SHA, uploads packages, multi-platform archive, index report, licence, notices, release notes, and `SHA256SUMS`, verifies GitHub asset digests, publishes a non-latest prerelease, and checks the `immutable` flag.
6. **Handle failures conservatively:** Never auto-retry or overwrite published versions. Inspect destinations, tags, and drafts, preserve evidence, and cut a new version for fixes.

### One-time preview.2 recovery

The `recover-preview-2` mode is limited to [run 51306439420](https://github.com/tombiddulph/servicebus-lite/actions/runs/51306439420)
and its original nine files. Dispatch from `main` with `0.1.0-preview.2` and the
owner confirmation. Review the `nuget` deployment first. Only the missing
Testing package can be pushed; an identical package already on NuGet.org is
accepted. Wait for NuGet.org to serve that version before approving
`github-release`. The release tag targets `7543a678f31f7ec29083811d3ed3c2c583419f43`.
No other registry jobs run. If the original job starts, inspect both runs before
continuing. Remove this mode after the immutable release is verified.

## Release verification checklist

### Preview.2 inventory

- [ ] **.NET tool (`ServiceBusLite.0.1.0-preview.2.nupkg`):** Install from a local feed, run `servicebus-lite`, and verify the README .NET SDK example.
- [ ] **Aspire hosting library (`ServiceBusLite.Aspire.Hosting.0.1.0-preview.2.nupkg`):** Restore `samples/Aspire` from a local feed across both target frameworks (`net10.0` and `net11.0`).
- [ ] **Testing library (`ServiceBusLite.Testing.0.1.0-preview.2.nupkg`):** Run `bash tests/embedded/run.sh /absolute/path/to/feed 0.1.0-preview.2` with the candidate package.
- [ ] **Linux image (`servicebus-lite:0.1.0-preview.2`):** Confirm non-root user, OCI revision label, `/app` notices, and loopback startup.

### Pre-promotion checks

- [ ] Confirm NuGet package ID and container registry namespace ownership.
- [ ] Push exact preview version tags only (never `latest`).
- [ ] Keep credentials and approvals outside the checkout and Docker build context.
- [ ] Verify exact artefact bytes and SHA-256 checksums before upload (any rebuild requires fresh checksums and approval).
- [ ] Record published digests after promotion.

### Standalone verification

- [ ] **Test** workflow green (Release build, .NET conformance, installed-tool Python/JS/Java/Go/Rust checks).
- [ ] **Integration → `browser`** green, including host/origin checks, manual accessibility ([explorer-accessibility.md](explorer-accessibility.md)), and opt-in backlog benchmark ([management-performance.md](management-performance.md)).
- [ ] **Integration → `oci`** green (persistence, startup failures, negative version tests, and all 6 executable/tool/image × Explorer on/off combinations).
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
