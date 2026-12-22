# Local release checks

**Local verification only.** The project's own code uses [Apache-2.0](../LICENSE). Distribution requires a review of each artifact's license metadata and notices, plus separate release-owner approval. Run the checks on a clean checkout of the same candidate commit. Use synthetic data, unprivileged Linux users and isolated Docker daemons. Keep payloads, credentials, databases, dumps and raw logs out of CI summaries and uploads. See the [release policy](release-policy.md), [changelog](../CHANGELOG.md) and [private rehearsal](../tools/release/README.md) for versioning, checksums, inventories, notices, provenance, rollback and the separate manual promotion gates.

For each candidate, record the SHA, package versions, OS/architecture, SDK and runtimes, Docker platform, browser version, pass/fail/skip counts and links to runs in the private release record. Name the owner and follow-up for each outstanding check. Track standalone and Aspire decisions separately.

## First preview inventory

| Candidate | Expected identity | Consumer check |
|---|---|---|
| .NET tool | `ServiceBusLite.0.1.0-preview.1.nupkg` | Install from an isolated local feed, start `servicebus-lite`, and run the [README example](../README.md#send-and-receive-with-the-net-sdk). |
| Aspire hosting library | `ServiceBusLite.Aspire.Hosting.0.1.0-preview.1.nupkg` | Restore the [AppHost](../samples/Aspire/README.md) with the exact hosting package mapped to the local feed. Test both target frameworks. |
| Linux image | `servicebus-lite:0.1.0-preview.1` | Check the non-root user, OCI revision, project and runtime notices, and [loopback startup](docker.md#build-and-run). |

Before promotion, confirm ownership of both NuGet IDs, the container registry
namespaces and any repository links. A missing search result does not reserve
a name. Record each approved destination separately, including any Docker Hub
and GHCR mirrors. Use the exact preview tag and omit `latest`. For a multi-platform
image, retain each native build's manifest digest and test evidence. Review the
index separately; a local Docker archive checksum identifies the saved file only.

Use the [private rehearsal](../tools/release/README.md) from a clean checkout.
Keep credentials, approvals and evidence outside the checkout and Docker context.
Enable registry authentication only in a separately approved promotion session.
Verify the exact bytes before upload; if a rebuild, signing step or metadata change
alters the candidate, regenerate checksums and obtain fresh approval. Record the
actual registry digests after publication. Keep the GitHub release and its tag
pending until the [release policy](release-policy.md) is satisfied.

## Standalone broker

- [ ] Confirm **Test** passes the Release build, .NET SDK conformance suite and installed-tool Python, JavaScript, Java and Go SDK checks. Record SDK versions and any opt-in skips.
- [ ] Run **Integration → browser**. Review [origin and host checks](browser-safety.md) and complete [keyboard and assistive technology checks](explorer-accessibility.md). Run the [opt-in backlog benchmark](management-performance.md) separately.
- [ ] Run **Integration → oci**. Check persistence and startup failure cases, the negative version tests and all six combinations of published executable, installed tool and non-root image with Explorer on/off. Require non-writable installs, separate writable SQLite storage, SDK access and local-only browser assets.
- [ ] Run the [local automation example](management-api.md) and [recovery walkthrough](management-ui.md).

## Aspire integration

- [ ] Run **Integration → aspire** with the matching tool and image. Verify the packed hosting library, isolated AppHosts, dynamic endpoints and container client. Check the [generated APIs](aspire-exports.md) for every advertised language. Record optional container-free coverage separately.
- [ ] Follow the [orders sample](../samples/Aspire/README.md) from a fresh directory. Confirm the worker accepts the correction and the original remains in the DLQ.

For each ARM64 candidate, repeat the [native Linux ARM64 workflow](arm64.md) and retain the results for that revision. Emulated runs are not native evidence.

## Reproduce and review

The manual [Integration workflow](../.github/workflows/integration.yml) uses disposable Ubuntu VMs, .NET SDK 11.0.101 and fresh NuGet package and HTTP caches. Run individual lanes from the repository root with the same SDK. OCI and Aspire require Docker. Browser and OCI install the pinned Chromium shell; install its [OS dependencies](../tests/ServiceBusLite.UI.Tests/README.md) first. Restore and browser setup require network access.

```sh
dotnet run --file tests/integration.cs -c Release -- browser
dotnet run --file tests/integration.cs -c Release -- oci
dotnet run --file tests/integration.cs -c Release -- aspire
```

- [ ] Compare the manifest, `.nuspec`, executable, live broker and OCI versions. The [integration app](../tests/integration.cs) screens common runtime and credential filenames and lists restored NuGet dependencies, including build and native packages. It rejects prerelease dependencies for the standalone tool. Review any prereleases for Aspire and disclose constraints.
- [ ] Inspect actual package and image contents and the filtered CI output for sensitive data. Use the release commands: plain `dotnet pack` can embed local paths in debug data and `ServiceBusLite.PackageAssets.json`. The tool check excludes library build files and retains the published web assets.
- [ ] Review NuGet advisories, license expressions, file-based or missing licenses, required notices and base image/runtime terms. Record decisions with the release owner. An inventory alone establishes no distribution rights.
- [ ] [Rebuild the offline editor](../tools/json-editor/README.md) and compare it with the committed bundle. Review `npm audit`, the locked JavaScript dependencies and the MIT notices embedded in `json-editor.js` separately from the NuGet inventory.
