# Local release checks

**Local verification only.** Distribution requires a license decision and separate release-owner approval. Run the checks on a clean checkout of the same candidate commit. Use synthetic data, unprivileged Linux users and isolated Docker daemons. Keep payloads, credentials, databases, dumps and raw logs out of CI summaries and uploads. See the [release policy](release-policy.md), [changelog](../CHANGELOG.md) and [private rehearsal](../tools/release/README.md) for versioning, checksums, inventories, notices, provenance, rollback and the separate manual promotion gates (#192).

For each candidate, record the SHA, package versions, OS/architecture, SDK and runtimes, Docker platform, browser version, pass/fail/skip counts and links to runs in [#147](https://github.com/tombiddulph/servicebus-lite/issues/147). Name the owner and follow-up for each outstanding check. Track standalone and Aspire decisions separately.

## Standalone broker

- [ ] Confirm **Test** passes the Release build, .NET SDK conformance suite and installed-tool Python and JavaScript SDK smokes. Record SDK versions and any opt-in skips.
- [ ] Run **Integration → browser**. Review [origin and host checks](browser-safety.md) and complete [keyboard and assistive technology checks](explorer-accessibility.md) ([#143](https://github.com/tombiddulph/servicebus-lite/issues/143)). Run the [opt-in backlog benchmark](management-performance.md) separately ([#145](https://github.com/tombiddulph/servicebus-lite/issues/145)).
- [ ] Run **Integration → oci**. Check persistence and startup failure cases, the negative version tests and all six combinations of published executable, installed tool and non-root image with Explorer on/off. Require non-writable installs, separate writable SQLite storage, SDK access and local-only browser assets.
- [ ] Run the [local automation example](management-api.md) and [recovery walkthrough](management-ui.md) ([#146](https://github.com/tombiddulph/servicebus-lite/issues/146)).

## Aspire integration

- [ ] Run **Integration → aspire** with the matching tool and image. Verify the packed hosting library, isolated AppHosts, dynamic endpoints and container client. Check the [generated APIs](aspire-exports.md) for every advertised language. Record optional container-free coverage separately ([#137](https://github.com/tombiddulph/servicebus-lite/issues/137)).
- [ ] Follow the [orders sample](../samples/Aspire/README.md) from a fresh directory. Confirm the worker accepts the correction and the original remains in the DLQ.

For native ARM64 verification, follow the architecture guard and checklist in [arm64.md](arm64.md); [#187](https://github.com/tombiddulph/servicebus-lite/issues/187) remains open and emulated runs are not native evidence.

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

## Local evidence · 0.1.0-preview.1 · 2026-12-22

Source: `c9c1993` plus the release probe changes. Prior local coverage included Windows x64 and Linux amd64 containers. The following checks used a fresh Ubuntu 26.04.1 SDK container (linux-x64, UID 1654), SDK 11.0.101, .NET and ASP.NET Core 11.0.1, Chromium 161.0.8219.4 and Docker 29.10.2.

| Check | Result |
|---|---|
| Standalone | Clean restore and pack passed. Two runs passed all six combinations, including reload, SDK administration, send/peek and separate SQLite storage. The SDK container and read-only broker shared only loopback during execution. Docker commands ran on the host. |
| Negative checks | Rejected missing and incompatible versions, including a local image relabeled `9.9.9`, a renamed tool with mismatched metadata, a SQLite sidecar and a prerelease dependency fixture. |
| Tool inventory | 124 entries; 13 restored dependencies, all stable. Nine Apache-2.0, three MIT, SQLite 3.53.4 with a public-domain statement in `LICENSE.txt`. Tool readme missing. |
| Aspire inventory | Inspection-only pack: nine entries; 71 restored dependencies, all stable. 51 MIT, 17 Apache-2.0, two BSD-3-Clause and Fractions 7.3.0 with a separate license file. |
| Aspire dependency fix | The first clean pack failed NU1903 on YamlDotNet 18.1.0 ([GHSA-r5w3-c3gf-w53h](https://github.com/advisories/GHSA-r5w3-c3gf-w53h)). With the direct 18.1.2 reference in `338ad7e`, the Windows `-warnaserror` pack and inventory passed. Both dependency groups require the patched version. |

Neither package declared a distribution license. The candidate still needs clean workflow results, manual checks and owner review. These local runs establish no additional platform claims.
