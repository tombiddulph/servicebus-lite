# CI entry points

**Test** runs automatically on PRs and pushes to `main` across fresh `ubuntu-24.04` VMs. On PRs, `ci_changes.py` compares the tested merge tree with the base commit. Ordinary documentation and pure `tools/docs` site changes (covered by **Docs**) run only change detection and its tests. `docs/testing.md` and `CHANGELOG.md` also run the .NET checks (including `mcp-package` on Linux, which verifies `docs/testing.md` via `tests/embedded/run.sh`). SDK test changes select the affected SDKs, and isolated .NET test changes (`ServiceBusLite.Tests`, `ServiceBusLite.Native.Tests`, `ServiceBusLite.Management.Tests`, `ServiceBusLite.Mcp.Tests`, `ServiceBusLite.Explorer.Host.Tests`, `ServiceBusLite.Aspire.Hosting.Tests`, `ServiceBusLite.Aspire.Hosting.Azure.Tests`, `ServiceBusLite.Aspire.Hosting.InProcess.Tests`, `ServiceBusLite.Testcontainers.Tests`, `ServiceBusLite.Conformance`, `identity` and `architecture`) select the Release build, solution tests and isolated Docker identity probe. Isolated `tests/ServiceBusLite.UI.Tests` changes select the .NET checks and the parallel **Explorer UI (Playwright)** job (`browser`) without running the five non-.NET SDK suites. Non-UI `src/` project changes run the .NET and SDK checks without `browser`, while Explorer/Management UI changes (`src/ServiceBusLite.Explorer`, `src/ServiceBusLite.Explorer.Host`, `src/ServiceBusLite.Management`), shared fixtures (`tests/Fixtures`), `tools/json-editor`, global build/CI/release inputs, unknown paths, and every push to `main` run all checks including **Explorer UI (Playwright)**.

`pack` shares the tool package across SDK jobs. PRs keep the tool for one day.
On `main`, `managed` contains the five release packages in `feed/` and the
published Explorer in `explorer/`. Integration (`oci`, `aspire`, and
`testcontainers`) can use these files with `reuse` enabled. Java, Python,
JavaScript and Go use ports `5672`/`5300`; Rust
uses `5671`/`15302`. Same-repository runs cache Maven and Cargo dependencies
and Rust build outputs.

### MCP packaging smoke

`mcp-package` runs on fresh `ubuntu-24.04` and `windows-2025` runners and invokes
`.github/scripts/mcp-package-smoke.sh`. It packs `ServiceBusLite` and the optional
`ServiceBusLite.Mcp` tool into a local feed, installs both into isolated
directories and runs the MCP tests against the installed command and real
broker, including Explorer, restart and (when present) installed-tool billing
coverage. On `ubuntu-24.04`, it also runs `bash tests/embedded/run.sh` to pack
`ServiceBusLite.Testing` and execute the consumer examples extracted from
`docs/testing.md` in parallel with the `dotnet` job. It never publishes. Hosted macOS is not used; on trusted public `main`
the private hybrid coordinator can run the same steps on native macOS arm64 with
the stable no-argument wrapper:

```sh
bash .github/scripts/mcp-macos-smoke.sh
```

See [`tools/release/README.md`](../../tools/release/README.md#optional-mcp-tool-package)
for the manual optional-package release check.

### Explorer UI (Playwright)

`browser` (`Explorer UI (Playwright)`) runs in parallel on `ubuntu-24.04` on
every push to `main` and on pull requests when `ci_changes.py` emits
`browser=true` (Explorer/Management UI source, `tests/ServiceBusLite.UI.Tests`,
`tests/Fixtures`, `tools/json-editor`, or global build/CI/release inputs). It
invokes `dotnet run --file tests/integration.cs -c Release` with `LANE=browser`
using temporary runner paths for NuGet caches and Playwright browsers.

### .NET checks

After the Release build, `test-ci.sh` runs differential and session conformance tests in separate test hosts alongside the rest of the solution. Each host keeps its xUnit collection settings. The network-isolated identity probe publishes from the same build and runs concurrently. The job waits for every check and fails if any fails. Manual ARM64 conformance continues to use `test-dotnet.sh` on the whole solution.

The job summary shows test totals, failures and the 20 slowest tests. Only the sanitised Markdown summary is retained as a one-day artefact on test failure. Raw TRX files can contain message bodies and credentials; they stay in a temporary directory on the runner. To investigate locally, run `dotnet test -c Release --filter 'FullyQualifiedName~MethodName'` with the method from the summary.

**Integration** runs manually from Actions (pick a single lane, `frameworks`, `all`, or `arm64`). Run the lanes locally as a non-root user from the repository root using the commands below (install Chromium's OS dependencies separately outside Actions):

| Lane | Command | Scope |
| --- | --- | --- |
| `browser` | `dotnet run --file tests/integration.cs -c Release -- browser` | [Playwright Explorer suite](../../tests/ServiceBusLite.UI.Tests/README.md) with test discovery required. |
| `oci` | `dotnet run --file tests/integration.cs -c Release -- oci` | Docker persistence, packaging, version coherence, and offline Explorer on/off checks. |
| `aspire` | `dotnet run --file tests/integration.cs -c Release -- aspire` | Packed Aspire library, isolated AppHosts, tool, Azure adapter and in-process suites (no skips), generated TypeScript exports and a live Node client. Requires Node.js 24 and npm. |
| `testcontainers` | `dotnet run --file tests/integration.cs -c Release -- testcontainers` | Packs/stages `ServiceBusLite.Testcontainers`, inspects the `.nupkg` (metadata, `lib/net10.0` + `lib/net11.0`, `README.md`, `LICENSE`, `THIRD-PARTY-NOTICES.md`, licence inventory), builds the local broker OCI image, runs [`tests/testcontainers/`](../../tests/testcontainers/README.md) against the packed `.nupkg`, and executes `tests/testcontainers/run-packed.sh`. Included in `all` (`x64`) and `arm64`; supports `reuse` (`SERVICEBUSLITE_CI_INPUTS`). |
| `masstransit` | `dotnet run --file tests/integration.cs -c Release -- masstransit` | [Topology and hosted order scenarios](../../docs/integrations/masstransit.md). |
| `wolverine` | `dotnet run --file tests/integration.cs -c Release -- wolverine` | [Wolverine order flow and provisioning](../../docs/integrations/wolverine.md). |
| `frameworks` | `dotnet run --file tests/integration.cs -c Release -- frameworks` | Both suites, sequentially locally or in separate Actions jobs. Also included in `all` on x64. [NServiceBus](../../docs/integrations/nservicebus.md) is excluded pending licence review. |
| `rust` | `bash tests/rust/run.sh` | [Rust SDK probe](../../tests/rust/README.md) over AMQPS on ports `5671`/`15302` using a temporary certificate. |
| `identity` | `bash tests/identity/run.sh docker` | [Synthetic managed identity](../../docs/managed-identity.md) with both .NET credentials on fixed loopback ports `15671`, `15301` and `15303` inside one network-isolated container. |

All lanes use synthetic fixtures, loopback ports and per-run storage, clean up containers/volumes on failure, use no external credentials, upload no logs/traces/screenshots, and never publish artefacts.

## Native AOT checks

**Native AOT** is read-only and runs on relevant pull requests targeting `feature/native-aot` or `main`, on every push to `main`, and on manual dispatch. Pull requests cover `linux-x64` and `linux-arm64` only; `main` pushes add `win-x64`, `win-arm64` and the verified hybrid macOS `osx-arm64` archive, while manual dispatch adds only `win-x64` and `win-arm64`. Pull-request path filters include `src/**`, `tests/native/**`, `tests/native-baseline/**`, `tests/architecture/**`, `.github/scripts/**`, `Dockerfile` and `tools/release/**`.

Each Linux job publishes and launches the strict executable natively on `ubuntu-24.04` (`linux-x64`) or `ubuntu-24.04-arm` (`linux-arm64`) with SDK `11.0.101`, `clang` and `zlib1g-dev`, and validates the ELF executable and `libe_sqlite3.so`. The Windows jobs on `windows-2025` and `windows-11-arm` first run [`check-desktop-toolchain.ps1`](check-desktop-toolchain.ps1), a read-only check that the pinned SDK resolves, the host and process architectures are native, and the MSVC/Windows SDK toolset is native for the RID, before publishing, packaging and testing the archive on the native host.

Manual dispatch produces review archives (`broker-<rid>`). Successful `main`
jobs upload `native-<rid>` for candidate assembly. Only the `main` push
artifacts qualify for release. Both modes print an advisory Linux startup,
RSS and payload summary.

On trusted `main` pushes, the macOS archive comes only from the disposable Mac:
`macos-route.py` waits for the exact push SHA and attempt, the Linux reader
verifies the private approval run and archive before uploading
`native-osx-arm64`, and `Native AOT (osx-arm64)` succeeds only when both the
fresh hybrid result and verified archive upload succeed. If no trusted hybrid
run claims the push before the routing deadline, routing returns `skip` and the
macOS job is skipped. A trusted exact `Skipped: ` status for the same run and
attempt also returns `skip`, even after a pending claim, and is never treated
as a successful build. A claimed hybrid failure, error or verification failure
fails the job. There is no hosted macOS fallback, and no macOS job runs for
pull requests or manual dispatch. See the
[release runbook](../../docs/maintainers/release-runbook.md) for trust
configuration and retention.

**Artifact retention** runs daily and supports a manual dry run. It skips
cleanup during an active release. It targets completed closed-PR tool
artifacts and superseded `main` inputs after a newer complete set succeeds.
The current commit, release bundles, manual review archives and metrics are
excluded. The configured expiry still applies to all retained artifacts.

Run the strict gate locally on a native runner:

```sh
bash .github/scripts/native-aot.sh gate --rid linux-x64
# Alternatively, split the two steps using a fresh output directory:
bash .github/scripts/native-aot.sh publish --rid linux-x64 --output /tmp/servicebus-lite-native
bash .github/scripts/native-aot.sh launch --foundation /tmp/servicebus-lite-native/ServiceBusLite.Native
```

`publish` passes `PublishAot=true`, `PublishTrimmed=true`, `TreatWarningsAsErrors=true`, `IlcTreatWarningsAsErrors=true`, `TrimmerSingleWarn=false`, `EnableTrimAnalyzer=true`, `EnableAotAnalyzer=true`, and `-warnaserror`; it rejects managed runtime files and validates the target ELF architecture and `libe_sqlite3.so`. `launch` validates the published directory and invokes the [.NET process driver](../../tests/native/README.md). `gate` runs both.

`bash .github/scripts/test-native-aot-gate.sh` tries to publish [`AotIncompatible`](../../tests/architecture/fixtures/AotIncompatible/AotIncompatible.csproj). Its reflection-based JSON call must trigger both `IL2026` (trimming) and `IL3050` (dynamic code) and prevent publication. The script summarizes the expected diagnostics so GitHub does not annotate a passing check as a compiler failure. If the check fails, it prints the full publish log.

`bash .github/scripts/test-architecture-guard.sh` also verifies architecture checks for native publish directories, ELF architecture, `libe_sqlite3`, self-contained payloads, and the native toolchain. See [native ARM64 verification](../../docs/maintainers/arm64.md).
