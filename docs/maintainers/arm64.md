# Native ARM64 verification

The `0.3.0` [standalone ARM64 downloads](../native-binaries.md) cover
Linux, Windows and macOS on Apple Silicon. Verify the `osx-arm64` archive
on a trusted native Apple Silicon Mac for each candidate; public `main`
validation consumes only the verified hybrid upload and has no GitHub-hosted
macOS fallback.

The standalone broker, installed .NET tool, and local container are verified natively on `linux/arm64` and `linux/amd64`. On Apple Silicon (`darwin/arm64`, `osx-arm64`), native Darwin host execution and separate Docker Desktop `linux/arm64` VM container lanes (`oci`, packed Aspire `17.0.2`, and Testcontainers) are verified and recorded separately; see [compatibility.md](../compatibility.md). Multi-architecture publishing remains subject to [release approval](release-runbook.md).

## Native Linux ARM64 status

Verified on GitHub-hosted `ubuntu-24.04-arm` (`linux-arm64`, .NET 11, bundled SQLite via `Microsoft.Data.Sqlite`, native `linux/arm64` Docker daemon and image):

- **Release and SDK conformance:** Full solution suite plus the 5-minute session handler passed.
- **Browser and Aspire:** Headless Chromium and packed Aspire integration suites passed.
- **Docker and artefacts:** Startup, HTTP administration, AMQP, SQLite replacement with scheduled and dead-lettered messages, and offline Explorer on/off passed across executable, tool, and container image.

Linux ARM64 results do not establish macOS or Docker Desktop parity.

## Native Apple Silicon (macOS ARM64 host) status

Verified natively on Apple M1 Max (`darwin/arm64`, `osx-arm64`, macOS 27.4 / `Darwin 27.4.0 arm64`, .NET SDK `11.0.101`, runtime `11.0.1`, SQLite `3.53.4` via `Microsoft.Data.Sqlite` `11.0.1`, Rosetta off; revision `2079cc1`):

- **Release, embedded, and README quick start:** `dotnet build -c Release -warnaserror`, `dotnet test -c Release` (`651` passed, `21` skipped, `0` failed), `bash tests/embedded/run.sh`, and the README `Azure.Messaging.ServiceBus` `7.21.0` sample passed.
- **Local tool, Explorer API, and SQLite reopen:** Temporary-feed pack and install of `ServiceBusLite` `0.1.0-preview.1` (`Mach-O 64-bit executable arm64`), `/$explorer/` offline assets, `/$explorer/api/v1` synthetic send and peek-lock settlement (`Complete` and `DeadLetter`), clean `SIGTERM` shutdown, and SQLite reopen passed.
- **Native host limits:** The opt-in >5-minute session handler was not run. `ServiceBusLite.UI.Tests` on `mac-arm64` Headless Chromium `161.0.8219.4` recorded `86` passed, `2` skipped, and `9` failed due to Linux/Windows keybinding assumptions (`Control+a`/`Control+f` and closed `<select>` navigation); manual VoiceOver checks remain [open](explorer-accessibility.md).

## Docker Desktop on Apple Silicon (`linux/arm64` VM) status

Kept separate from native Darwin host execution because Docker Desktop runs `linux/arm64` containers in a Linux VM (`Docker Desktop 29.10.2`, `7.0.14-linuxkit`, verified via `tests/architecture/guard.cs --require-arch arm64`):

- **OCI and artefact lane (`tests/integration.cs -- oci`):** `Docker smoke: OK` and `Artifact smoke: OK` across non-root container UID, read-only volume failure, SQLite/in-memory container replacement (active, scheduled, and dead-lettered messages), package/licence inspection, and all 6 executable, local tool, and `linux/arm64` container × Explorer on/off checks with offline Chromium `161.0.8219.4`.
- **Packed Aspire (`tests/integration.cs -- aspire`) and Testcontainers:** Aspire `17.0.2` DCP (`ServiceBusLite.Aspire.Hosting.Tests`: `22` passed, `0` skipped, `0` failed) and `.NET` Testcontainers `4.17.0` (`ServiceBusLite.Testcontainers`: `7` passed, `0` skipped, `0` failed) passed.
- **Container limit:** `tests/functions/smoke.cs` remains `linux/amd64`-only because its pinned `mcr.microsoft.com/azure-functions/dotnet-isolated:4.1055.300-4-dotnet-isolated10.0` digest publishes no `linux/arm64` manifest.

## Architecture guard

[`tests/architecture/guard.cs`](../../tests/architecture/guard.cs) verifies native execution and records host/process architecture, .NET SDK/runtime, Docker daemon/image platform, and bundled SQLite versions:

```sh
dotnet run --file tests/architecture/guard.cs -c Release -- --require-arch arm64
dotnet run --file tests/architecture/guard.cs -c Release -- --require-arch arm64 --image "$image"
```

The guard fails closed if host and process architectures differ, Rosetta emulation is detected, Docker or the image mismatches the host, Docker is missing when required, or `--require-arch` does not match. Use `--no-docker` for host-only checks. Both [`tests/integration.cs`](../../tests/integration.cs) and [`tests/docker/smoke.cs`](../../tests/docker/smoke.cs) invoke the guard automatically; run `bash .github/scripts/test-architecture-guard.sh` to test rejection cases.

## GitHub Actions

Dispatch **Integration → `arm64`** on the candidate revision:

```sh
gh workflow run integration.yml --ref main -f lane=arm64
```

Five `ubuntu-24.04-arm` jobs verify native execution before running Release conformance (including the 5-minute session handler), Chromium, executable/tool/OCI checks, packed Aspire, and packed Testcontainers against the same commit.

## Manual verification checklist

Run on a native ARM64 Linux host or Apple Silicon macOS with native `arm64` tooling and `linux/arm64` containers. Never use `--platform linux/arm64` on amd64, Rosetta, or an emulated VM as native evidence.

Record commit SHA, `uname -srm`, guard output, commands, and pass/fail/skip counts:

- [ ] Run the architecture guard with `--require-arch arm64`, then build the image and re-run with `--image "$image"`. Stop if refused.
- [ ] Run `dotnet build -c Release -warnaserror` and `dotnet test -c Release` (covering `RestartRecoveryTests`, `TopicSchedulingTests`, and `DurablePublishTests`).
- [ ] Run `dotnet run --file tests/docker/smoke.cs -c Release` or `dotnet run --file tests/integration.cs -c Release -- oci` (non-root Linux user + Docker).
- [ ] Run `dotnet run --file tests/integration.cs -c Release -- aspire` where supported; record macOS/Docker Desktop limits separately.
- [ ] Run `dotnet run --file tests/integration.cs -c Release -- testcontainers` to verify the packed `ServiceBusLite.Testcontainers` package and live ARM64 container consumption.
- [ ] Optionally run `dotnet run --file tests/integration.cs -c Release -- browser` where native ARM64 Chromium is available.
- [ ] Run `SERVICEBUSLITE_SESSION_LONG_RUNNING=YES dotnet test tests/ServiceBusLite.Conformance -c Release --filter FullyQualifiedName~Official_sdk_session_processor_completes_after_handler_longer_than_five_minutes` and confirm 1 passed test (not skipped).
- [ ] Compare against `linux/amd64` results and leave unverified platforms unclaimed.
