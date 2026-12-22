# Native ARM64 verification

The standalone broker, installed .NET tool, and local container are verified natively on `linux/arm64` and `linux/amd64`. Apple Silicon, macOS loopback mapping, Docker Desktop, and macOS Aspire/DCP remain unverified; see [compatibility.md](../compatibility.md). Multi-architecture publishing remains subject to [release approval](release-runbook.md).

## Native Linux ARM64 status

Verified on GitHub-hosted `ubuntu-24.04-arm` (`linux-arm64`, .NET 11, bundled SQLite via `Microsoft.Data.Sqlite`, native `linux/arm64` Docker daemon and image):

- **Release and SDK conformance:** Full solution suite plus the 5-minute session handler passed.
- **Browser and Aspire:** Headless Chromium and packed Aspire integration suites passed.
- **Docker and artefacts:** Startup, HTTP administration, AMQP, SQLite replacement with scheduled and dead-lettered messages, and offline Explorer on/off passed across executable, tool, and container image.

Linux ARM64 results do not establish macOS or Docker Desktop parity.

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

Four `ubuntu-24.04-arm` jobs verify native execution before running Release conformance (including the 5-minute session handler), Chromium, executable/tool/OCI checks, and packed Aspire against the same commit.

## Manual verification checklist

Run on a native ARM64 Linux host or Apple Silicon macOS with native `arm64` tooling and `linux/arm64` containers. Never use `--platform linux/arm64` on amd64, Rosetta, or an emulated VM as native evidence.

Record commit SHA, `uname -srm`, guard output, commands, and pass/fail/skip counts:

- [ ] Run the architecture guard with `--require-arch arm64`, then build the image and re-run with `--image "$image"`. Stop if refused.
- [ ] Run `dotnet build -c Release -warnaserror` and `dotnet test -c Release` (covering `RestartRecoveryTests`, `TopicSchedulingTests`, and `DurablePublishTests`).
- [ ] Run `dotnet run --file tests/docker/smoke.cs -c Release` or `dotnet run --file tests/integration.cs -c Release -- oci` (non-root Linux user + Docker).
- [ ] Run `dotnet run --file tests/integration.cs -c Release -- aspire` where supported; record macOS/Docker Desktop limits separately.
- [ ] Optionally run `dotnet run --file tests/integration.cs -c Release -- browser` where native ARM64 Chromium is available.
- [ ] Run `SERVICEBUSLITE_SESSION_LONG_RUNNING=YES dotnet test tests/ServiceBusLite.Conformance -c Release --filter FullyQualifiedName~Official_sdk_session_processor_completes_after_handler_longer_than_five_minutes` and confirm 1 passed test (not skipped).
- [ ] Compare against `linux/amd64` results and leave unverified platforms unclaimed.
