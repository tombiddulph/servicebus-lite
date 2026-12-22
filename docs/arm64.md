# Native ARM64 verification

**Status: native ARM64 is not yet verified.** [Issue #187](https://github.com/tombiddulph/servicebus-lite/issues/187) remains open until a run on native ARM64 hardware is recorded. The only runtime-verified container platform is `linux/amd64` (see [local evidence](#recorded-local-evidence-linux-amd64)); the base images advertise `linux/arm64`, but that is not runtime evidence and no ARM64 support claim is made. Multi-architecture publishing remains subject to [#147](https://github.com/tombiddulph/servicebus-lite/issues/147).

## Architecture guard

[`tests/architecture/guard.cs`](../tests/architecture/guard.cs) records the native host and process architecture, .NET SDK/runtime, Docker client/server/daemon, optional image platform/id/version, and the bundled SQLite and `Microsoft.Data.Sqlite` versions:

```sh
dotnet run --file tests/architecture/guard.cs -c Release -- --require-arch arm64
dotnet run --file tests/architecture/guard.cs -c Release -- --require-arch arm64 --image "$image"
```

The guard exits nonzero when the host architecture differs from the .NET process, Apple Silicon Rosetta is detected, the Docker daemon or image architecture differs from the host, Docker is unavailable when required, or `--require-arch` does not match the host. Emulated or cross-architecture runs are refused rather than recorded as native evidence. Use `--no-docker` only for host-only checks. Both [the integration app](../tests/integration.cs) and [the Docker smoke test](../tests/docker/smoke.cs) run the guard automatically; run `bash .github/scripts/test-architecture-guard.sh` to test the guard's rejection cases.

## Manual checklist for native ARM64

Use a native Linux ARM64 runner or Apple Silicon macOS with a native `arm64` terminal/toolchain and Docker Desktop running Linux `linux/arm64` containers. Do not use `--platform linux/arm64` on an amd64 host, an x86_64/Rosetta .NET SDK, or an emulated VM for a native support claim.

Record the date, commit SHA, owner, hardware/OS/kernel (`uname -srm`), guard output, commands, and pass/fail/skip counts on issue #187:

- [ ] Confirm native host and container runtime: run the host guard with `--require-arch arm64`, then build the image and run it with `--image "$image"`. Record host, process, Docker and image architecture, .NET SDK/runtime, Docker client/server, image id/version, and SQLite versions. Stop if the guard refuses the environment.
- [ ] Run the standalone and installed-tool checks: `dotnet build -c Release -warnaserror`, `dotnet test -c Release`, and the `oci` lane below. Record pass/fail/skip counts. Include the SQLite restart, schedule and dead-letter conformance cases (`RestartRecoveryTests`, `TopicSchedulingTests`, `DurablePublishTests`).
- [ ] Run container and offline Explorer checks on the native host: `dotnet run --file tests/docker/smoke.cs -c Release` or the full `dotnet run --file tests/integration.cs -c Release -- oci` lane (requires a non-root Linux user and Docker). The smoke checks startup, health, AMQP, HTTP administration, Explorer opt-in/offline assets, read-only storage failure, memory isolation, and SQLite replacement with a scheduled message and a dead-lettered message. The `oci` lane also checks the published executable and installed tool with Explorer on/off, packaging, and version coherence.
- [ ] Verify the Aspire flow where supported: `dotnet run --file tests/integration.cs -c Release -- aspire` with Docker and the Aspire 17 CLI bundle. Record macOS-specific limitations separately (for example Docker Desktop Linux VM, loopback mapping, Aspire/DCP availability, or Chromium/host limitations) instead of inferring parity with amd64.
- [ ] Optionally run `dotnet run --file tests/integration.cs -c Release -- browser` on a host with native ARM64 Chromium/Playwright support.
- [ ] Once session support lands, run `SERVICEBUSLITE_SESSION_LONG_RUNNING=YES dotnet test tests/ServiceBusLite.Conformance -c Release --filter FullyQualifiedName~Official_sdk_session_processor_completes_after_handler_longer_than_five_minutes`. Record the elapsed time and require one passing test; a skip or empty filter does not verify lock renewal.
- [ ] Compare the results with the amd64 table below and record exact supported platforms. Leave unverified platforms unclaimed and keep multi-architecture publishing under #147.

## Recorded local evidence: Linux amd64

Source: `bcfc2bc` plus the #187 architecture guard and smoke changes. Date: 2026-12-22. Host: Debian GNU/Linux 13 (trixie), kernel `7.0.14-30-pve`, `x86_64` (`linux/amd64`). Versions: .NET SDK 11.0.101, .NET 11.0.1, Docker client/server 29.10.2, SQLite 3.53.4 (`Microsoft.Data.Sqlite` 11.0.1), image version `0.1.0-preview.1` on `linux/amd64`.

| Check | Result |
|---|---|
| Architecture guard | `native=yes`, `emulation=none`: host `linux/amd64` (`x86_64`), process `linux-x64` (`amd64`), Docker daemon `linux/amd64`, image `linux/amd64`, SQLite 3.53.4. |
| Guard rejection fixtures | `bash .github/scripts/test-architecture-guard.sh` passed, including required-arch mismatch, emulated image, emulated daemon, emulated process, and `--no-docker` cases. |
| Docker smoke | `dotnet run --file tests/docker/smoke.cs -c Release` passed: read-only startup failure, SQLite first start and replacement with queue/message, scheduled activation, dead-letter body/reason, and memory isolation/replacement, with Explorer on/off. |
| Standalone conformance | Targeted .NET run passed 15 tests covering restart recovery, topic schedules after restart, durable publish, AMQP queue management, and SDK round trips. The full solution test run also had two unrelated environment-sensitive failures (`PackagedToolTests` tool install timeout and `TraceCorrelationTests`), not touched by #187. |
| Native ARM64 | Not run: no native ARM64 hardware was available. Emulated results are refused by the guard and are not evidence; #187 stays open. |
