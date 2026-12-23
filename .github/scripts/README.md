# CI entry points

**Test** runs automatically on PRs and pushes to `main` across fresh `ubuntu-24.04` VMs: Release build (`-warnaserror`), solution tests, the isolated Docker identity probe, and installed-tool Python, JavaScript, Java, and Go SDK checks (ports `5672`/`5300`).

**Integration** runs manually from Actions (pick a single lane, `all`, or `arm64`). Run the lanes locally from the repository root using the commands below (install Chromium's OS dependencies separately outside Actions):

| Lane | Command | Scope |
| --- | --- | --- |
| `browser` | `dotnet run --file tests/integration.cs -c Release -- browser` | [Playwright Explorer suite](../../tests/ServiceBusLite.UI.Tests/README.md) with test discovery required. |
| `oci` | `dotnet run --file tests/integration.cs -c Release -- oci` | Docker persistence, packaging, version coherence, and offline Explorer on/off checks. |
| `aspire` | `dotnet run --file tests/integration.cs -c Release -- aspire` | Packed Aspire library, isolated AppHosts, readiness, tool, and SDK checks (no skips). |
| `masstransit` | `dotnet run --file tests/integration.cs -c Release -- masstransit` | `MassTransit.Azure.ServiceBus.Core` 8.5.13 probe on ports `15671`/`15301` with local overrides and restart checks. |
| `rust` | `bash tests/rust/run.sh` | [Rust SDK probe](../../tests/rust/README.md) over AMQPS on ports `5671`/`15302` using a temporary certificate. |
| `identity` | `bash tests/identity/run.sh docker` | [Synthetic managed identity](../../docs/managed-identity.md) with both .NET credentials on fixed loopback ports `15671`, `15301` and `15303` inside one network-isolated container. |

All lanes use synthetic fixtures, loopback ports and per-run storage, clean up containers/volumes on failure, use no external credentials, upload no logs/traces/screenshots, and never publish artefacts.

## Architecture guard

Run `bash .github/scripts/test-architecture-guard.sh` to verify [`tests/architecture/guard.cs`](../../tests/architecture/guard.cs) accepts native runs and rejects architecture mismatches using stubbed `uname` and `docker`. See [native ARM64 verification](../../docs/maintainers/arm64.md).
