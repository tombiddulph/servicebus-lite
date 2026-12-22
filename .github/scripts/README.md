# CI entry points

**Test** runs the Release build with warnings as errors, solution tests, and
independent Python, JavaScript, Java and Go SDK checks on PRs and pushes to `main`.
Each job uses a fresh GitHub-hosted `ubuntu-24.04` VM. The SDK clients use
loopback ports 5672 and 5300, and each SDK job installs its own tool under
`RUNNER_TEMP`. Dependencies are restored on the VM from the configured sources.

**Integration** runs manually from Actions. Choose one lane or `all` for
parallel Ubuntu VMs. Each VM has private NuGet caches and .NET 11. The
[file-based app](../../tests/integration.cs) runs the same checks locally
from the repository root. It installs the pinned Chromium shell for browser
and OCI tests. Install Chromium's OS dependencies separately outside Actions.

| Lane | Owner entry point | Required evidence |
| --- | --- | --- |
| `browser` (#102) | `dotnet run --file tests/integration.cs -c Release -- browser` | Run the [Playwright project](../../tests/ServiceBusLite.UI.Tests/README.md) with test discovery required. |
| `oci` (#99) | `dotnet run --file tests/integration.cs -c Release -- oci` | Docker daemon, persistence, packaging, version and offline Explorer checks. |
| `aspire` | `dotnet run --file tests/integration.cs -c Release -- aspire` | Docker daemon, packed hosting library, isolated AppHosts, readiness, tool and SDK checks without skips. |
| `masstransit` | `dotnet run --file tests/integration.cs -c Release -- masstransit` | Private broker on 15671/15301, `MassTransit.Azure.ServiceBus.Core` 8.5.13 live probe with required local-only overrides, reproduced blockers and restart topology checks. |

Use synthetic fixtures, ephemeral loopback ports and per-run storage. Close
processes and remove owned containers and volumes on failure too. Keep real
credentials and message contents out of fixtures, diagnostics and artifacts.
Use no external service credentials. CI filters test output, disables hang
dumps and uploads no traces, screenshots or logs. Reproduce failures locally
for details. No lane publishes packages or images.

## Architecture guard

Run `bash .github/scripts/test-architecture-guard.sh` to verify that the
[architecture guard](../../tests/architecture/guard.cs) accepts native evidence
and refuses required-architecture, image, daemon and process mismatches with
stubbed `uname` and `docker`. See [native ARM64 verification](../../docs/arm64.md)
for the manual native-ARM64 checklist.
