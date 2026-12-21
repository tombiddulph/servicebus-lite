# CI entry points

**Test** runs the Release build with warnings as errors, solution tests, and
independent Python and JavaScript tool smokes on PRs and pushes to `main`.
Each job needs its own ARC pod: the SDK clients use loopback ports 5672 and
5300, and each job installs its own tool under `RUNNER_TEMP`.

**Integration** runs manually from Actions. Choose one lane or `all` for
parallel Ubuntu VMs. Missing inputs fail before setup. Each VM has a private
`TMPDIR`, .NET 11, and only the selected lane's additional setup.

| Lane | Owner entry point | Required evidence |
| --- | --- | --- |
| `browser` (#102) | [Playwright project](../../tests/ServiceBusLite.UI.Tests/README.md) | Build, install Chromium with PowerShell 7, run the Release tests with test discovery required. |
| `oci` (#99) | `dotnet run --file tests/docker/smoke.cs -c Release` | Docker daemon, local image checks, exit zero and print `Docker smoke: OK`. |
| `aspire` | `bash tests/aspire-smoke.sh` | Docker daemon, packed resource model, readiness and SDK checks, exit zero and print `Aspire smoke: OK`. Distributed sample coverage follows in #141. |

Use synthetic fixtures, ephemeral loopback ports and per-run storage. Close
processes and remove owned containers and volumes on failure too. Keep real
credentials and message contents out of fixtures, diagnostics and artifacts.
Use no external service credentials. CI filters test output, disables hang
dumps and uploads no traces, screenshots or logs. Reproduce failures locally
for details. No lane publishes packages or images.

## Runner cache

From the repository root, `bash .github/scripts/dotnet-deps.sh` fingerprints
restore inputs by relative path and content, ignoring CRLF differences and
generated directories. The runner image must copy these same inputs with
their relative paths and run the script from its warmup root. Write its output
to `/opt/ci-cache/dotnet-deps.sha256` after verifying an offline solution restore.
The cache must contain all packages needed by the solution and the tool.
Older or missing fingerprints select the configured NuGet sources.

Run `bash .github/scripts/test-dotnet-deps.sh` to check cache selection in a
temporary fixture with a stub `dotnet`. This requires no network or runner.
