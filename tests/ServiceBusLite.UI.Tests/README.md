# Browser tests

Run this project explicitly from the repository root (it stays outside the default solution). Requires .NET 11, PowerShell 7 and the [Playwright Chromium system dependencies](https://playwright.dev/dotnet/docs/ci).

```powershell
$project = 'tests/ServiceBusLite.UI.Tests'
$work = Join-Path ([IO.Path]::GetTempPath()) 'servicebus-lite-ui-tests'
$artifacts = Join-Path $work 'artifacts'
$env:PLAYWRIGHT_BROWSERS_PATH = Join-Path $work 'browsers'
dotnet build $project -c Release --artifacts-path $artifacts
pwsh -NoProfile -File "$artifacts/bin/ServiceBusLite.UI.Tests/release/playwright.ps1" install --only-shell chromium
dotnet test $project -c Release --no-build --artifacts-path $artifacts --results-directory "$work/results"
```

The install step downloads the pinned headless browser into the temporary cache; no running emulator or Azure credentials are required.

Add workflows in separate test files. `BrowserBroker.RunAsync(output, sqlite, workflow)` starts the native broker and headless administration listener with `samples/Config.json`, then connects `ExplorerHostServer` to it through the real local management IPC channel. Use relative paths with `broker.Page`, verify broker state with `broker.Client`, and use `broker.AdministrationConnectionString` for SDK administration; the fixture cleans up its hosts and temporary directory on exit. Tests that do not need interactive UI use `NativeHeadlessBroker.RunAsync` or `NativeAdministrationServer` directly. `BrowserBroker` uses the default un-instanced local management channel (`ServiceBusLite.Broker.Management.v1`, without setting `Instance` / `SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE`), which allows one active default channel per OS user, so the project disables xUnit parallelization.

Use `page.OpenExplorerAsync(url)` and `page.ReloadExplorerAsync()` for Explorer workflows: they retry navigation once if a Docker network change triggers `net::ERR_NETWORK_CHANGED`, while keeping other resource failures visible. Keep direct Playwright navigation for performance measurements and non-Explorer pages.

Screenshots, videos and traces are disabled by default; see [browser-safety.md](../../docs/browser-safety.md).
