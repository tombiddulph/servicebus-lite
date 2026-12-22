# Browser tests

Run this project explicitly from the repository root. It stays outside the default
solution. Use .NET 11, PowerShell 7 and a machine or dedicated CI image with the
[Playwright Chromium system dependencies](https://playwright.dev/dotnet/docs/ci).

```powershell
$project = 'tests/ServiceBusLite.UI.Tests'
$work = Join-Path ([IO.Path]::GetTempPath()) 'sbl-102'
$artifacts = Join-Path $work 'artifacts'
$env:PLAYWRIGHT_BROWSERS_PATH = Join-Path $work 'browsers'
dotnet build $project -c Release --artifacts-path $artifacts
pwsh -NoProfile -File "$artifacts/bin/ServiceBusLite.UI.Tests/release/playwright.ps1" install --only-shell chromium
dotnet test $project -c Release --no-build --artifacts-path $artifacts --results-directory "$work/results"
```

The install step downloads the pinned headless browser into the temporary cache.
Only this lane needs it. No running emulator or Azure credentials are required.

Add workflows in separate test files. `BrowserBroker.RunAsync(output, sqlite, workflow)`
starts the real loopback hosts in-process with `samples/Config.json`. Use relative
paths with `broker.Page` and verify broker state with `broker.Client`. The fixture
closes both and deletes its temporary directory even if the workflow throws.

Use `page.OpenExplorerAsync(url)` and `page.ReloadExplorerAsync()` for Explorer
workflows. Creating or removing a Docker bridge can make Chromium cancel pending
scripts and stylesheets with `net::ERR_NETWORK_CHANGED`. The helpers reload once
on that error during navigation, before any test actions. They leave ordinary
resource failures visible. Keep direct Playwright navigation for performance
measurements and non-Explorer pages.

Use synthetic messages. xUnit reports the storage mode and local endpoints.
Screenshots, videos and traces are disabled by default. Keep any captures and
test logs private.
