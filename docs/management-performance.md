# Explorer performance with a 100,000-message backlog

[Benchmark source](../tests/ServiceBusLite.UI.Tests/ManagementPerformance.cs) · [Issue #145](https://github.com/tombiddulph/servicebus-lite/issues/145)

## Local baseline · 2026-12-21

Windows 11 Pro 10.0.26300, i7-13700KF (16 cores / 24 logical processors), 64 GiB RAM, Samsung 980 PRO SSD. .NET SDK 11.0.101, runtime 11.0.1, Chromium 161.0.8219.4. Release build from the working tree based on `fb7c791`, including in-progress management changes. Concurrent builds and tests shared the machine. Treat the figures as exploratory; the fixed phase order, CPU scheduling, GC, browser polling and disk activity can all affect the comparisons.

All six runs passed the functional checks. Keep the proposed local targets: first interactive load under 2 s, entity with 100 rows under 500 ms, detail under 200 ms. The first two observations and the detail p95s were within target in every run. First load, initial selection and cancellation each have one observation per run, shown as min–max in milliseconds.

| Store | First interactive | Entity + 100 | Cancel acknowledged |
|---|---:|---:|---:|
| Memory | 513–733 | 88–224 | 30–42 |
| SQLite | 525–647 | 92–119 | 40–45 |

Warm interactions in milliseconds, **median run p50 / highest run p95**. Each cell covers three runs of 20 observations each. Percentiles use nearest rank within each run.

| Store / metadata capture | 100 summaries | 256 B detail | 250 KiB detail |
|---|---:|---:|---:|
| Memory / off | 30.3 / 39.8 | 30.1 / 36.0 | 40.6 / 47.1 |
| Memory / on | 29.2 / 34.7 | 30.2 / 31.9 | 40.3 / 44.1 |
| SQLite / off | 22.7 / 50.3 | 30.1 / 33.1 | 40.1 / 57.2 |
| SQLite / on | 31.2 / 37.9 | 29.9 / 32.5 | 40.2 / 45.0 |

AMQP throughput in **completed pairs/s**, median (range), and median of the per-run pair p95s in milliseconds:

| Phase | Memory | p95 ms | SQLite | p95 ms |
|---|---:|---:|---:|---:|
| UI disabled | 266 (119–360) | 4.8 | 90 (59–106) | 15.7 |
| Enabled idle | 286 (120–332) | 3.9 | 94 (80–107) | 14.0 |
| Browsing | 240 (160–283) | 7.0 | 79 (51–87) | 15.3 |
| Browsing + capture | 262 (211–268) | 6.7 | 79 (73–92) | 17.4 |
| After disconnect, capture on | 329 (323–354) | 3.7 | 86 (86–98) | 14.3 |

Browsing reduced median throughput by about 16% versus idle in both stores. SQLite pair p95 reached **74.6 ms** in one browsing run (15.1 and 15.3 ms in the others). Settlement continued in all runs, including 17–65 pairs during the search workflow. Even the disabled memory baseline varied threefold. These samples cannot isolate a small capture cost or establish that capture improves throughput.

Median managed MiB before opening / with viewers / after disconnect: **108.62 / 125.95 / 124.51** in memory and **108.60 / 124.70 / 123.26** with SQLite. Active circuits went 0 → 1 → 2 → 0. Only 1.43–1.44 MiB was recovered immediately. The post-disconnect heap still included warmed UI services and populated history; full recovery to the pre-UI baseline was not observed.

### What to investigate

`MessageQueue.Inspect` processes due work and counts all resident entries under the shared broker lock, including on exact lookup. `Receive` and `Complete` also scan for due work. Profile lock wait time and these scans on an idle machine before attributing changes to history. A targeted experiment would separate exact detail lookup from recounting, preserving expiry semantics. Rerun the same workload and compare both UI latency and completion rates.

A separate single-tab probe closed Chromium's page without calling `Blazor.disconnect()`. Both stores completed another 110 pairs, but one circuit was still active at that point. A lost connection can be retained for reconnection. The repeatable run below explicitly sends the disconnect beacon, so it tests graceful disposal. It does not establish eventual cleanup after a crash or rule out growth over many reconnects.

## Reproduce

Use the [browser test prerequisites](../tests/ServiceBusLite.UI.Tests/README.md) and the pinned Playwright Chromium shell. From the repository root in PowerShell:

```powershell
$project = 'tests/ServiceBusLite.UI.Tests'
$artifacts = Join-Path ([IO.Path]::GetTempPath()) 'sbl-management-perf'
dotnet build $project -c Release --artifacts-path $artifacts
# If using a separate browser cache, set PLAYWRIGHT_BROWSERS_PATH as in the browser test README.
$env:SBL_BENCHMARK = '1'
$env:DOTNET_TieredCompilation = '0'
foreach ($run in 1..3) {
    foreach ($sqlite in 'False','True') {
        dotnet test $project -c Release --no-build --artifacts-path $artifacts `
            --filter "FullyQualifiedName~ManagementPerformance&DisplayName~$sqlite" `
            --logger 'console;verbosity=detailed'
        if ($LASTEXITCODE) { throw "Benchmark failed: round $run SQLite=$sqlite" }
    }
}
Remove-Item Env:SBL_BENCHMARK, Env:DOTNET_TieredCompilation
```

Use a dedicated shell. Each invocation should report one passed test. Run sequentially in separate test processes to isolate the heap, JIT and global circuit counters. Disabling tiered compilation avoids a change in code generation halfway through these short runs; this also affects startup. Ordinary test runs skip the benchmark. Checks cover behavior and progress; no latency or throughput target gates CI.

## Workload

- Real loopback AMQP host, Azure SDK, administration server, Blazor and headless Chromium. A fresh `orders` queue per run, in memory or a temporary SQLite file (WAL, synchronous FULL). Both stores keep live messages in memory. Seed via SDK batches of up to 200: 99,900 × 256 B UTF-8 bodies and 100 × 250 KiB, every thousandth sent alone to fit the 256 KiB encoded limit. Setup and seeding are untimed.
- One producer starts a 256 B send while one receiver uses PeekLock and completes the head delivery. Await both before the next pair. Verify 100,000 active messages after every phase. Run 10 untimed warm-up pairs per phase, then 100 pairs for disabled, idle and disconnected, or as many pairs as finish during the viewer workflow. Rates include client and server work for a single stream of completions.
- Fixed order: administration without Explorer; Explorer enabled without viewers; browsing; same browsing with metadata history enabled; cancel a body search; both viewers disconnected. Disable and clear history after seeding until the capture phase. This explicitly varies the host's `History.Enabled` switch; the production host defaults to capturing metadata. No payload capture or telemetry exporter.
- First load starts with navigation to `/$explorer/entities` in a fresh page and ends at the enabled interactive skip button. Selecting `orders` ends when row 100 appears. These two samples precede concurrent traffic and exclude browser launch and server startup.
- During browsing one viewer jumps to sequences 50,000 through 69,000 in steps of 1,000. Time Enter to the expected 100th sequence, then Enter to the expected textarea length for the second (small) and first (large) deliveries. Includes Playwright input, server work, transport, rendering and DOM polling. A second Activity tab is frozen via Chromium's lifecycle API. This simulates a viewer that stops processing updates, without injecting network delay.
- Each run checks the history eviction gap after 100,000 publishes (10,000 retained, 256 per read), shared sample-list identity across two metric readers, completed settlements after a paused history cursor, and a 1,000-summary no-match search with continuation. Then start an absent-term body search in the browser and time Cancel to acknowledgement. Cancellation interrupts a bounded search on the backlog; it does not scan every body.
- Measure managed memory using `GC.GetTotalMemory(true)` before opening pages, with both open after cancellation, and after disconnect plus another 110 pairs. This includes the test host, SDK, queue, caches and retained history; Chromium and native SQLite allocations are outside this measurement. Track `aspnetcore.components.circuit.active` and require both circuits to leave memory after explicit `Blazor.disconnect()` and page close.
