# Explorer performance with a 100,000-message backlog

[Benchmark source](../tests/ServiceBusLite.UI.Tests/ManagementPerformance.cs) · Private issue `#145`. All commit IDs below refer to the original private repository.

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

### Follow-up · 2026-12-22

The baseline recounted resident entries and scanned deadlines even for an exact lookup.
The broker now maintains counts on transitions, uses the sequence index for exact reads
and skips deadline scans until work might be due. Deep pages still walk earlier keys.

One sequential run per store on the same machine, with the queue changes in progress
before the final lock-release TTL fix in `dd8f005`. Other development work shared the
machine. Times in ms; warm values show the higher p95 of browsing with metadata capture
off and on. All three original latency targets held.

| Store | Interactive | Entity + 100 | Warm 100 | 256 B detail | 250 KiB detail | Reconnect + 100 (three cycles) |
|---|---:|---:|---:|---:|---:|---:|
| Memory | 529.6 | 101.9 | 37.5 | 31.6 | 43.2 | 71.6–81.2 |
| SQLite | 569.2 | 103.1 | 35.9 | 31.6 | 44.4 | 68.6–83.7 |

Completed pairs/s (pair p95 in ms):

| Store | Disabled | Idle | Browsing | Browsing + capture | Disconnected | Offline, circuit retained |
|---|---:|---:|---:|---:|---:|---:|
| Memory | 4,021 (0.3) | 6,454 (0.2) | 5,146 (0.3) | 4,088 (0.3) | 4,909 (0.3) | 5,730 (0.2) |
| SQLite | 148 (7.9) | 147 (7.8) | 139 (8.1) | 142 (9.9) | 159 (6.7) | 129 (9.7) |

Browsing throughput was 20% below idle in memory and 6% below idle on SQLite.
The 100-pair memory idle sample lasted only about 16 ms. Use repeated quiet runs for
comparisons. The bounded search returned a continuation before cancellation took effect
in both stores. The workflow completed 1,070 and 24 pairs respectively. No new cancellation
latency was measured. [Search tests](../tests/ServiceBusLite.Management.Tests/MessageSearchTests.cs)
also cancel during a detail read and verify that no further details are fetched.

| Store | Cold / open / warm heap (MiB) | After cycles 1 / 2 (MiB) | After offline expiry (MiB) | Time to zero circuits |
|---|---:|---:|---:|---:|
| Memory | 109.51 / 126.27 / 124.76 | 125.22 / 125.47 | 111.12 | 180.03 s |
| SQLite | 109.57 / 127.25 / 125.70 | 126.36 / 127.19 | 112.02 | 180.04 s |

Both stores completed another 110 pairs with the disconnected circuit retained.
After expiry, managed memory was below the warm baseline and within 2.5 MiB of cold.
The test cannot separate circuit disposal from other caches shrinking during the wait.

**Repeat on `5ec82d0`** (isolated source snapshot, one process at a time, memory / SQLite):
interactive 547 / 678 ms, first 100 rows 99 / 112 ms, worst detail p95 46 / 49 ms.
Idle throughput was 6,480 / 138 pairs/s, browsing 5,600 / 121 and browsing with
metadata capture 5,398 / 135. Search again returned a continuation before cancellation.
After three reconnects, the last circuit expired in 180.02 / 180.03 s. Cold, warm and
final heaps were 108.62 → 121.71 → 108.78 MiB and 108.88 → 123.75 → 111.32 MiB.

## Reproduce

Use the [browser test prerequisites](../tests/ServiceBusLite.UI.Tests/README.md) and the pinned Playwright Chromium shell. From the repository root in PowerShell:

```powershell
$project = 'tests/ServiceBusLite.UI.Tests'
$artifacts = Join-Path ([IO.Path]::GetTempPath()) 'sbl-management-perf'
dotnet build $project -c Release --artifacts-path $artifacts
$env:PLAYWRIGHT_BROWSERS_PATH = Join-Path $artifacts 'browsers'
pwsh -NoProfile -File "$artifacts/bin/ServiceBusLite.UI.Tests/release/playwright.ps1" install --only-shell chromium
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
Remove-Item Env:SBL_BENCHMARK, Env:DOTNET_TieredCompilation, Env:PLAYWRIGHT_BROWSERS_PATH
```

Use a dedicated shell. Each invocation should report one passed test. Run sequentially in separate test processes to isolate the heap, JIT and global circuit counters. Disabling tiered compilation avoids a change in code generation halfway through these short runs; this also affects startup. Ordinary test runs skip the benchmark. Checks cover behavior and progress; no latency or throughput target gates CI.

For a harness check, set `$env:SBL_BENCHMARK = 'small'` and run one round. This seeds 11,000 messages including 11 large bodies, browses sequences 8,000–10,000 in steps of 1,000 and measures 30 pairs in each fixed-length phase. Both sizes exercise the same history eviction, search and disconnect checks. Allow about three minutes **per invocation** for Blazor's default disconnected circuit retention alone, including in small mode.

## Workload

- Real loopback AMQP host, Azure SDK, administration server, Blazor and headless Chromium. A fresh `orders` queue per run, in memory or a temporary SQLite file (WAL, synchronous FULL). Both stores keep live messages in memory. Seed via SDK batches of up to 200: 99,900 × 256 B UTF-8 bodies and 100 × 250 KiB, every thousandth sent alone to fit the 256 KiB encoded limit. Setup and seeding are untimed.
- One producer starts a 256 B send while one receiver uses PeekLock and completes the head delivery. Await both before the next pair. Verify 100,000 active messages after every phase. Run 10 untimed warm-up pairs per phase, then 100 pairs for disabled, idle and disconnected, or as many pairs as finish during the viewer workflow. Rates include client and server work for a single stream of completions.
- Fixed order: administration without Explorer; Explorer enabled without viewers; browsing; same browsing with metadata history enabled; cancel a body search; both viewers disconnected. Disable and clear history after seeding until the capture phase. This explicitly varies the host's `History.Enabled` switch; the production host defaults to capturing metadata. No payload capture or telemetry exporter.
- First load starts with navigation to `/$explorer/entities` in a fresh page and ends at the enabled interactive skip button. Selecting `orders` ends when row 100 appears. These two samples precede concurrent traffic and exclude browser launch and server startup.
- During browsing one viewer jumps to sequences 50,000 through 69,000 in steps of 1,000. Time Enter to the expected 100th sequence, then Enter to the expected textarea length for the second (small) and first (large) deliveries. Includes Playwright input, server work, transport, rendering and DOM polling. A second Activity tab is frozen via Chromium's lifecycle API. This simulates a viewer that stops processing updates, without injecting network delay.
- Each run checks the history eviction gap after 100,000 publishes (10,000 retained, 256 per read), shared sample-list identity across two metric readers, completed settlements after a paused history cursor, and a 1,000-summary no-match search with continuation. Start an absent-term body search and click Cancel as soon as the button appears. Time acknowledged cancellations only. If the search wins the race, require partial results with a continuation.
- Measure managed memory using `GC.GetTotalMemory(true)` before opening pages, with both open after cancellation, and after explicit `Blazor.disconnect()`, page close and another 110 pairs. Require `aspnetcore.components.circuit.active` to return to zero. The last reading is the **warm disconnected heap**. It includes the test host, SDK, queue, caches and retained history; Chromium and native SQLite allocations are outside this measurement.

### Reconnect and recovery

After the throughput phases, run three cycles with capture still enabled. In each fresh tab, close the Blazor WebSocket with code 4001, wait for a replacement socket and the reconnect dialog to clear, then select `orders`. `reconnect + 100` covers socket closure through rendering row 100. Require one active circuit and exactly one new circuit per tab across the whole run. Jump to the first benchmark sequence and verify both detail sizes again before recording the open heap.

The first two cycles disconnect explicitly. In the third, take the browser context offline, close the socket, wait for the connection-loss dialog and close the tab offline to prevent a disconnect beacon. Run another 10 warm-up and 100 measured pairs while the circuit is retained. Require one remaining circuit and record the retained heap, then wait up to four minutes for the active count to reach zero with the server still running. This simulates loss of the browser connection without killing a browser process.

After each cycle report time from disconnect initiation through cleanup, the closed heap and its change from the **same** warm disconnected heap. Require zero active circuits and at most **4 MiB** of additional managed memory after collection. This is a local regression budget for cumulative growth over three cycles, allowing for runtime caches and history changes. Smaller leaks, longer sessions and recovery to the cold pre-UI heap remain outside this check.

**Scaled harness check · 2026-12-22.** One 11,000-message run per store, using the updated harness with `c9c1993`, .NET 11.0.1 and Chromium 161.0.8219.4. The two test processes ran concurrently, so use these observations only to verify the workflow. All six reconnects succeeded. Both stores completed 40 pairs after the offline close with one circuit still retained, then reached zero circuits without stopping the server.

| Store | Warm heap (MiB) | After cycles 1 / 2 (MiB) | Offline, retained (MiB) | After expiry (MiB) | Time to zero |
|---|---:|---:|---:|---:|---:|
| Memory | 29.58 | 31.64 / 32.64 | 34.10 | 19.56 | 180.02 s |
| SQLite | 28.68 | 30.03 / 31.91 | 34.71 | 19.10 | 180.03 s |

The heap rose after each immediate disconnect. After expiry it fell below the warm reading and remained above the 17.01 MiB cold reading in both stores. Other managed caches can shrink during the three-minute wait, so the difference cannot be attributed entirely to circuit disposal.
