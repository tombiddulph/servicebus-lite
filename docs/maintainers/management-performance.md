# Explorer performance with a 100,000-message backlog

Benchmark source: [`ManagementPerformance.cs`](../../tests/ServiceBusLite.UI.Tests/ManagementPerformance.cs).

## Local targets

| Metric | Target |
|---|---|
| First interactive load (`/$explorer/entities`) | < 2,000 ms |
| Initial entity load (100 rows) | < 500 ms |
| Message detail load (256 B or 250 KiB) | < 200 ms |
| Cumulative managed heap growth across 3 reconnect cycles | ≤ 4 MiB above warm disconnected heap |
| Disconnected Blazor circuits after expiry | 0 active circuits |

Checks enforce functional correctness, cancellation/progress, circuit cleanup, and the 4 MiB reconnect growth cap; latency and throughput targets do not gate CI.

## Latest reference results

Measured sequentially in isolated Release processes (`.NET 11.0.1`, Chromium headless shell, `DOTNET_TieredCompilation=0`) against a 100,000-message `orders` backlog (99,900 × 256 B + 100 × 250 KiB bodies) after broker count-tracking and sequence-index optimisations.

### UI latency (ms; warm values show worst p95 across capture off/on)

| Store | First interactive | Entity + 100 | Warm 100 | 256 B detail | 250 KiB detail | Reconnect + 100 (3 cycles) |
|---|---:|---:|---:|---:|---:|---:|
| Memory | 530 | 102 | 38 | 32 | 43 | 72–81 |
| SQLite | 569 | 103 | 36 | 32 | 44 | 69–84 |

### Concurrent AMQP throughput — completed send/complete pairs/s (pair p95 ms)

| Store | UI disabled | Idle | Browsing | Browsing + capture | Disconnected | Offline, circuit retained |
|---|---:|---:|---:|---:|---:|---:|
| Memory | 4,021 (0.3) | 6,454 (0.2) | 5,146 (0.3) | 4,088 (0.3) | 4,909 (0.3) | 5,730 (0.2) |
| SQLite | 148 (7.9) | 147 (7.8) | 139 (8.1) | 142 (9.9) | 159 (6.7) | 129 (9.7) |

### Managed heap and circuit cleanup

| Store | Cold / open / warm heap (MiB) | After cycles 1 / 2 (MiB) | After offline expiry (MiB) | Time to zero circuits |
|---|---:|---:|---:|---:|
| Memory | 109.5 / 126.3 / 124.8 | 125.2 / 125.5 | 111.1 | 180.0 s |
| SQLite | 109.6 / 127.3 / 125.7 | 126.4 / 127.2 | 112.0 | 180.0 s |

In both stores, managed memory returned within ~2.5 MiB of cold after the 3-minute default Blazor disconnected circuit timeout. Bounded body search returned a continuation before cancellation took effect; [`MessageSearchTests.cs`](../../tests/ServiceBusLite.Management.Tests/MessageSearchTests.cs) separately verifies cancellation during detail fetches.

## Issue #38 secondary-index regression check

One before/after in-memory run of the 100,000-message backlog on the same host (`.NET 11.0.1`, Chromium headless shell, `DOTNET_TieredCompilation=0`). Single-run throughput on a shared host is noisy; browsing latencies show worst p50/p95 across browsing and capture phases.

### Concurrent AMQP throughput — completed send/complete pairs/s (pair p95 ms)

| Store | UI disabled | Idle | Browsing | Browsing + capture | Disconnected | Offline, circuit retained |
|---|---:|---:|---:|---:|---:|---:|
| Before | 7,017 (0.2) | 5,476 (0.2) | 5,187 (0.4) | 5,192 (0.4) | 6,008 (0.2) | 6,462 (0.3) |
| After | 7,310 (0.2) | 6,437 (0.2) | 5,121 (0.4) | 4,821 (0.4) | 7,372 (0.2) | 6,512 (0.2) |

### UI latency (ms)

| Metric | Before p50 / p95 | After p50 / p95 |
|---|---:|---:|
| First interactive | 636 / — | 650 / — |
| Entity + 100 | 113 / — | 118 / — |
| Warm 100 rows | 37.1 / 45.4 | 37.8 / 55.3 |
| 256 B detail | 37.3 / 43.0 | 41.1 / 45.4 |
| 250 KiB detail | 35.2 / 41.1 | 37.7 / 41.1 |

Warm closed managed heap increased from 122.9 to 131.9 MiB on the seeded backlog (ordered/active/session/lock indexes and deadline heap); reconnect growth stayed within the 4 MiB cap (maximum 0.74 MiB after the change).

### SQLite write-path before/after (issue #39)

Measured with the same 100,000-message backlog, Azure SDK send/receive/complete pair, loopback AMQP host, administration server, and disabled history as the benchmark's `disabled` phase above, on ext4 (`BENCH_DIR` outside `/tmp`), `.NET 11.0.1`, `DOTNET_TieredCompilation=0`, and 300 measured pairs after 10 warm-up pairs. The browser phases were not rerun in the optimisation environment (Chromium was unavailable), so the table above remains the last full-UI reference.

| Build | SQLite `synchronous` | Completed pairs/s | Pair p95 (ms) |
|---|---|---:|---:|
| Before (`45f14d9`) | `FULL` | 139.5 median across 5 runs (88.6–195.3) | 10.1 |
| After, lifecycle updates + prepared commands + `RETURNING` | `FULL` | 188.2 (186.9–189.5) | 8.6 |
| After, default | `NORMAL` | 1,468.6 (1,290.6–1,646.7) | 0.8 |

The `FULL` row isolates the write-path reductions (lifecycle-only updates, cached prepared commands, single-round-trip sequence allocation, periodic duplicate-history pruning); the `NORMAL` row adds WAL's reduced sync frequency. Rates varied with shared-host load.

## Workload summary

- Real loopback AMQP host, Azure SDK producer/consumer pair (PeekLock + Complete), Kestrel administration server, Blazor Explorer, and headless Chromium against in-memory and WAL SQLite stores. The reference table above used `synchronous=FULL`; the current default is `NORMAL` (see [storage durability](../migration.md#runtime-administration-and-storage)).
- Exercises six phases in order: UI disabled → idle → browsing sequences 50,000–69,000 with a frozen Activity tab → browsing with metadata capture on → cancelled absent-term body search → disconnected.
- Verifies history eviction after 100,000 publishes (10,000 retained), shared metric sample lists, and three WebSocket disconnect/reconnect cycles (two explicit, one offline tab close) until `aspnetcore.components.circuit.active` reaches `0`.

## Reproduce

Follow the [browser test prerequisites](../../tests/ServiceBusLite.UI.Tests/README.md), then run from the repository root in a dedicated PowerShell session:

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

Run sequentially in separate processes to isolate heap, JIT, and circuit counters. For a faster harness check, set `$env:SBL_BENCHMARK = 'small'` (11,000 messages, 30 pairs per phase); allow ~3 minutes per invocation for Blazor's default circuit retention timeout even in `small` mode. Ordinary `dotnet test` runs skip the benchmark.
