# Broker startup and working-set benchmark

[`startup.cs`](startup.cs) is a .NET 11 file-based app for measuring local broker startup, first AMQP round trip, CPU, memory and teardown using `Azure.Messaging.ServiceBus` **7.21.0**. It never builds the broker or pulls container images (`--pull=never`), runs only on dynamic loopback ports, and removes only the temporary directories, containers and volumes it creates (see [SECURITY.md](../../SECURITY.md)).

On pushes to `main` and manual runs, Native AOT reports Linux x64 and ARM64
results separately in the Actions job summaries. The [report script](../../.github/scripts/native-metrics.sh)
compares five in-memory launches with the previous successful `main` push
for the same RID. Only pushes retain the summary metrics (30 days).
If the baseline is missing, the report shows current values alone. Hosted
runner load varies; investigate repeated increases before treating a single
delta as a regression. These measurements do not block release.

## In-memory duplicate history and deadline indexes

Run from the repository root. For a baseline, copy just `queue-indexes.cs`
to the same relative path in a checkout of `972adf9` and repeat.

```sh
DOTNET_PROCESSOR_COUNT=2 DOTNET_TieredCompilation=0 dotnet run --file tests/benchmarks/queue-indexes.cs -c Release
```

Each row reports the median elapsed run of three after a 1,000-pair warm-up.
Inputs and backlog setup are outside the timed loop. Bytes per pair measure
managed allocation on the calling thread. The clock stays fixed except in
`reuse`, which advances one detection window every 2,000 IDs. `unique`,
`disabled` and `reuse` use receive-and-delete. The other rows use PeekLock
and complete, with absent, one-day or explicit `TimeSpan.MaxValue` TTL.
`mixed` keeps 5,000 active and 5,000 locked messages with one-day TTL.
The final columns count lock and expiry records before completion (peak),
after the loop, and after processing two minutes then two more days of
simulated time. Counts exclude heap capacity. Compare the disabled control
across runs to gauge host contention.

### Local index comparison (Linux x64, SDK 11.0.101)

Values show `972adf9` → indexed expiry and deadline compaction. The
disabled control varied substantially on this shared host, so the timings
indicate scaling only. The extra expiry index costs about 40 allocated bytes
per unique pair when every ID remains live.

| Detection | Pairs | Elapsed ms | Bytes/pair |
| --- | ---: | ---: | ---: |
| Disabled | 25k | 175 → 94 | 1240 → 1240 |
| Unique | 25k | 661 → 230 | 1447 → 1487 |
| Disabled | 50k | 474 → 286 | 1240 → 1240 |
| Unique | 50k | 2610 → 391 | 1452 → 1492 |
| Disabled | 100k | 385 → 496 | 1240 → 1240 |
| Unique | 100k | 7790 → 515 | 1457 → 1497 |
| Reuse | 100k | 1034 → 408 | 1341 → 1285 |

| PeekLock, 100k pairs | Pairs/s | Peak records | Post-settlement | +2 min | +2 days |
| --- | ---: | ---: | ---: | ---: | ---: |
| Absent TTL | 45819 → 92080 | 100000 → 1 | 100000 → 0 | 0 → 0 | 0 → 0 |
| One day | 33782 → 114507 | 200000 → 2 | 200000 → 0 | 100000 → 0 | 0 → 0 |
| MaxValue | 49288 → 126256 | 200000 → 2 | 200000 → 0 | 100000 → 0 | 100000 → 0 |
| Mixed | 35784 → 53174 | 215000 → 30066 | 215000 → 19142 | 115000 → 17071 | 0 → 0 |

## Sustained broker profiling (Linux, opt-in)

`profile.cs` runs a separate broker on disposable loopback ports. A single
SDK client sends, receives, checks the ID and completes one 256-byte message
at a time. It reports pairs/s, p95 and p99 pair latency, and broker CPU
time per pair after 200 warm-ups. Use
`memory` or `sqlite` and 10–600 measured seconds. Profiles cover the process
lifetime including startup. Run without the fourth argument for a control.
This workload differs from the backlog benchmark below.

Only profile synthetic workloads. Profiles can contain paths, method names
and host metadata. Use trusted, architecture-matched profiling libraries;
the broker loads them as native code. These tools stay outside the image.

### Unprofiled Linux x64 comparison (2026-12-23)

One client, separate Release broker processes, 15 seconds per run, three
rounds. Run `dotnet run --file tests/benchmarks/profile.cs -c Release -- BROKER memory 15`
and repeat with `sqlite`. For each storage mode rotate the order from
previous (`fee79f6`), managed, AOT to managed, AOT, previous and then AOT,
previous, managed. The new builds used the optimized implementation from
`bb404e6`, before the final review fixes. Each metric below is the median
of the three run values; ranges show all observed throughput variation.

| Storage | Broker | Pairs/s (range) | Broker CPU ms/pair | p95 ms | p99 ms |
| --- | --- | ---: | ---: | ---: | ---: |
| Memory | Previous | 6,705 (6,107–6,839) | 0.270 | 0.272 | 0.364 |
| Memory | Managed | 6,277 (5,924–6,742) | 0.240 | 0.292 | 0.373 |
| Memory | AOT | 6,496 (5,282–6,782) | 0.235 | 0.234 | 0.393 |
| SQLite | Previous | 4,501 (2,079–4,786) | 0.333 | 0.430 | 0.540 |
| SQLite | Managed | 4,071 (4,071–4,091) | 0.397 | 0.451 | 0.584 |
| SQLite | AOT | 4,291 (4,241–4,384) | 0.348 | 0.341 | 0.468 |

AOT median throughput was 3.1% lower in memory and 4.7% lower with SQLite
than the previous broker. AOT median p95 improved for both. The previous
SQLite broker had one slow run (6.008 ms p99); the shared host and short
samples limit confidence. These numbers describe serial round trips and
do not establish maximum throughput or the effect of thread-pool tuning.

### Managed broker

Extract the [Grafana .NET profiler](https://github.com/grafana/pyroscope-dotnet/releases)
for the host libc/architecture into its own directory. The harness sets
CoreCLR profiling, preload and CPU, allocation and contention settings only
for the child broker. The profiler pushes directly to Pyroscope. Version
1.6.3 loaded on Linux x64 with .NET 11.0.1 in local testing; verify runtime
support with Grafana before relying on this combination.

```sh
dotnet publish src/ServiceBusLite.Native -c Release -p:PublishAot=false -o bin/profile-managed
export PYROSCOPE_SERVER_ADDRESS=https://your-pyroscope-host
dotnet run --file tests/benchmarks/profile.cs -c Release -- \
  bin/profile-managed/ServiceBusLite.Native sqlite 60 /path/to/profiler
```

Look for `servicebus-lite-managed-sqlite` or `servicebus-lite-managed-memory`.
An exit code of zero verifies messaging, not server ingestion.

### Native AOT CPU profile without a host agent

Use the strict Linux publish with its matching `.dbg` beside the executable.
Install gperftools, GNU binutils, elfutils, the standalone
[`pprof`](https://github.com/google/pprof) tool and Grafana `profilecli`.
The raw `.prof` file must be a fresh path. This mode uses process-local CPU
sampling, with no eBPF permissions or CoreCLR profiler.

```sh
export SBL_LIBPROFILER=/absolute/path/to/libprofiler.so.0
broker=/absolute/path/to/ServiceBusLite.Native
work=$(mktemp -d)
dotnet run --file tests/benchmarks/profile.cs -c Release -- \
  "$broker" memory 60 "$work/broker.prof"
eu-unstrip -o "$work/broker" "$broker" "$broker.dbg"
pprof -symbolize=fastlocal -proto -output="$work/cpu.pb.gz" \
  "$work/broker" "$work/broker.prof"
pprof -symbolize=none -top "$work/cpu.pb.gz"
```

Use the same host and libraries as the recording. Passing just the `.dbg`
file as the binary can give incorrect addresses. Verify that the stack
contains broker methods before uploading:

```sh
pprof -symbolize=none -top -cum -focus=ServiceBusLite_Native "$work/cpu.pb.gz"
```

Sampling can include unresolved
system frames and can overrepresent spinning threads. Use an unprofiled
control to measure throughput. Upload explicitly to the trusted endpoint
using the time of upload, since the raw profile lacks a capture timestamp:

```sh
profilecli upload --url="$PYROSCOPE_SERVER_ADDRESS" --override-timestamp \
  --extra-labels=service_name=servicebus-lite-native-memory "$work/cpu.pb.gz"
```

## Startup cases

| Case | Storage | Config | Measured launches |
| --- | --- | --- | --- |
| `memory` | In-memory | Default single `orders` queue | `--samples` |
| `sqlite-reopen` | SQLite | Default single `orders` queue | 1 first-run `setup`, then `--samples` reopens of the same database |
| `entities-memory` | In-memory | Generated 100-queue config (`orders` + `bench-001`…`bench-099`) | `--samples` |
| `entities-sqlite-reopen` | SQLite | Generated 100-queue config | 1 first-run `setup`, then `--samples` reopens of the same database |

`sqlite` and `entities` are aliases for `sqlite-reopen` and `entities-memory`. Every launch checks HTTP `/health` and completes one send/receive/complete round trip on `orders`; 100-queue cases also verify all 100 queues via the .NET administration SDK. Leave `--ui off` for the headless broker. `--ui on` is for historical builds with an in-process Explorer.

## Queue throughput benchmark

[`queue-throughput.cs`](queue-throughput.cs) is an opt-in .NET 11 file-based app for comparing in-memory queue throughput. It seeds a 100,000-message backlog (99,900 × 256 B and 100 × 250 KiB), runs 200 warm-up send/receive/complete pairs, then measures 3,000 pairs and reports completed pairs/s, pair p95, process CPU per pair, and managed allocation per pair. It uses only a dynamic loopback port and portable .NET APIs; it does not require Docker, `/proc`, PowerShell, or `flock`.

Run from the repository root (Bash/zsh syntax; adapt the environment line for PowerShell):

```sh
DOTNET_TieredCompilation=0 dotnet run --file tests/benchmarks/queue-throughput.cs -c Release
```

Use `--warmup` and `--pairs` for shorter checks. To compare revisions, export each revision and copy the harness into its `tests/benchmarks/` directory so the relative `#:project` references build that revision. Run revisions in separate processes in alternating order and repeat the runs (for example, three rounds):

```sh
script="$(pwd)/tests/benchmarks/queue-throughput.cs"
for rev in 45f14d9 e8d41a8; do
  dir="$(mktemp -d "${TMPDIR%/}/sbl-queue-$rev.XXXXXX")"
  git archive "$rev" | tar -x -C "$dir"
  cp "$script" "$dir/tests/benchmarks/queue-throughput.cs"
  echo "== $rev =="
  (cd "$dir" && DOTNET_TieredCompilation=0 dotnet run --file tests/benchmarks/queue-throughput.cs -c Release)
  rm -rf "$dir"
done
```

This works on macOS (including Apple Silicon) and Linux without `flock` or other Linux-only tools. Avoid other CPU-heavy work during measurements.

## Prepare local targets

Requires the .NET 11 SDK (`global.json`) and, for Docker runs, a local image:

```sh
# Native publish executable
dotnet publish src/ServiceBusLite.Native -c Release -o /tmp/sbl-native

# Installed .NET tool from a local package feed
feed=/tmp/sbl-tool-feed; tools=/tmp/sbl-tool
dotnet pack src/ServiceBusLite.Tool -c Release -o "$feed"
version=$(dotnet msbuild src/ServiceBusLite.Tool/ServiceBusLite.Tool.csproj -getProperty:PackageVersion)
dotnet tool install ServiceBusLite --version "$version" --source "$feed" --tool-path "$tools"

# Local container image
docker build -t "servicebus-lite:0.2.0" .
```

## Run

Run from the repository root (Bash syntax; adapt paths and quoting for PowerShell):

```sh
dotnet run --file tests/benchmarks/startup.cs -c Release -- \
  --target native \
  --broker /tmp/sbl-native/ServiceBusLite.Native \
  --cases memory,sqlite-reopen,entities-memory,entities-sqlite-reopen \
  --samples 5 \
  --idle-ms 1000 \
  --output /tmp/sbl-bench-native.json

dotnet run --file tests/benchmarks/startup.cs -c Release -- \
  --target tool \
  --broker /tmp/sbl-tool/servicebus-lite \
  --samples 5 --output /tmp/sbl-bench-tool.json

dotnet run --file tests/benchmarks/startup.cs -c Release -- \
  --target docker \
  --image servicebus-lite:0.2.0 \
  --samples 5 --output /tmp/sbl-bench-docker.json
```

- Pass `--help` for all options, or `--cases memory --samples 1 --idle-ms 200` for a quick smoke check.
- Passing a `.dll` to `--broker` launches it via `dotnet`; pass installed tool/apphost executables directly.
- Any failed check or cleanup error exits non-zero.

## Metric glossary

- **`healthMs`**: Launch (`Process.Start` or `docker start`) to `/health` HTTP 200 with `{"ready":true}`. Includes `launchCallMs` and up to `--poll-ms` polling quantisation; Docker `createMs` is reported separately.
- **`firstAmqpMs` / `postHealthAmqpMs`**: Launch (or post-health) until one send/receive/complete round trip finishes; includes SDK connection, CBS and link setup.
- **`processRssBytes` / `processPeakRssBytes` / `processPssBytes`**: Linux `/proc/<pid>/status` (`VmRSS`/`VmHWM`) and `/proc/<pid>/smaps_rollup` (`Pss`) for native/tool, or `/proc/1/status` inside Docker.
- **`containerMemoryBytes` / `containerPeakMemoryBytes`**: Docker cgroup v2 `memory.current`/`memory.peak` (with `anon`/`file` stats separately), falling back to `docker stats` (`peak: null`).
- **`managedHeapBytes`**: Always `null`; this external harness does not attach diagnostics or force GC.
- **`cpuSeconds`**: Process `TotalProcessorTime` (native/tool) or Docker cgroup `cpu.stat` `usage_usec`.
- **`processStopMs` / `cleanupMs` / `teardownMs`**: Graceful stop (`SIGTERM` or `docker stop --time 10`, up to 10 s; Windows terminates directly), container removal, plus `forcedStop` and `exitCode`.
- **SQLite footprint**: Sum of `.db`, `-wal` and `-shm` at idle (after final stop for native/tool; at last idle sample from `/data` for Docker).
- **Summaries**: Nearest-rank p95 (with the default 5 samples, p95 equals the maximum sample).

## Recorded SQLite reopen results

Local native launch medians from `--cases sqlite-reopen,entities-sqlite-reopen --samples 5 --idle-ms 500` on Debian 13 x64, `.NET 11.0.1` / SDK `11.0.101`, AMD Ryzen 7 H 255, before and after issue #39 (timestamp `INTEGER` ticks, prepared commands, single-round-trip sequence allocation, lifecycle-only updates, default `synchronous=NORMAL`). Times are ms; values are median (p95).

| Case | Build | Health | First AMQP | Total SQLite bytes |
|---|---|---:|---:|---:|
| `sqlite-reopen` | Before (`45f14d9`) | 232.4 (254.5) | 329.5 (391.4) | 45,056 |
| `sqlite-reopen` | After | 223.3 (228.6) | 306.7 (311.0) | 45,056 |
| `entities-sqlite-reopen` | Before (`45f14d9`) | 246.7 (255.6) | 331.8 (336.6) | 65,536 |
| `entities-sqlite-reopen` | After | 237.0 (242.5) | 319.7 (325.8) | 65,536 |

Setup runs were excluded; each measured launch reopens the same database and completes one send/receive/complete pair.

## Limitations

- **External memory metrics only**: `managedHeapBytes` is `null`; RSS, PSS and cgroup figures include native libraries, SQLite buffers, runtime and page cache. Compare like with like.
- **Host and client noise**: Measures end-to-end cached starts on one host without isolating CPU frequency, OS page cache, host load, polling interval, or SDK client overhead. Image pulls are excluded (`--pull=never`).
- **Single-sample setup**: First-run SQLite `setup` runs once per case to separate schema seeding from reopens and does not establish a tail distribution.
- **Platform collectors**: Windows and macOS lack `/proc`, so `processRssBytes`/`processPeakRssBytes` may be `null`.
- **Idle database footprint**: Reflects schema/metadata at idle, not message-backlog growth.
- **Third-party comparisons**: Comparing against Microsoft's Service Bus Emulator and SQL Server is manual and opt-in only—obtain approved local images and accept Microsoft's licence terms independently, run on identical hardware and idle settings, and report SQL Server container memory and database sizes separately (see `tools/TraceReference.cs` for functional probing).

## AMQP codec allocations

```sh
DOTNET_PROCESSOR_COUNT=2 DOTNET_TieredCompilation=0 dotnet run --file tests/benchmarks/codec-allocations.cs -c Release
```

Run the same file on each revision. For 256-byte and 250-KiB data bodies the
harness reports KiB per operation after warmup: 500 synchronous calls measured
on the current thread, then 100 loopback SDK send/peek-lock receive/complete
cycles measured process-wide (including broker, SDK and background work).
Capture is disabled. Compare repeated runs on the same host. `DecodeEnvelope`
is the public, fully materialized reference operation; don't sum these rows to
estimate an SDK round trip.

### Local codec comparison (Linux x64, Release)

Copy `codec-allocations.cs` into `tests/benchmarks` on `972adf9` for the
baseline. Values are KiB allocated per operation; SDK rows include background
work and can vary with host load.

| Operation | Body | `972adf9` | With owned ingress buffers |
| --- | ---: | ---: | ---: |
| `DecodeSend` | 250 KiB | 752.61 | 251.47 |
| `DecodeSend` with generated ID | 250 KiB | 1,504.42 | 502.74 |
| `CreateDelivery` | 250 KiB | 754.52 | 253.84 |
| SDK round trip | 250 KiB | 3,188.14 | 1,052.76 |
| SDK round trip | 256 B | 29.79 | 25.36 |
