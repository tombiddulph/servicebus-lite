# Broker startup and working-set benchmark

[`startup.cs`](startup.cs) is an **opt-in** .NET 11 file-based app for measuring local broker startup, first AMQP round trip, CPU, memory and teardown using `Azure.Messaging.ServiceBus` **7.21.0**. It is not part of normal CI, never builds the broker or pulls container images (`--pull=never`), runs only on dynamic loopback ports, and removes only the temporary directories, containers and volumes it creates (see [SECURITY.md](../../SECURITY.md)).

## Cases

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
docker build -t "servicebus-lite:0.1.0-preview.2" .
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
  --image servicebus-lite:0.1.0-preview.2 \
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
