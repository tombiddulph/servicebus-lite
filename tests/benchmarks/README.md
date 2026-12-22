# Broker startup and working-set benchmark (#180)

[Harness](startup.cs) is an **opt-in** .NET 11 file-based app for measuring local broker startup, first AMQP use, CPU, memory and teardown. It is not part of normal CI, does not build or publish the broker, does not pull images, and does not accept third-party license terms. It launches only the native/tool executable or local Docker image you supply, uses dynamic loopback ports, and removes only the temporary directories, containers and volumes it creates.

The harness uses `Azure.Messaging.ServiceBus` **7.21.0** (the repository's pinned SDK version). Its own restore uses the existing local NuGet cache/approved feed; no new packages are introduced.

## Cases

| Case | Storage | Config | Measured launches |
|---|---|---|---|
| `memory` | In-memory | Default single `orders` queue | `--samples` |
| `sqlite-reopen` | SQLite | Default single `orders` queue | One separate first-run `setup` launch, then `--samples` reopens of the same database |
| `entities-memory` | In-memory | Generated 100-queue config (`orders` + `bench-001`…`bench-099`) | `--samples` |
| `entities-sqlite-reopen` | SQLite | Same generated 100-queue config | One separate first-run `setup` launch, then `--samples` reopens of the same database |

`sqlite` and `entities` are accepted aliases for `sqlite-reopen` and `entities-memory`. The 100-queue cases verify after sampling that all 100 queues are visible through the .NET administration SDK. Every launch checks HTTP `/health` and completes one synthetic send, receive and complete round trip on `orders`; only synthetic data is used. Explorer defaults to off (`--ui off`) so native/tool and container cases are comparable; `--ui on` opts into the default loopback Explorer host.

## Record definitions

- `healthMs`: from immediately before `Process.Start` (or `docker start`) until `/health` returns HTTP 200 with `{"ready":true}`. Includes `launchCallMs` (the OS spawn or Docker CLI call), plus at most `--poll-ms` polling quantisation. Docker `createMs` is reported separately before the start timer.
- `firstAmqpMs`: from the same launch origin until one send/receive/complete round trip finishes. `postHealthAmqpMs = firstAmqpMs - healthMs` includes SDK connection, CBS and link setup as well as broker work; it is not pure broker CPU.
- `processRssBytes` / `processPeakRssBytes`: Linux `/proc/<pid>/status` `VmRSS` and `VmHWM` for the native/tool process, and `/proc/1/status` inside the container for Docker. `processPssBytes` is `/proc/<pid>/smaps_rollup` `Pss` for native/tool (shared pages apportioned).
- `containerMemoryBytes` / `containerPeakMemoryBytes`: Docker cgroup v2 `memory.current` and `memory.peak` at idle and over the container lifetime, with cgroup `memory.stat` `anon`/`file` reported separately. If cgroup files are unavailable, current memory falls back to `docker stats` and peak is `null`.
- `managedHeapBytes`: always `null`. This external harness does not attach a .NET diagnostics client or force GC, so it never labels process RSS or container cgroup memory as managed heap. Use a separate opt-in runtime diagnostics measurement when managed heap is needed; that tooling is not bundled or downloaded here.
- `cpuSeconds`: process `TotalProcessorTime` for native/tool, or Docker cgroup `cpu.stat` `usage_usec`; user/system components are included in the JSON when available.
- `processStopMs` / `teardownMs`: native/tool sends `SIGTERM` and waits up to 10 seconds for exit (Windows falls back to process termination); Docker uses `docker stop --time 10`, records container removal as `cleanupMs`, and `teardownMs` includes both. `forcedStop` and `exitCode` are recorded.
- SQLite footprint is the sum of `.db`, `-wal` and `-shm` sizes for native/tool, measured after the final stop; for Docker it is read at the last idle sample from the owned `/data` volume. It is metadata/storage footprint at the benchmark point, not a full workload database size.
- Summaries use nearest-rank p95. With the default five samples, p95 is the maximum sample.

## Prerequisites and local inputs

Use the repository root with the .NET 11 SDK (`global.json`) and, for Docker, a working Docker CLI/daemon. The harness never invokes a pull: Docker cases require the image to exist locally and use `docker create --pull=never`.

Build inputs separately if needed:

```sh
# Native framework-dependent publish executable
dotnet publish src/ServiceBusLite/ServiceBusLite.csproj -c Release -o /tmp/sbl-native

# Installed .NET tool from a local package feed
feed=/tmp/sbl-tool-feed; tools=/tmp/sbl-tool
dotnet pack src/ServiceBusLite/ServiceBusLite.csproj -c Release -o "$feed"
version=$(dotnet msbuild src/ServiceBusLite/ServiceBusLite.csproj -getProperty:PackageVersion)
dotnet tool install ServiceBusLite --version "$version" --source "$feed" --tool-path "$tools"

# Local container image (base images must already be available or be supplied by your normal build)
docker build -t "servicebus-lite:0.1.0-preview.1" .
```

These commands are user-run preparation, not part of the benchmark. They may require the project's existing NuGet cache/feed and Docker base images; normal Lite startup and normal CI do not require SQL Server or vendor images.

## Run

Run from the repository root. Examples use Bash; adapt path separators and quoting for PowerShell.

```sh
dotnet run --file tests/benchmarks/startup.cs -c Release -- \
  --target native \
  --broker /tmp/sbl-native/ServiceBusLite \
  --cases memory,sqlite-reopen,entities-memory,entities-sqlite-reopen \
  --samples 5 \
  --idle-ms 1000 \
  --output /tmp/sbl-bench-native.json
```

```sh
dotnet run --file tests/benchmarks/startup.cs -c Release -- \
  --target tool \
  --broker /tmp/sbl-tool/servicebus-lite \
  --samples 5 --output /tmp/sbl-bench-tool.json
```

```sh
dotnet run --file tests/benchmarks/startup.cs -c Release -- \
  --target docker \
  --image servicebus-lite:0.1.0-preview.1 \
  --samples 5 --output /tmp/sbl-bench-docker.json
```

Use `--help` for all options. `--cases memory --samples 1 --idle-ms 200` is a quick wiring check. The harness creates a private temporary directory, generated config and SQLite paths; deletes the temporary directory; removes each owned container with `docker rm -f`; and removes each owned per-case Docker volume in `finally`. It never removes the supplied image or any pre-existing container/volume. A failed check or cleanup error exits nonzero.

For a `.dll` broker path (native publish or tool DLL), `--broker` launches it through `dotnet`; installed tool/wrapper executables should be passed as the executable path. Dynamic host loopback ports are reserved and released just before launch; container-internal ports 5672/5300 are isolated inside each container.

## Separating cold, cached, first-run and host overhead

- **Image pull / cold fetch** is deliberately outside the harness. Record it separately, once, after independently approving the image and terms, for example `time docker pull <image>@sha256:<digest>`. The harness only measures cached local starts (`--pull=never`).
- **First-run setup** is the separate `setup` object for SQLite cases: fresh schema and config seeding. Subsequent samples reopen the same file/volume. Memory cases always start fresh.
- **Cached starts** are repeated launches after the first; the harness does not drop OS page cache or otherwise cold-start the filesystem. Report the environment and avoid running heavy work concurrently.
- **Host/CLI overhead** is visible separately as `launchCallMs`, Docker `createMs`, `cleanupMs`, and `teardownMs`; health polling interval and the harness SDK client are not subtracted. Container memory includes container runtime/page cache, not just broker heap.

## Local raw summary figures

Observed **2026-12-22** on a shared Debian GNU/Linux 13 (trixie) host, Linux 7.0.14-30-pve x86_64, AMD Ryzen 7 H 255 (6 logical CPUs visible), 32 GiB RAM, .NET SDK 11.0.101, runtime 11.0.1, using an existing local Release publish output (32,288-byte apphost) prepared before this benchmark from the working tree at `bcfc2bc` (not rebuilt by this change). Five samples per case, `--idle-ms 1000`, `--ui off`, sequential launches. Other work shared the host, so these are exploratory evidence and show high variance; they are not a fixed-machine baseline.

| Case | Phase | Health ms median / p95 | First AMQP ms median / p95 | Process RSS idle / peak MiB (median) | Process PSS MiB (median) | CPU s median | Teardown ms median / p95 | SQLite bytes |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| `memory` | samples | 1289.4 / 1458.7 | 1745.8 / 2665.6 | 89.19 / 89.19 | 27.93 | 0.47 | 127.9 / 169.7 | — |
| `sqlite-reopen` | setup | 1268.8 (1) | 1665.9 (1) | 89.56 / 89.56 | — | 0.47 | 131.7 (1) | — |
| `sqlite-reopen` | reopen | 1530.6 / 1884.8 | 1926.0 / 2598.5 | 89.47 / 89.47 | 28.21 | 0.51 | 179.2 / 229.3 | 32,768 |
| `entities-memory` | samples | 1338.0 / 3218.1 | 1867.4 / 3897.3 | 91.92 / 91.92 | 30.04 | 0.49 | 112.0 / 207.3 | — |
| `entities-sqlite-reopen` | setup | 1613.1 (1) | 1984.6 (1) | 93.19 / 93.19 | — | 0.52 | 123.6 (1) | — |
| `entities-sqlite-reopen` | reopen | 819.8 / 1166.3 | 1230.1 / 1411.0 | 93.15 / 93.15 | 31.05 | 0.44 | 66.1 / 100.2 | 53,248 |

All measured exits were graceful with exit code 0; no launch was forced. Process peak RSS equal to idle in every row reflects `/proc` `VmHWM` reaching the observed working set on this run. No tool, Docker, or vendor comparison run is included in these figures; build/install an owned local target and run the command above for those rows.

## Limitations

- External process/container measurement only: managed heap is `null`, GC type/GC heap limit are not observed, and PSS/cgroup memory includes native libraries, SQLite buffers and runtime overhead. Compare RSS with RSS and cgroup with cgroup, not as managed heap.
- This is an end-to-end launch measurement on one host at a time. It does not isolate CPU frequency, page cache, container runtime, antivirus, filesystem, or other host activity; shared-runner variance can exceed the changes being investigated.
- `firstAmqpMs` includes the SDK's client-side connection/CBS/link setup and retry-disabled call latency; it is not a broker-only wire latency. Health polling adds up to one poll interval.
- The first-run setup is one untailed sample per SQLite case. It separates fresh setup from reopen, but cannot establish a stable setup tail; repeat or add a dedicated study if needed.
- Windows/macOS native memory collection has no `/proc` equivalent; on those hosts `processRssBytes`/`processPeakRssBytes` may be `null` unless platform collectors are added. The harness was exercised on Linux with the native Release publish output; Docker/tool paths require their own prepared local target.
- Database footprint is schema/config/WAL bytes at idle, not message-backlog storage, SQL Server system databases, or provider database growth under load.

## Proposed regression thresholds (proposal only, not CI gates)

Collect a quiet dedicated-runner baseline first, then consider these opt-in comparisons for 5 sequential samples:

| Metric | Proposed guard | Why |
|---|---|---|
| Health median / p95 | ≤ 2,000 / ≤ 3,500 ms, and ≤ 1.25× same-machine prior median | Catches startup regressions while tolerating shared-runner noise |
| `postHealthAmqpMs` median / p95 | ≤ 750 / ≤ 1,500 ms | Covers SDK connection and first round trip |
| Process RSS idle/peak median | ≤ 128 MiB (1 queue), ≤ 160 MiB (100 queues) | Observed ~89–93 MiB; leaves headroom without hiding leaks |
| Docker cgroup peak median | Calibrate first; proposed ≤ 192 MiB (1 queue), ≤ 224 MiB (100 queues) | Container memory includes page cache and is noisier |
| CPU median | ≤ 1.0 s per launch | Observed ~0.4–0.5 s |
| Teardown median / p95 | ≤ 1,000 / ≤ 2,000 ms, no forced stop | Ensures owned cleanup stays bounded |
| SQLite footprint (1 or 100 queues) | ≤ 1 MiB metadata at idle | Observed 32–53 KiB; catches schema/seed growth |
| Functional checks | 100 queues visible; all launches exit 0; cleanup succeeds | Gate correctness before comparing numbers |

Do not promote these absolute numbers directly to CI; average/median comparisons need the same hardware, image digests, UI setting and idle interval.

## Opt-in comparison with Microsoft emulator and SQL Server

This comparison is **manual and opt-in**. No automated test, CI job, or this harness starts Microsoft's emulator or SQL Server, pulls their images, or accepts Microsoft's license terms. Do not add SQL Server as a requirement for normal CI or Lite startup. Obtain the images through your approved channel, review and accept Microsoft's terms yourself, use synthetic data and loopback-only ports, and record the exact digests and license decision with results. The emulator digest recorded in this repository is Microsoft Service Bus Emulator **2.0.1**:

```text
mcr.microsoft.com/azure-messaging/servicebus-emulator@sha256:5a96d893b245031740f7d46e0fe5ff282d24b78c4b7d761dd57590f3f010a9b3
```

The SQL Server 2022 digest below was resolved from the public MCR manifest on
2026-12-22. Neither reference image was run for these figures. Use only
approved local copies of both pinned images.

```sh
export SQL_IMAGE='mcr.microsoft.com/mssql/server@sha256:f30bcdd9ede0bc9edcea5423ce88a9aa1d67dd9ff91d0fd69b137a902b27acbb'
export EMULATOR_IMAGE='mcr.microsoft.com/azure-messaging/servicebus-emulator@sha256:5a96d893b245031740f7d46e0fe5ff282d24b78c4b7d761dd57590f3f010a9b3'
```

Run the reference on the **same hardware, same Docker platform, same idle interval and same sample count** as the Lite run. The following intentionally uses only `--pull=never`, dynamic loopback ports, an owned network/containers and a cleanup trap; set `ACCEPT_MICROSOFT_EULA` only after you have independently reviewed and accepted Microsoft's terms:

```sh
set -eu
[ "${ACCEPT_MICROSOFT_EULA:-}" = Y ] || exit 1
: "${MSSQL_SA_PASSWORD:?Use a synthetic local password}"
: "${SQL_IMAGE:?Pin an approved SQL image digest}"
: "${EMULATOR_IMAGE:?Pin emulator digest}"

run_id="sbl-ref-$(cat /proc/sys/kernel/random/uuid)"
net= sql= emu=
cleanup() {
  for id in "$emu" "$sql"; do
    [ -z "$id" ] || docker rm -fv "$id" >/dev/null 2>&1 || true
  done
  [ -z "$net" ] || docker network rm "$net" >/dev/null 2>&1 || true
}
trap cleanup EXIT

net=$(docker network create "$run_id-net")
# SQL startup is first-run setup: wait for it before timing the emulator.
sql=$(docker run -d --pull=never --name "$run_id-sql" --network "$net" --network-alias sqlserver \
  -e ACCEPT_EULA="$ACCEPT_MICROSOFT_EULA" -e MSSQL_PID=Developer \
  -e MSSQL_SA_PASSWORD="$MSSQL_SA_PASSWORD" "$SQL_IMAGE")
deadline=$(($(date +%s) + 120))
until docker exec -e SQLCMDPASSWORD="$MSSQL_SA_PASSWORD" "$sql" sh -ec \
  'for c in /opt/mssql-tools18/bin/sqlcmd /opt/mssql-tools/bin/sqlcmd; do [ -x "$c" ] && exec "$c" -S localhost -U sa -C -Q "SELECT 1" >/dev/null 2>&1; done; exit 1'
do [ "$(date +%s)" -lt "$deadline" ] || exit 1; sleep 1; done

emu=$(docker create --pull=never --name "$run_id-emu" --network "$net" \
  -p 127.0.0.1::5672 -p 127.0.0.1::5300 \
  -e ACCEPT_EULA="$ACCEPT_MICROSOFT_EULA" -e SQL_SERVER=sqlserver \
  -e MSSQL_SA_PASSWORD="$MSSQL_SA_PASSWORD" \
  -v "$PWD/samples/Config.json:/ServiceBus_Emulator/ConfigFiles/Config.json:ro" \
  "$EMULATOR_IMAGE")

start=$(date +%s%N)
docker start "$emu" >/dev/null
admin_port=$(docker port "$emu" 5300 | awk -F: 'END {print $NF}')
amqp_port=$(docker port "$emu" 5672 | awk -F: 'END {print $NF}')
deadline=$(($(date +%s) + 120))
until curl --max-time 2 -fsS "http://127.0.0.1:${admin_port}/health" >/dev/null 2>&1; do
  [ "$(date +%s)" -lt "$deadline" ] || exit 1
  sleep 0.01
done
end=$(date +%s%N)
echo "reference_start_to_health_ms=$(( (end - start) / 1000000 ))"

# Same idle point: container memory/CPU and process peak inside the emulator.
sleep 1
docker stats --no-stream --format 'container={{.Name}} mem={{.MemUsage}} cpu={{.CPUPerc}}' "$emu" "$sql"
docker exec "$emu" cat /proc/1/status | grep -E '^(VmRSS|VmHWM):'
docker exec "$emu" sh -ec 'cat /sys/fs/cgroup/memory.current /sys/fs/cgroup/memory.peak 2>/dev/null || true'
```

Measure the first successful AMQP operation against the reference with the same retry-disabled `Azure.Messaging.ServiceBus` 7.21.0 send/receive/complete sequence and `orders` entity used by `FirstAmqpAsync`, using the dynamic `amqp_port` above; `tools/TraceReference.cs` is the repository's existing opt-in functional SDK probe for the emulator. Do not reuse its trace output as a startup timer.

Record database footprint separately from container memory, since SQL Server system databases and logs are part of the SQL container. For example, query user/all database file sizes in MiB:

```sh
docker exec -e SQLCMDPASSWORD="$MSSQL_SA_PASSWORD" "$sql" sh -ec \
  'for c in /opt/mssql-tools18/bin/sqlcmd /opt/mssql-tools/bin/sqlcmd; do [ -x "$c" ] && exec "$c" -S localhost -U sa -C -h -1 -W -Q "SET NOCOUNT ON; SELECT DB_NAME(database_id), CONVERT(decimal(12,2), SUM(size)*8.0/1024.0) FROM sys.master_files GROUP BY database_id;"; done'
```

Report the pinned digests, platform, host, sample count, each container's memory separately and combined, SQL data/log footprint, and the same limitations as above. The emulator's SQL dependency is a deliberate vendor overhead; do not include it in normal Lite startup checks or use it to make SQL a prerequisite.
