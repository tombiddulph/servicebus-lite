# SQLite administration and idle activity (#237, #224)

Run from `tests/benchmarks` on the filesystem you want to measure:

```sh
findmnt -n -o FSTYPE --target .
DOTNET_PROCESSOR_COUNT=2 dotnet run --file sqlite-activity.cs -c Release -p:UseSharedCompilation=false
```

[`sqlite-activity.cs`](sqlite-activity.cs) creates disposable databases under the
current directory and removes them on exit. It uses reflection during setup to
inspect both live broker connections. No listeners or idle timers run. Each
mode gets a fresh database and one five-minute idle queue per round. Mode order
alternates. Discard round 0 and take the median of rounds 1–5 for each operation.
The clock advances 1 ms per call except during `repeat`, which holds the last
peek time fixed. Setup, instrumentation and disposal are outside the timings.

## Local comparison

Debian 13.7 x86-64, Linux 7.0.14-30-pve, AMD Ryzen 7 H 255, .NET SDK 11.0.101,
runtime 11.0.1, SQLite 3.53.4. The database and WAL were on **local ext4**;
tmpfs runs would omit the same storage sync costs. The same harness ran against
the #224/#237 changes and an exported `972adf9` source tree (copy the file to
`tests/benchmarks` in the export).

Both connections reported WAL in every round. With `NORMAL` requested,
`PRAGMA synchronous` (metadata/message) changed from **2/1 to 1/1**.
With `FULL` requested, it remained **2/2**. Here 1 = NORMAL and 2 = FULL.

| 300 serial calls, median ms | NORMAL before | NORMAL after | FULL before | FULL after |
| --- | ---: | ---: | ---: | ---: |
| `TryUpdate` same description | 480.314 | 14.345 | 468.257 | 440.193 |
| `Peek(1)` empty queue | 0.067 | 5.626 | 0.041 | 394.004 |
| `repeat` same-clock peek | 0.034 | 0.040 | 0.035 | 0.061 |
| `Enqueue` empty message | 26.052 | 32.767 | 443.629 | 415.553 |

In both modes, `total_changes()` deltas per 300 calls (metadata/message
connection) were **300/0** for updates and **0/0** for same-clock peeks.
Advancing peeks went from **0/0 to 0/300**; enqueues went from **0/600 to
0/900**. The additional activity row uses the message connection, sharing the
send transaction for enqueues. Advancing peeks pay for a separate commit.
These counters measure rows changed, not filesystem writes. Timings are
shared-host observations; small differences can reflect load.
