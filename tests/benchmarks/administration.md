# Queue administration and forwarding

From the repository root, run the same [file-based app](administration.cs) against
each checkout (copy the file into `tests/benchmarks/` on older revisions):

```sh
DOTNET_PROCESSOR_COUNT=2 dotnet run --file tests/benchmarks/administration.cs -c Release --disable-build-servers |
  grep -E '^(operation|get|create|seed|add),'
```

The first workload starts an embedded broker on loopback with in-memory
queues. The five-minute policy applies to none, every other queue, or all
seeded queues. Each operation gets one warm-up and five samples. GET reads
the first queue; create adds distinct queues with default settings, leaving
them in place. Counts are starting sizes. Results include the SDK and host:
mean process-wide managed allocation per call and median elapsed time.

The second workload measures total elapsed time and current-thread managed
allocation for synchronous metadata operations on fresh in-memory stores.
It excludes store construction and input preparation. `TryAdd` takes the
descriptions produced by `SeedQueues`, ordered by name. In the linked case,
one quarter forward ordinary messages and another quarter forward dead
letters to queue zero. A ten-queue run warms each topology.

## Local comparison

Linux x64, .NET 11, Release, baseline `972adf9`. These are single runs on
a shared machine. Latencies are sensitive to host load and JIT warm-up;
use the allocation trend to compare scaling. Each cell is **KiB / ms**.

| Policy | Queues | GET before | GET after | Create before | Create after |
|---|---:|---:|---:|---:|---:|
| Disabled | 25 | 7087 / 4.520 | 113 / 13.981 | 10680 / 6.201 | 374 / 1.463 |
| Disabled | 50 | 28376 / 44.208 | 85 / 0.586 | 35092 / 35.742 | 374 / 0.829 |
| Disabled | 100 | 114249 / 169.168 | 87 / 0.635 | 127143 / 285.534 | 375 / 0.827 |
| Disabled | 200 | 457251 / 786.758 | 84 / 0.542 | 479514 / 467.971 | 373 / 0.759 |
| Mixed | 25 | 7105 / 12.766 | 87 / 0.989 | 10756 / 13.307 | 375 / 4.864 |
| Mixed | 50 | 28650 / 30.402 | 86 / 5.529 | 35370 / 26.160 | 377 / 1.489 |
| Mixed | 100 | 115346 / 93.116 | 87 / 2.938 | 128212 / 137.241 | 375 / 7.302 |
| Mixed | 200 | 463222 / 401.429 | 86 / 0.573 | 488306 / 400.168 | 375 / 0.691 |
| Enabled | 25 | 7233 / 6.965 | 87 / 0.624 | 10907 / 13.405 | 376 / 0.848 |
| Enabled | 50 | 29183 / 28.440 | 86 / 0.468 | 35956 / 39.052 | 376 / 4.654 |
| Enabled | 100 | 117486 / 115.635 | 85 / 0.813 | 130460 / 145.003 | 376 / 3.924 |
| Enabled | 200 | 471733 / 352.728 | 85 / 0.516 | 497084 / 438.026 | 375 / 0.858 |

| Links | Queues | TryAdd before | TryAdd after | Seed before | Seed after |
|---|---:|---:|---:|---:|---:|
| None | 100 | 59089 / 62.429 | 1360 / 2.199 | 2690 / 8.370 | 2700 / 5.043 |
| None | 200 | 234253 / 105.996 | 2719 / 7.660 | 5379 / 2.278 | 5399 / 3.865 |
| None | 400 | 933143 / 803.990 | 5439 / 15.111 | 10692 / 4.210 | 10733 / 15.527 |
| None | 800 | 3725299 / 3463.730 | 10877 / 36.206 | 21385 / 16.686 | 21470 / 88.698 |
| Mixed | 100 | 60846 / 114.957 | 2054 / 2.206 | 2740 / 16.385 | 2748 / 1.290 |
| Mixed | 200 | 241303 / 252.726 | 4108 / 9.780 | 5478 / 13.621 | 5495 / 3.342 |
| Mixed | 400 | 961410 / 1106.950 | 8215 / 14.728 | 10891 / 17.857 | 10925 / 9.842 |
| Mixed | 800 | 3838469 / 3949.566 | 16429 / 152.593 | 21784 / 20.805 | 21852 / 26.506 |

GET allocations stayed near 85 KiB from 100 to 200 queues across policies.
The deadlines here are in the future. An overdue target can require one
forwarding scan per scheduling pass. Linked creates visit reachable nodes;
repeatedly extending a long chain can still cost more than this fan-in case.
