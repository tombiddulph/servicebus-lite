# Explorer property columns (#239)

From the repository root with the .NET 11 SDK (Linux example; substitute two
allowed CPUs for `0,1`):

```sh
DOTNET_PROCESSOR_COUNT=2 taskset -c 0,1 dotnet run --file tests/benchmarks/grid-columns.cs -c Release
```

The opt-in benchmark starts a disposable in-memory broker and a uniquely
named local management server. It seeds 100 messages with 128 KiB zero-filled
bodies and three short string properties (`order`, `region`, `status`).
Each refresh checks all 100 IDs and 300 cells in sequence.

| Refresh | Requests | Framed bytes | Median ms |
| --- | ---: | ---: | ---: |
| Plain `ListMessages` then sequential `GetMessage` per row | 101 | 17,686,150 | 141.3 |
| `ListMessages` with three `PropertyNames` | 1 | 50,245 | 3.5 |

Example on Linux, SDK 11.0.101, with the #239 changes. Both paths run
against the same broker so that the fixture and serialization settings match.
An untimed pass relays the real client and server traffic over a temporary
named pipe. It counts request frames and sums each request and response's
four-byte length prefix and UTF-8 JSON payload, including base64 bodies.
The handshake and OS transport overhead are excluded.

Timing uses one direct local client connection for both paths, one warm-up
per path and five measured refreshes each, alternating which runs first.
It includes serialization, IPC, decoding and cell checks. It excludes setup,
the counting relay and browser rendering. Timings vary with load; a repeat
measured 122.0 and 5.3 ms with identical counts. Property lengths and
serialized metadata affect bytes. There is no CI timing threshold.
