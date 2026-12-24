# Native broker: foundation and cutover

This is the implementation plan for [#52](https://github.com/tombiddulph/servicebus-lite/issues/52)
on `feature/native-aot`, starting from `fee79f6`. It implements the
[Native AOT decision](../design/adr-native-aot.md). See the
[release policy](release-policy.md) for registry artefacts and separate downloads.

The [Explorer inventory](native-explorer-inventory.md) maps in-process calls
to existing routes and identifies missing contracts for the process split.
Use the [protocol baseline](native-protocol-baseline.md) for existing SDK
behaviour, test filters and expected skips.
The [wire corpus](../../tests/native-baseline/corpus/README.md) records the
legacy encodings. The [SQLite fixture](../../tests/native-baseline/storage/README.md)
checks storage and recovery independently of the transport. Both are
reference checks. `LegacyCorpusTests` exercises the new codec against the
captured cases. The [restart probe](../../tests/native/README.md) can seed
SQLite using the actual `fee79f6` executable before reopening with Native AOT.

## Linux x64 qualification

Local run on Debian 13, .NET SDK 11.0.101, runtime 11.0.1, six logical CPUs
(AMD Ryzen 7 H 255). The strict Linux x64 publish used clang 21.1.8 and
GNU ld 2.46 in the SDK container. The offline publish used the NuGet cache
with auditing disabled; compiler, linker and ILC warnings remained errors.

`tests/benchmarks/startup.cs` launched five fresh processes per case, with
one second idle after the first send/receive/complete. SQLite rows exclude
initial database setup. No Explorer process ran during measurement.

| Case | Median health | Median first AMQP | Slowest first AMQP | Idle RSS |
| --- | ---: | ---: | ---: | ---: |
| Memory, one queue | 44.8 ms | 66.6 ms | 206.3 ms | 50.77 MiB |
| SQLite reopen, one queue | 44.6 ms | 65.6 ms | 75.3 ms | 51.26 MiB |
| Memory, 100 queues | 43.8 ms | 63.6 ms | 74.4 ms | 53.91 MiB |
| SQLite reopen, 100 queues | 53.8 ms | 73.7 ms | 74.3 ms | 54.16 MiB |

These are small samples. During a concurrent build the one-queue memory
case reached 292 ms. The managed in-process queue benchmark measured
4,391 pairs/s with a 100,000-message backlog, 200 warm-up pairs and 3,000
measured pairs. Its 30.73 KiB/pair includes the client and broker; it does
not measure standalone native throughput.

The executable (23,335,648 bytes) and SQLite (1,470,824 bytes) together
use 23.66 MiB without symbols. Docker reported 122,008,774 bytes for the
original chiseled-extra image including base layers. Docker's `.Size` is
engine-dependent and can include compressed content and unpacked layers.
Native Linux ARM64 execution and manual accessibility review remain release gates.

### Size experiment (Linux x64)

Four strict Release publishes used the same source, SDK container and
`OptimizationPreference=Size`. Pass `-p:IlcGenerateMapFile=true` and
`-p:IlcGenerateMstatFile=true` to `dotnet publish` and retain intermediate
files outside the package. Override the project defaults with
`-p:InvariantGlobalization=false` and `-p:IlcFoldIdenticalMethodBodies=generic`
for the baseline (the SDK defaults to generic folding when unset).

| Variant | Executable bytes |
| --- | ---: |
| Default folding, full globalization | 23,315,168 |
| Invariant only | 23,137,808 |
| Fold identical method bodies only | 22,713,056 |
| Both | 22,539,792 |

The combined publish is 22.90 MiB with SQLite. Folding can make method
names ambiguous in stack traces. The compiler map attributed about 10.3 MB
to method code, 4.5 MB to constructed type records and 1.25 MB to metadata.
Map categories describe intermediate objects; use the executable for totals.

The chiseled image retains TLS, trusted roots and zlib. It uses UTC and
invariant globalization without ICU or regional time-zone data. Summing
regular files from `docker export` gave 41,288,817 bytes, down from
83,067,575. Docker `.Size` fell from 122,009,314 to 60,346,226 bytes.
The payload and Docker-reported size still exceed the investigation targets.

Repeating the five-launch benchmark with both settings yielded:

| Case | Median health | Median first AMQP | Slowest first AMQP | Idle RSS |
| --- | ---: | ---: | ---: | ---: |
| Memory, one queue | 34.8 ms | 55.2 ms | 203.0 ms | 40.56 MiB |
| SQLite reopen, one queue | 35.2 ms | 55.7 ms | 58.5 ms | 40.81 MiB |
| Memory, 100 queues | 34.0 ms | 54.9 ms | 65.9 ms | 43.62 MiB |
| SQLite reopen, 100 queues | 43.3 ms | 63.3 ms | 64.3 ms | 44.32 MiB |

Use the [archive check](../../tests/native/README.md) on each native host.

### Windows x64 archive check

The maintainer ran the `bb404e6` source archive on Windows 10.0.26300
(`win-x64`, .NET 11.0.1). The extracted broker passed SDK delivery, typed
properties, settlement, management operations, error mapping, readiness,
process cleanup and invalid port rejection. Windows cleanup uses forced
termination; this check does not establish graceful shutdown.

| Executable | SQLite DLL | Compressed ZIP |
| ---: | ---: | ---: |
| 20,147,200 bytes | 1,972,224 bytes | 10,398,706 bytes |

Reported ZIP SHA-256: `13a0aecce65fec687889870fa0bc8a5f0a5c8da3ad8fbac5550be9cb1c8cadf2`.
This identifies the locally built archive only. Windows ARM64 still requires
a separate native check.

### macOS ARM64 archive check

The maintainer ran the `bb404e6` source archive on an Apple M1 running
macOS 27.4.0 (`osx-arm64`, .NET 11.0.1). The build took 29.0 seconds.
The extracted broker passed single and batched SDK delivery, typed properties,
settlement, management operations, error mapping, readiness, graceful SIGTERM
shutdown and invalid port rejection.

| Executable | SQLite dylib | Compressed tar.gz |
| ---: | ---: | ---: |
| 21,524,704 bytes | 1,696,624 bytes | 10,228,754 bytes |

Reported local archive SHA-256: `67ea66bc2be3bb6975c38b78efb923d7acc588a174f421f236c7689dd0f0afc8`.

## Reproduce the foundation gate

On native Linux with the pinned SDK, clang and zlib development headers,
run from the repository root:

```sh
bash .github/scripts/test-native-aot-gate.sh
dotnet run --file tests/native/driver.cs -c Release -- --self-test
bash .github/scripts/native-aot.sh gate
bash tests/native-baseline/run.sh targeted embedded
```

The negative fixture must report **both** IL2026 and IL3050 as errors.
`gate` chooses a fresh publish directory and prints its path. To separate
build and runtime checks, run `publish` instead of `gate`, then run
`bash .github/scripts/native-aot.sh launch --foundation /absolute/path/to/ServiceBusLite.Native`
on the matching host. See the [driver contract](../../tests/native/README.md).

The initial Linux x64 run (SDK 11.0.101, clang 21.1.8, GNU ld 2.46,
zlib 1.3.1) passed strict publish, architecture checks, health, SIGTERM
and invalid-port rejection. The executable and SQLite library measured
9,719,288 and 1,470,824 bytes respectively, excluding debug symbols.
These figures cover the foundation only. The offline build used cached
packages with NuGet auditing disabled; CI retains online auditing.
Native Linux ARM64 execution still requires the dedicated runner.

## Executable boundary

`ServiceBusLite.Native` starts the headless broker by default. `--foundation-smoke`
checks initialization only. `--listener-smoke` configures isolated protocol
fixtures. Use [the restart probe](../../tests/native/README.md) to exercise
normal startup, SQLite ownership and separate Explorer processes together.
The tool and embedded package share the production messaging implementation.
Keep the reference observations tied to `fee79f6`.

| Owner | Input | Output and lifetime |
| --- | --- | --- |
| [Listener](https://github.com/tombiddulph/servicebus-lite/issues/53) | Bind settings, entity registry, cancellation | One listener per host. Own each connection, session and link until close. Bind accepted links to the entity generation; notify diagnostics and release outstanding work exactly once. |
| [Codec](https://github.com/tombiddulph/servicebus-lite/issues/54) | AMQP transfer payload and message format | Decode to `ServiceBusLite.Broker.Message` values backed by owned, immutable bytes. Preserve AMQP type identity in the original bytes. Dispose temporary AMQP objects after acquiring ownership. Encode a delivery from `ReceivedMessage` without mutating stored bytes. |
| [Queue links](https://github.com/tombiddulph/servicebus-lite/issues/55) | Authorized entity, link credit and decoded messages | Coordinate asynchronous receive and settlement. The link owns delivery tag to lock token associations and releases them on terminal disposition or close. Broker owns locks, indexes, persistence and deadline processing. |

Use the library's public `IRuntimeProvider` connection/session/link factories
and `BeginOpenLink`/`EndOpenLink` pair. Start with internal methods shaped as
`Decode(ReadOnlyMemory<byte> payload, uint messageFormat)` returning a bounded
collection of broker messages, and `CreateDelivery(ReceivedMessage received)`
returning an owned `AmqpMessage`. Keep transfer format separate from the bytes
so batch detection does not depend on guessing from message contents.
Do not hold borrowed segments after the transfer is disposed. Validate a whole
batch before enqueue and acknowledge only after successful acceptance. Confirm
the ownership rules with disposal and malformed batch tests before integrating.

**First integration gate:** demonstrate attach rejection and credit/drain on
the pinned stable package, including an independent client. Exercise a real
queue round trip on the published executable. Only advertise message readiness
after the listener and storage recovery succeed. Unsupported security settings
must fail startup. A prototype that accepts arbitrary tokens cannot satisfy
authenticated scenarios. Gate those on [#56](https://github.com/tombiddulph/servicebus-lite/issues/56).

## Build and runtime inventory

| Component | Required evidence |
| --- | --- |
| Build toolchain | .NET SDK 11.0.101, runtime/ILC pack versions and RID, native OS and architecture, clang, linker and zlib development package. Record actual versions for each job. |
| Transport | Stable `Microsoft.Azure.Amqp` 2.7.5. Use public listener and wire APIs. No dependency on a preview branch or reflection-based contract serializers. |
| Storage | `Microsoft.Data.Sqlite` 11.0.1 and its resolved SQLitePCLRaw provider and native `libe_sqlite3.so` for each Linux target. Exercise real SQL in the published process. |
| Native environment | Check executable and library architecture, dynamic loader dependencies and successful startup on the matching native runner. Exercise platform TLS, trust roots, globalization and time-zone data as features land. Do not assume a single static binary. |
| Managed distribution | Verify framework requirements from the packaged runtime configuration. Keep Explorer assets, Blazor and the managed UI runtime out of the native broker payload. |

Use native Linux x64 and ARM64 runners for the gate. Cross-compilation, the
old [ARM64 test results](arm64.md) and Docker Desktop on macOS do not establish
native execution of the new binary. The
[Native AOT workflow](../../.github/scripts/README.md) also runs `osx-arm64`,
`win-x64` and `win-arm64` on native desktop runners on `main` pushes and manual
dispatch, so macOS ARM64 qualification no longer depends on a separate lane.

## Historical candidate inventory for release engineering

The original handoff below predates the `0.1.0` inventory.
See the [release runbook](release-runbook.md#release-verification-checklist)
for the four native archives and portable Explorer ZIP. These are GitHub
Release downloads; the four registry destinations remain unchanged.

Proposed handoff for [#66](https://github.com/tombiddulph/servicebus-lite/issues/66);
release-owner review is required before the staging or promotion tools change.
Use one source commit and version for the entire candidate.

| Logical destination | Proposed file or existing package | Required verification |
| --- | --- | --- |
| `nuget-tool` | `ServiceBusLite` | Install and invoke the managed tool from a local feed; boot the same messaging implementation. |
| `nuget-aspire` | `ServiceBusLite.Aspire.Hosting` | Packed broker endpoint, explicit UI resource opt-in, pinned origin and matched versions. |
| `nuget-testing` | `ServiceBusLite.Testing` | Embedded startup, manual clock, concurrent isolation, persistence and disposal. |
| `oci-image` | `servicebus-lite-{version}.oci.tar` | One index with native `linux/amd64` and `linux/arm64` images. Verify per-platform digest, architecture, non-root execution, signals, volume recovery and SQLite. |
| `native-linux-x64`, `native-linux-arm64` | `servicebus-lite-{version}-{rid}.tar.gz` | Execute without an installed shared .NET runtime; include the matching SQLite library, notices and usage instructions. |
| Explorer, pending [#63](https://github.com/tombiddulph/servicebus-lite/issues/63) | Separate managed application with offline assets | Agree its package and container destinations before staging. Test private channel isolation, version mismatch, disabled state and lifecycle. |

### Staging contract

1. Retain the outside-checkout staging guards in the
   [rehearsal tools](../../tools/release/README.md). Extend the destination
   allowlist only after approval. Each archive gets a unique destination and
   exact filename. Reject missing, extra, duplicate or substituted targets.
2. Version the expanded inventory and approval configuration. For each
   destination record `artifact`, `version`, `commit`, `artifact_sha256`,
   RID or platform list, content inventory, notice report, test evidence and
   provenance. Bind the OCI index digest to its per-platform manifests.
   Add compiler, linker, runtime packs, base-image digests and native library
   versions to provenance. Keep `publicationAuthorized: false`.
3. Require exact configured approval records per destination. Never reuse an
   older four-artifact record to authorize new archives. Verify checksums,
   executable permissions, licenses, absence of secrets, databases and debug
   artifacts, and protected workflow hashes. Rehearse negative cases offline.
4. Rehearse restoring the matching previous release and stopped-broker backup
   including SQLite WAL sidecars. Reject incompatible formats before writing.
   A runtime security update requires rebuilding native artifacts. No
   registry upload or release approval is part of this milestone.
