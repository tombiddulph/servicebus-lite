# ReadyToRun packaging and Native AOT feasibility

> Historical report. The [0.1.0 release](../release-notes/0.1.0.md) ships
> [Native AOT binaries](../native-binaries.md) and a [native Linux container](../docker.md).

This report covers the packaging benchmark and feasibility spike for issue #45. It records Part A against `45f14d9` (before #37) and Part B first against the pre-#37 tree and then re-run against #37 commit `b3cdc890604656dac392d6b2714a413258218931`.

## Part A — ReadyToRun container image

### Measurement environment

- Host: AMD Ryzen 7 H 255, 6 logical CPUs, 32 GiB RAM, Debian GNU/Linux 13 (trixie), Docker server 29.10.2, .NET SDK 11.0.101 / runtime 11.0.1.
- Harness: [`tests/benchmarks/startup.cs`](../../tests/benchmarks/startup.cs), Docker target, all four cases, `--samples 5 --idle-ms 1000`, Explorer off, sequential launches within each benchmark process.
- Baseline image: built from `Dockerfile` at `45f14d9` (framework-dependent, no RID, no R2R).
- R2R image: built from the updated `Dockerfile` with target-RID framework-dependent `PublishReadyToRun=true` output.

### Concurrent host load

The benchmark host was shared with other concurrent build/test sessions. Each paired round ran one baseline and one R2R benchmark sequentially while sibling sessions were running `dotnet build`, `dotnet test`, and headless browser tests. Load average (1-minute) observed during each measured run:

| Round | Baseline load1 | R2R load1 |
|---|---:|---:|
| 1 | 6.49–6.91 | 6.01–6.44 |
| 2 | 5.50–6.07 | 5.89–6.25 |
| 3 | 5.36–5.60 | 5.16–5.40 |

The median for each variant/case below is the median of the three per-round sample medians. The host contention adds noise (especially to tail samples), so differences of a few percent should not be treated as precise; the consistent CPU reduction and paired `firstAmqpMs` improvement are the useful signals. No CPU isolation or page-cache eviction was performed, and the limitations in [`tests/benchmarks/README.md`](../../tests/benchmarks/README.md) apply.

### Startup, first AMQP and resources

| Case | Variant | `healthMs` median | `firstAmqpMs` median | `processRssBytes` idle (MiB) | `cpuSeconds` median |
|---|---|---:|---:|---:|---:|
| `memory` | Baseline | 412.6 | 508.0 | 90.28 | 0.532 |
| `memory` | R2R | 345.8 (-16.2%) | 387.6 (-23.7%) | 91.41 (+1.3%) | 0.435 (-18.2%) |
| `sqlite-reopen` | Baseline | 355.6 | 447.6 | 90.75 | 0.506 |
| `sqlite-reopen` | R2R | 335.2 (-5.7%) | 395.4 (-11.7%) | 92.07 (+1.5%) | 0.430 (-15.0%) |
| `entities-memory` | Baseline | 367.3 | 441.7 | 93.55 | 0.504 |
| `entities-memory` | R2R | 366.7 (-0.2%) | 414.6 (-6.1%) | 94.54 (+1.1%) | 0.452 (-10.3%) |
| `entities-sqlite-reopen` | Baseline | 376.6 | 466.9 | 93.88 | 0.518 |
| `entities-sqlite-reopen` | R2R | 355.3 (-5.7%) | 424.0 (-9.2%) | 94.77 (+0.9%) | 0.459 (-11.4%) |

R2R reduced launch-to-first-AMQP time in every case (6–24%) and startup CPU in every case (10–18%). Idle container process RSS increased slightly (about 0.9–1.3 MiB), consistent with precompiled code pages.

### Image size

| Metric | Baseline | R2R | Change |
|---|---:|---:|---:|
| Docker image size (`docker image inspect .Size`) | 482,121,986 B (459.79 MiB) | 409,213,193 B (390.26 MiB) | -72,908,793 B (-15.1%) |
| `/app` payload (`du -sb /app` in container) | 60,689,708 B (57.88 MiB) | 12,494,229 B (11.92 MiB) | -48,195,479 B (-79.4%) |
| Docker-saved archive bytes (`docker save`) | 142,902,784 B (136.28 MiB) | 118,486,528 B (113.00 MiB) | -24,416,256 B (-17.1%) |
| Files under `/app` | 127 | 97 | -30 |

The `/app` reduction includes both R2R compilation and RID-specific publishing, which stops copying SQLite native runtimes for non-target operating systems and architectures. The resulting image keeps only `libe_sqlite3.so` for the target RID.

### Decision

**Enable ReadyToRun in `Dockerfile`.** The target-RID publish is framework-dependent, keeps the existing runtime image and entrypoint, and the updated `Dockerfile` maps BuildKit `TARGETARCH` (`amd64` → `linux-x64`, `arm64` → `linux-arm64`) and fails explicitly for unsupported architectures. Because R2R assemblies and the target RID deps/native assets differ by architecture, [`tools/release/multiarch.py`](../../tools/release/multiarch.py) was updated to require matching file inventories and matching architecture-independent payload hashes while allowing those architecture-specific files to differ.

## Part B — Headless Native AOT feasibility

### Spike setup

The spike used an isolated export of the source tree (no changes to #37 or this branch's product code) with a temporary headless project:

- Removed the `ServiceBusLite.Explorer` project reference and `RequiresAspNetWebAssets`.
- Removed `AddExplorer`/`MapExplorer` and the `AddRazorComponents`/`MapRazorComponents<App>` integration from `ExplorerHosting`, leaving the administration boundary/health/Atom API intact.
- Set `<PublishAot>true</PublishAot>` and published with `-r linux-x64`. Native AOT compilation ran in the SDK container with `clang` and `zlib1g-dev` because the host had no native linker.

### Pre-#37 baseline (`45f14d9`)

Strict AOT publish failed on reflection-based `System.Text.Json` usage (IL2026/IL3050) in `ManagementApi`, `ManagementCommands`, `Telemetry`, `SyntheticIdentity`, `QueueAdministrationServer` (`/health`), `RuleManager`, `ConfigurationPreview`, `MessageQueue` user properties, and `SubscriptionRuleXmlParser`. A binary built with `TreatWarningsAsErrors=false` started, but `/health` returned HTTP 500:

```text
System.NotSupportedException: JsonTypeInfo metadata for type
'<>f__AnonymousType11`1[System.Boolean]' was not provided by TypeInfoResolver...
```

This is the pre-#37 blocker that #37 addresses.

### Results against #37 (`b3cdc890604656dac392d6b2714a413258218931`)

Using #37 as the baseline removed all System.Text.Json reflection warnings from the headless host files. Explorer-only files outside #37's scope (`ConfigurationPreview*.cs`, `RuleManager.cs`, and unused `EntityManager.cs`) were excluded from the headless spike; `ManagementApi`, `ManagementCommands`, and `ReceiveSessions` were kept because `ManagementJson` references command DTOs.

Strict publish (`PublishAot=true`, `TreatWarningsAsErrors=true`, `TrimmerSingleWarn=false`) still fails in ILC with only **AMQPNetLite 2.5.5 `Amqp.Serialization`** errors:

- `IL2070` `Amqp.Serialization.AmqpContractResolver.Resolve(Type)` — `Type.GetMembers(BindingFlags)` on an unannotated `Type`.
- `IL2070` `Amqp.Serialization.AmqpSerializer.CompileCollectionTypes(Type, HashSet<Type>)` — `Type.GetInterfaces()` and `Type.GetMethod(String, Type[])`.
- `IL2070` `Amqp.Serialization.SerializableType..ctor(AmqpSerializer, Type)` — `Type.GetConstructor(Type[])`.
- `IL3050` `Amqp.Serialization.AmqpSerializer.CompileCollectionTypes(...)` — `Type.MakeGenericType(Type[])`.
- `IL3050` `Amqp.Serialization.MethodAccessor.TypeMethodAccessor..ctor(MethodInfo)` — `DynamicMethod..ctor(...)`.
- `IL3050` `Amqp.Serialization.MemberAccessor.PropertyMemberAccessor.InitializeGetter/InitializeSetter` — `DynamicMethod..ctor(...)`.
- `IL3050` `Amqp.Serialization.MemberAccessor.FieldMemberAccessor.InitializeGetter/InitializeSetter` — `DynamicMethod..ctor(...)`.

No `IL2xxx`/`IL3xxx` warnings were reported from `OpenTelemetry.*` assemblies. ServiceBusLite's source does not reference `Amqp.Serialization` or declare `[AmqpContract]` types, but ILC reports these AMQPNetLite package methods as reachable trim/AOT blockers.

With `-p:TreatWarningsAsErrors=false -p:TrimmerSingleWarn=false`, the spike produced a 21 MiB Native AOT executable (plus 1.5 MiB `libe_sqlite3.so` and a 51 MiB `.dbg` file) and passed a focused external AOT smoke harness covering:

- `/health`, Prometheus `/metrics`, and absence of Explorer under `/$explorer/`.
- Atom administration and `Config.json` seeding (queues, topic/subscriptions, SQL rules/actions).
- AMQP send/receive/complete, user properties, batch, scheduling, defer/retrieve, dead-letter, topic fan-out, and SQL rule/action routing.
- SQLite metadata/message persistence and user-property round trips across restart.
- Source-generated operation logs (`SERVICEBUSLITE_OPERATION_LOGS=true`), parsed as valid JSON lines.
- `OpenTelemetry.Exporter.OpenTelemetryProtocol` 1.22.0 export with `OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf`: local capture received non-empty `/v1/traces` and `/v1/metrics` requests with `application/x-protobuf`.

### Conformance-suite limitation and reruns

The existing `ServiceBusLite.Conformance` suite is in-process IL (`new AmqpHost`, `ServiceBusLiteHost`, `QueueAdministrationServer.StartAsync`) and cannot run unmodified against a Native AOT executable. The external AOT smoke above verifies the tested protocol surfaces, but it is not a substitute for a full external-target conformance lane. The default OTLP gRPC transport was also not exercised; only `http/protobuf` was verified.

Already re-run on #37 `b3cdc89` (results above). If #37 is amended or rebased, re-run:

1. Headless strict AOT publish with `-p:TrimmerSingleWarn=false` (expect only the AMQPNetLite `Amqp.Serialization` blockers unless fixed).
2. External AOT smoke including `/health`, SQLite restart, operation logs, and OTLP trace/metric capture.
3. Full `ServiceBusLite.Conformance` once an external Native AOT target lane exists.

Part A was measured on `45f14d9` before #37; if the final integration branch contains #37, re-run the Docker baseline/R2R comparison there (the `Dockerfile` change is independent of #37).

### Recommendation

- **Keep ReadyToRun enabled now** for the Docker image; it is a low-risk improvement for startup CPU, first AMQP latency, and image size.
- **Do not enable full Native AOT yet.** Headless AOT is close on the JSON/hosting side after #37, but strict AOT packaging is blocked by AMQPNetLite 2.5.5's reflection and `DynamicMethod` based `Amqp.Serialization` APIs. Before offering a headless AOT target, split/customize the headless project to exclude Explorer and explorer-only management code, resolve or upstream AMQPNetLite AOT annotations (or document and test a narrowly scoped suppression with strong runtime coverage), and add an external-target conformance lane. `OpenTelemetry.Exporter.OpenTelemetryProtocol` showed no AOT blockers in the tested HTTP/protobuf path. **Superseded:** the headless broker now ships strict Native AOT on the stable `Microsoft.Azure.Amqp` transport; see [native-foundation.md](native-foundation.md) for the current gate.
