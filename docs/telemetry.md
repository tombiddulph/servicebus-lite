# Local diagnostics and OpenTelemetry

Explorer works offline with OpenTelemetry disabled. The separate Explorer host displays broker diagnostic state over the private local management channel; start the broker with `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true` and run the portable Explorer host ZIP (`dotnet ServiceBusLite.Explorer.Host.dll`) or `dotnet run --project src/ServiceBusLite.Explorer.Host` (see [management-ui.md](management-ui.md)). See [diagnostic-workflows.md](diagnostic-workflows.md) for walkthroughs using synthetic data.

| Question | Where to look | Default and scope |
| --- | --- | --- |
| What happened to this delivery? | **Activity → Live activity & history** | Metadata capture on; one in-memory history per broker run. |
| Which consumers are connected? | **Activity → Connections** | Live AMQP snapshot, independent of capture. |
| Is the backlog growing? | **Metrics** | On-demand local samples, shared by open viewers. |
| Can I read the body? | **Entities → Peek** (live) or **Activity → Lifecycle** (captured) | Body capture off by default. |
| Which client operation led to this span? | OTLP collector or [Aspire dashboard](aspire-dashboard.md) | External trace/metric export off until enabled. |
| Which broker operation ran without a collector? | Process stdout, `docker logs`, or Aspire console logs | Off until `SERVICEBUSLITE_OPERATION_LOGS=true`. |
| Can Explorer show it? | Separate Explorer host (portable ZIP or `src/ServiceBusLite.Explorer.Host`) | Requires broker `SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true`; same OS user/namespace only. |

## Activity and retention

Activity records committed transitions (publish, routed copies, delivery, abandon, retry, defer, complete, dead-letter, schedule, activation, cancellation, lock renewal, expiry, removal). Failed or rolled-back writes emit no success event. Order events by monotonic position within a broker run rather than UTC timestamps. When [fault injection](testing.md#fault-injection) is enabled, each injected fault also records a `FaultInjected` activity event with its fault type and rule ID.

- **Retention:** **10,000 events or 30 minutes** (fixed in Explorer); new events evict oldest at capacity and reads/writes expire aged rows. **Pause** freezes the upper position while retention continues; **Older events** pages back up to 100 matches; **Resume** returns to live view.
- **Broker-wide controls (`Activity → Capture and retention`):** **Clear history** drops retained events and keeps capture active; **Disable capture** clears history and resets body consent (positions still advance; **Enable capture** records future events only). Queued messages, locks, chart samples, and prior exports are unaffected.
- **Gaps and restarts:** **History incomplete** marks missing positions. Restarting starts a new broker ID and empty history even with SQLite; recovered messages get fresh diagnostic IDs.
- **Lineage and export:** Message and correlation IDs are search hints; **Lifecycle** follows internal instance/parent IDs across retries, fan-out copies, and DLQ moves. **Export selected metadata** writes one event and broker ID to `activity.json`, omitting message/correlation IDs or rule names over 128 characters and entity paths over 512 characters.

### Optional body capture

**Capture message bodies → Confirm enable body capture** captures new AMQP data/string bodies broker-wide up to **1 MiB** of decoded bodies in memory (which may evict older events early). Restart discards history and resets consent.

In **Lifecycle**, **Show captured body** renders text or Base64 binary; **Export selected with body** writes Base64 to `activity-with-body.json`. **Stop capturing bodies** deletes retained bodies while keeping metadata ([Replay a captured body](diagnostic-workflows.md#replay-a-captured-body)).

## Local metrics

Open **Metrics** before generating traffic so the first reading sets a baseline.

- **Sampling and windows:** **1, 5, 15, or 60 minutes** (default `1`), up to **720 points** per broker run (cleared on restart), tracking up to **64 entities**. Open Metrics tabs sample on demand every **5 seconds**.
- **Zero vs unknown:** `0` means a measured idle interval; blank/`null` means unknown (first reading, reset, capture gap, disabled capture, or ≥10 s between samples). Depth and connection gauges stay available independently.

| Field | Meaning |
| --- | --- |
| `Sent` | Accepted ingress messages (including batch items and scheduled sends at acceptance). |
| `RoutedCopies` | Subscription copies committed by routing. |
| `Delivered` | Deliveries (including retries, deferred retrieval, and receive-and-delete). |
| `Completed`, `Abandoned` | Settled dispositions. |
| `Expired`, `DeadLettered` | Expirations and DLQ moves. |
| `MainDepth` | Committed main-store entries (including pending topic sends). |
| `Active`, `Locked`, `Deferred`, `Scheduled` | Main-store state counts (reading never triggers expiry or activation). |
| `DeadLetterDepth` | Current DLQ count. |
| `Connections`, `Links` | Open AMQP connections and data links (excluding control links). |
| `WorkingSetBytes`, `SqliteBytes` | Resident memory and SQLite main file size (excluding WAL/SHM). |

## Operation logs

Emit one compact JSON line on stdout per completed HTTP administration or AMQP operation (off by default, independent of OTLP; invalid values disable logging):

```bash
SERVICEBUSLITE_OPERATION_LOGS=true SERVICEBUSLITE_OTEL_ENABLED=false \
  dotnet run --project src/ServiceBusLite.Native
```

Startup lines stay plain text; filter for `"event":"operation"`:

```json
{"timestamp":"2026-01-01T00:00:00.0000000+00:00","event":"operation","operation":"publish","target":"queue:1c168adb","outcome":"success","duration_ms":1.234,"trace_id":"33333333333333333333333333333333","span_id":"4444444444444444"}
```

| Field | Meaning |
| --- | --- |
| `timestamp` | UTC completion time (ISO 8601). |
| `event` | Always `operation`. |
| `operation` | `publish`, `receive`, `settlement`, `management`, or `admin_http` (max 32 chars). |
| `target` | Bounded sanitised identity: `queue:<hash>`, `topic:<hash>`, or `http:<METHOD>:<hash>` (first 8 lowercase hex chars of SHA-256; malformed/oversized inputs become `*:invalid`). |
| `outcome` | `success` or `failure`. |
| `duration_ms` | Monotonic elapsed ms rounded to 3 decimal places. |
| `trace_id`, `span_id` | Lowercase hex IDs matching OTLP spans when enabled, or generated per operation reusing a valid producer W3C trace ID. |
| `fault_injected`, `fault_type`, `fault_rule_id`, `fault_operation`, `fault_entity` | Added only when a fault was injected; labels the synthetic fault, bound rule ID, operation, fault type, and hashed target identity. |

See [Follow a retry in operation logs](diagnostic-workflows.md#follow-a-retry-in-operation-logs) for native, Docker, and Aspire commands.

## OpenTelemetry (OTLP) export

Set before launching the broker (PowerShell):

```powershell
$env:SERVICEBUSLITE_OTEL_ENABLED = "true"
$env:OTEL_EXPORTER_OTLP_ENDPOINT = "http://localhost:4317"
```

Standard `OTEL_EXPORTER_OTLP_*` variables configure endpoint, protocol, headers, compression, and timeouts; `OTEL_SDK_DISABLED=true` disables the SDK. Local capture and metrics remain independent.

The `ServiceBusLite` activity source and meter instrument AMQP publish, receive, and settlement, management publishes, and SDK Atom HTTP calls. `servicebuslite.operations` counts operations (one AMQP batch publish is one operation) tagged only with `servicebuslite.operation` (`publish`, `receive`, `settlement`, `admin_http`) and `servicebuslite.outcome` (`success`, `failure`). Web auto-instrumentation is off and Explorer history/charts are never exported.

## Prometheus scrape endpoint

Set `SERVICEBUSLITE_PROMETHEUS_ENABLED=true` to expose `GET /metrics` (`text/plain; version=0.0.4`, `Cache-Control: no-store`) on the headless broker's administration listener, independent of `SERVICEBUSLITE_OTEL_ENABLED` and `OTEL_SDK_DISABLED`, under the broker's [authority and origin checks](browser-safety.md). Explorer is not served on that listener. When disabled, `/metrics` remains a normal queue name.

```sh
SERVICEBUSLITE_PROMETHEUS_ENABLED=true dotnet run --project src/ServiceBusLite.Native
curl -sS http://127.0.0.1:5300/metrics
```

| Metric | Type | Meaning |
| --- | --- | --- |
| `servicebuslite_operations_total` | counter | Completed operations (`operation`, `outcome` labels). |
| `servicebuslite_operation_duration_seconds` | histogram | Operation latency in seconds (`operation`, `outcome` labels). |
| `servicebuslite_faults_injected_total` | counter | Injected faults (`operation`, `fault_type` labels; present when fault injection is enabled). |
| `servicebuslite_messages_sent_total` | counter | Committed ingress messages. |
| `servicebuslite_messages_routed_copies_total` | counter | Committed subscription copies. |
| `servicebuslite_messages_delivered_total` | counter | Committed deliveries (incl. retries and deferred retrieval). |
| `servicebuslite_messages_completed_total`, `_abandoned_total` | counter | Committed completions and abandonments. |
| `servicebuslite_messages_expired_total`, `_dead_lettered_total` | counter | Committed expirations and DLQ moves. |
| `servicebuslite_messages_main_depth` | gauge | Current main-store entries. |
| `servicebuslite_messages_active`, `_locked`, `_deferred`, `_scheduled` | gauge | Current main-store state counts. |
| `servicebuslite_dlq_depth` | gauge | Current DLQ count across all states. |
| `servicebuslite_connections`, `servicebuslite_links` | gauge | Current AMQP connections and data links. |
| `servicebuslite_process_working_set_bytes`, `servicebuslite_sqlite_bytes` | gauge | Resident memory and SQLite main file bytes. |

Message counters are namespace totals reset to zero on restart.

## Correlating .NET sends

With `Azure.Messaging.ServiceBus` 7.21.0, start a W3C `Activity` around `SendMessageAsync` or `TryAddMessage`. Set `AZURE_EXPERIMENTAL_ENABLE_ACTIVITY_SOURCE=true` (or `AppContext.SetSwitch("Azure.Experimental.EnableActivitySource", true)`) before SDK initialisation and subscribe your client tracer to `Azure.Messaging.ServiceBus.Message` (or `Azure.Messaging.ServiceBus.*`). Export client and broker traces to the same collector; client redaction is configured separately.

- The broker reads `traceparent` first, then `Diagnostic-Id` (55-character valid W3C string with nonzero trace/span IDs); missing or malformed values start a root span without affecting delivery.
- Single publishes, receives, and settlements use the producer context as remote parent. Batch publishes start a separate trace linked to each member's valid context; individual receives/settlements still parent to that member.
- Subscription copies retain their properties unchanged. The broker ignores `tracestate`, baggage, and ambient HTTP request context, and never uses trace IDs as metric labels.

## What is never exported or logged

Operation logs, OTLP spans/metrics, Prometheus `/metrics`, and Activity metadata exports omit message bodies (except local Explorer body capture when explicitly enabled), application properties, DLQ descriptions, raw entity names/paths (hashed in operation logs, omitted in OTLP/Prometheus), raw query strings, SAS credentials, `Authorization` headers, cookies, lock tokens, SQL expressions, and exception text. Injected-fault telemetry follows the same rules: rule IDs and fault types are bounded labels, and `fault_entity` uses the hashed operation target rather than a raw entity name. OTLP and Prometheus also omit message IDs, correlation IDs, and connection endpoints. Use synthetic data only ([SECURITY.md](../SECURITY.md)).
