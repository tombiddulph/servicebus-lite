# Telemetry and diagnostics

Service Bus Lite provides in-Explorer diagnostics (working completely offline), stdout JSON operation logs, OpenTelemetry (OTLP) export, and Prometheus scraping.

| Question | Where to look | Default |
| --- | --- | --- |
| What happened to a delivery? | **Explorer → Activity** | Metadata capture on (in memory per run). |
| Which consumers are attached? | **Explorer → Activity → Connections** or **[Dependencies](dependencies.md)** | Live AMQP snapshot. |
| Is the backlog growing? | **Explorer → Metrics** | On-demand local samples. |
| Can I read a past body? | **Entities → Peek** or **Activity → Lifecycle** | Body capture off until enabled. |
| Which client span triggered this? | OTLP collector or [Aspire dashboard](aspire-dashboard.md) | Off (`SERVICEBUSLITE_OTEL_ENABLED=true`). |
| Which operations ran without a collector? | Stdout / `docker logs` / Aspire console | Off (`SERVICEBUSLITE_OPERATION_LOGS=true`). |

## Activity and body capture

Activity records committed broker transitions (publish, routed copies, delivery, settlements, schedules, lock events, removals, and `FaultInjected` events when fault injection is enabled), ordered by monotonic position within a broker run.

- **Retention:** Up to **10,000 events or 30 minutes** in memory (cleared on restart even with SQLite).
- **Controls (`Activity → Capture and retention`):** **Pause** freezes the view; **Clear history** drops retained events; **Disable capture** clears history and resets body consent.
- **Lineage & export:** **Lifecycle** follows internal instance/parent IDs across retries, fan-out copies, and DLQ moves. **Export selected metadata** writes `activity.json` (omitting IDs/rule names over 128 chars and paths over 512 chars).
- **Optional body capture:** Enable **Capture message bodies** to retain up to **1 MiB** of decoded AMQP data/string bodies in memory for **Show captured body**, **Replay in composer**, or **Export selected with body** (`activity-with-body.json`). **Stop capturing bodies** deletes retained bodies while keeping metadata.

## Local metrics

Open **Explorer → Metrics** before generating traffic to establish a baseline. Windows cover **1, 5, 15, or 60 minutes** (up to 720 points, 64 entities, sampled every 5 seconds while open). `0` means a measured idle interval; blank/`null` means unknown (first sample, gap, or disabled capture).

| Field | Meaning |
| --- | --- |
| `Sent`, `RoutedCopies`, `Delivered` | Accepted ingress messages, routed subscription copies, and deliveries (including retries and deferred receives). |
| `Completed`, `Abandoned`, `Expired`, `DeadLettered` | Settled, expired, and dead-lettered counts. |
| `MainDepth`, `DeadLetterDepth` | Committed main-store and DLQ counts. |
| `Active`, `Locked`, `Deferred`, `Scheduled` | Main-store state breakdown (reading never triggers expiry or activation). |
| `Connections`, `Links` | Open AMQP connections and data links (excluding control links). |
| `WorkingSetBytes`, `SqliteBytes` | Resident memory and SQLite main file size. |

## Operation logs

Emit one compact JSON line to stdout per completed AMQP or HTTP administration operation (independent of OTLP):

**Bash**

```bash
SERVICEBUSLITE_OPERATION_LOGS=true SERVICEBUSLITE_OTEL_ENABLED=false \
  dotnet run --project src/ServiceBusLite.Native
```

**PowerShell**

```pwsh
$env:SERVICEBUSLITE_OPERATION_LOGS = 'true'
$env:SERVICEBUSLITE_OTEL_ENABLED = 'false'
dotnet run --project src/ServiceBusLite.Native
```

Filter stdout for `"event":"operation"`:

```json
{"timestamp":"2026-01-01T00:00:00.0000000+00:00","event":"operation","operation":"publish","target":"queue:1c168adb","outcome":"success","duration_ms":1.234,"trace_id":"33333333333333333333333333333333","span_id":"4444444444444444"}
```

| Field | Meaning |
| --- | --- |
| `timestamp` | UTC completion time (ISO 8601). |
| `event` | Always `operation`. |
| `operation` | `publish`, `receive`, `settlement`, `management`, or `admin_http`. |
| `target` | Hashed target (`queue:<hash>`, `topic:<hash>`, or `http:<METHOD>:<hash>`, 8-char SHA-256 prefix; invalid inputs become `*:invalid`). |
| `outcome` | `success` or `failure`. |
| `duration_ms` | Elapsed milliseconds (3 decimal places). |
| `trace_id`, `span_id` | Lowercase hex IDs matching OTLP spans when enabled, or generated reusing a valid producer W3C trace ID. |
| `fault_injected`, `fault_type`, `fault_rule_id`, `fault_operation`, `fault_entity` | Present only when a fault was injected. |

## OpenTelemetry (OTLP) export

Set before launching the broker:

**Bash**

```bash
SERVICEBUSLITE_OTEL_ENABLED=true \
OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317 \
  servicebus-lite
```

**PowerShell**

```pwsh
$env:SERVICEBUSLITE_OTEL_ENABLED = 'true'
$env:OTEL_EXPORTER_OTLP_ENDPOINT = 'http://localhost:4317'
servicebus-lite
```

Standard `OTEL_EXPORTER_OTLP_*` variables configure endpoint, protocol, headers, compression, and timeouts; `OTEL_SDK_DISABLED=true` disables the SDK. The `ServiceBusLite` activity source and meter cover AMQP publish, receive, settlement, management publishes, and SDK Atom HTTP calls (`servicebuslite.operations` tagged with `servicebuslite.operation` and `servicebuslite.outcome`).

## Prometheus `/metrics`

Expose `GET /metrics` (`text/plain; version=0.0.4`, `Cache-Control: no-store`) on the broker's administration listener independently of OTLP:

**Bash**

```bash
SERVICEBUSLITE_PROMETHEUS_ENABLED=true dotnet run --project src/ServiceBusLite.Native
# In another terminal:
curl -fsS http://127.0.0.1:5300/metrics
```

**PowerShell**

```pwsh
$env:SERVICEBUSLITE_PROMETHEUS_ENABLED = 'true'
dotnet run --project src/ServiceBusLite.Native
# In another terminal:
Invoke-RestMethod http://127.0.0.1:5300/metrics
```

When enabled, the broker collects counters and operation durations from startup, including operations completed before the first scrape. When disabled, `metrics` remains a normal queue name.

| Metric | Type | Meaning |
| --- | --- | --- |
| `servicebuslite_operations_total` | counter | Completed operations (`operation`, `outcome`). |
| `servicebuslite_operation_duration_seconds` | histogram | Operation latency in seconds (`operation`, `outcome`). |
| `servicebuslite_faults_injected_total` | counter | Injected faults (`operation`, `fault_type`; present when fault injection is enabled). |
| `servicebuslite_messages_sent_total`, `_routed_copies_total`, `_delivered_total` | counter | Ingress, routed copies, and deliveries. |
| `servicebuslite_messages_completed_total`, `_abandoned_total`, `_expired_total`, `_dead_lettered_total` | counter | Settlement, expiry, and DLQ totals. |
| `servicebuslite_messages_main_depth`, `_active`, `_locked`, `_deferred`, `_scheduled`, `servicebuslite_dlq_depth` | gauge | Current main-store and DLQ counts. |
| `servicebuslite_connections`, `servicebuslite_links` | gauge | Open AMQP connections and data links. |
| `servicebuslite_process_working_set_bytes`, `servicebuslite_sqlite_bytes` | gauge | Resident memory and SQLite main file bytes. |

## Correlating .NET sends

With `Azure.Messaging.ServiceBus` 7.21.0, enable `AZURE_EXPERIMENTAL_ENABLE_ACTIVITY_SOURCE=true` (or `AppContext.SetSwitch("Azure.Experimental.EnableActivitySource", true)`) before SDK initialisation and subscribe your client tracer to `Azure.Messaging.ServiceBus.*`.

- The broker reads `traceparent`, falling back to `Diagnostic-Id` (55-char valid W3C format). Missing or malformed values start a root span without affecting delivery.
- Single publishes, receives, and settlements parent to the producer context; batch publishes link to each member's valid context while individual receives still parent to that member.
- `tracestate`, baggage, and ambient HTTP request contexts are ignored, and trace IDs are never used as metric labels.

## Redaction

Operation logs, OTLP, Prometheus, and Activity metadata exports never include message bodies (unless Explorer body capture is explicitly enabled), application properties, DLQ descriptions, raw entity names (hashed in operation logs, omitted in OTLP/Prometheus), query strings, SAS credentials, `Authorization` headers, cookies, lock tokens, SQL expressions, or exception text. OTLP and Prometheus also omit message IDs, correlation IDs, and connection endpoints.
