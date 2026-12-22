# Local diagnostics and OpenTelemetry

Use the [diagnostic workflows](diagnostic-workflows.md) to trace a retry, preview routing
or reproduce a delivery with synthetic data. Explorer works offline with OTLP disabled.

| Question | Where to look | Default and scope |
|---|---|---|
| What happened to this delivery? | **Activity → Live activity & history** | Metadata capture on; one in-memory history per broker run. |
| Which consumers are connected? | **Activity → Connections** | Current AMQP snapshot, independent of capture. |
| Is the backlog growing? | **Metrics** | Local samples taken on demand, shared by viewers. |
| Can I read the body? | **Entities → Peek** for live messages; **Activity → Lifecycle** for captured messages | Body capture is off by default. |
| Which client operation led to this span? | An OTLP collector or [Aspire dashboard](aspire-dashboard.md) | External trace and metric export off until enabled. |
| Which broker operation ran without a collector? | Process stdout, `docker logs` or Aspire resource logs | Off until `SERVICEBUSLITE_OPERATION_LOGS=true`; one compact JSON line per completed operation. |

## Activity and retention

The broker records committed transitions. A failed or rolled-back write adds no success
event for that change. A publish can produce several `Copied` events, and one delivery
can be abandoned, retried, deferred, completed or dead-lettered. History also records
scheduling, activation, cancellation, lock renewal, expiry and removal. Use the event
position within a broker run for ordering. UTC timestamps cannot establish order across hosts.

History holds **10,000 events or 30 minutes**, whichever limit is reached first.
New events evict the oldest entries at capacity. Reads and writes expire aged entries.
These limits are fixed in Explorer. **Pause** freezes the displayed upper position;
retention continues. **Older events** pauses and pages back through up to 100 matches
at a time. **Resume** returns to the latest page.

Under **Activity → Capture and retention**, changes affect **everyone using this broker**:

- **Clear history** removes retained events and leaves capture running.
- **Disable capture** clears history and resets body consent. Positions still
  advance. **Enable capture** collects metadata for future events only.
- Neither action deletes queued messages, settles deliveries, erases earlier chart
  samples or recalls files and telemetry already exported.

**History incomplete** identifies missing positions. The gap alone cannot distinguish
expiry, eviction, clearing or disabled capture. A restart creates a new broker ID and
empty history, even with SQLite. Recovered messages get fresh diagnostic identities
without a synthetic publish. Explorer compares broker IDs in tab session storage when
available. An empty search cannot prove a send never happened.

### Identity and privacy

Message and correlation IDs are producer-supplied search hints. Repeated sends can
share both. **Lifecycle** follows internal instance and parent IDs: retries stay on
one instance, and each routed copy has its own instance. A dead-letter move preserves
lineage even if the entity and sequence change. A fresh send starts a new publication.
Missing events can leave only part of that history visible.

**Export selected metadata** downloads one event and its broker ID in `activity.json`.
It includes the position, UTC time, result, entity, sequence, attempt, rule, instance
and parent IDs, message ID and correlation ID where available. Message IDs, correlation
IDs and rule names over 128 characters and entity paths over 512 characters are omitted. Treat these names
and IDs as potentially sensitive. The metadata export omits bodies, application properties,
dead-letter descriptions, credentials and settlement tokens.

### Optional body capture

Use synthetic messages on a trusted broker. **Capture message bodies → Confirm enable
body capture** allows every Explorer user to read captured bodies, including after
settlement. It applies to new AMQP data and string bodies across the broker. History keeps up to **1 MiB**
of decoded bodies in memory. This can evict entire older events before either the
age or event limit. Unsupported AMQP body types and events recorded before consent
have no body to show. Restarting the broker discards history and resets consent.

Select a **Lifecycle** event and choose **Show captured body**. Binary data appears
as Base64. **Export selected with body** includes the selected body as Base64 in
`activity-with-body.json`. **Stop capturing bodies** removes retained bodies while
keeping event metadata. Clearing history leaves capture settings in place. Neither
operation can recall downloads or data already sent to clients. See the
[replay and cleanup walkthrough](diagnostic-workflows.md#replay-a-captured-body).

## Local metrics

Open **Metrics** before generating traffic. The first observation establishes a baseline.
Visible, connected tabs with automatic refresh request samples about every five seconds.
The broker keeps up to 720 points for 1, 5, 15 or 60 minute views. A restart discards them.
Message rates come from committed events. A capture gap, disabled capture or at least
ten seconds between observations can make rates **unknown**. Zero means a measured
idle interval. Independent depth and connection gauges may still be available.
See [local metrics](local-metrics.md) for units, sampling limits and partial snapshots.

## Operation logs

For CI, headless processes and `docker logs`, opt in to one compact JSON line on
stdout for each completed HTTP administration or AMQP operation:

```bash
SERVICEBUSLITE_OPERATION_LOGS=true SERVICEBUSLITE_OTEL_ENABLED=false \
  dotnet run --project src/ServiceBusLite
```

Logging is off by default. Invalid values are treated as off. It is independent of
OTLP export: no collector, listener or provider is required, and enabling OTLP does
not enable these logs. Startup messages and warnings keep their normal lines, so
read only lines whose `event` is `operation`.

```json
{"timestamp":"2026-01-01T00:00:00.0000000+00:00","event":"operation","operation":"publish","target":"queue:1c168adb","outcome":"success","duration_ms":1.234,"trace_id":"33333333333333333333333333333333","span_id":"4444444444444444"}
```

The event is emitted when an operation completes, with:

| Field | Meaning |
|---|---|
| `timestamp` | UTC completion time in ISO 8601 format. |
| `event` | Always `operation`. |
| `operation` | `publish`, `receive`, `settlement` or `admin_http`. |
| `target` | Safe bounded identity: `queue:<hash>`, `topic:<hash>` or `http:<METHOD>:<hash>`, where `<hash>` is the first 8 lowercase hexadecimal characters of SHA-256 over the bounded entity identity or HTTP path. Missing, malformed or oversized identities become `<kind>:invalid` or `http:<METHOD>:invalid`. Raw entity names and paths are never logged. |
| `outcome` | `success` or `failure`. |
| `duration_ms` | Elapsed monotonic time rounded to three decimal places. |
| `trace_id`, `span_id` | Lowercase hexadecimal correlation IDs. With OTLP tracing they match the span; otherwise a valid producer W3C trace ID is reused when present and IDs are generated per operation. |

Operation names are limited to 32 characters and targets to 128 sanitized
characters; the line contains no exception text. Payloads, application properties,
raw query strings, raw entity names or paths, SAS credentials, authorization
headers, cookies, message/correlation IDs and lock tokens are never logged. Target
identities are hashed only when logging is enabled, so disabled operations allocate
no target strings. When logging is off, no log formatting, serialization or write
occurs.

See [follow a synthetic retry in native, Docker and Aspire logs](diagnostic-workflows.md#follow-a-retry-in-operation-logs).

## Enable OTLP export

To send broker traces and metrics to a local collector, set these in the broker's
PowerShell session before launch:

```powershell
$env:SERVICEBUSLITE_OTEL_ENABLED = "true"
$env:OTEL_EXPORTER_OTLP_ENDPOINT = "http://localhost:4317"
```

The official OpenTelemetry .NET OTLP exporter uses the standard `OTEL_EXPORTER_OTLP_*`
environment variables for endpoint, protocol, headers, compression, and timeouts.
Set `OTEL_SDK_DISABLED=true` to disable the SDK even when ServiceBusLite telemetry is opted in.
No providers or exporters are created unless `SERVICEBUSLITE_OTEL_ENABLED=true` and the SDK is
not disabled. These settings leave local capture and sampling independent.

The `ServiceBusLite` activity source and meter instrument AMQP publish, receive and
settlement, management publishes and SDK administration HTTP operations.
`servicebuslite.operations` counts operations: one AMQP batch publish can represent many
messages. The broker adds only `servicebuslite.operation` (`publish`, `receive`,
`settlement`, `admin_http`) and `servicebuslite.outcome` (`success`, `failure`) as
operation tags on spans and counter measurements. It excludes message and correlation
IDs, raw headers, properties, bodies, credentials, locks, entity names, paths and SQL.
The exporter sends trace context and resource metadata. Review collector access and
retention separately. The broker does not enable web auto-instrumentation or upload
Explorer history or chart samples.

## Optional Prometheus scrape endpoint

Set `SERVICEBUSLITE_PROMETHEUS_ENABLED=true` before launch to expose `GET /metrics` on
the administration listener. It is off by default. The endpoint is independent of
`SERVICEBUSLITE_OTEL_ENABLED` and the OTLP exporter; `OTEL_SDK_DISABLED` does not turn
the scrape endpoint off.

```sh
SERVICEBUSLITE_PROMETHEUS_ENABLED=true dotnet run --project src/ServiceBusLite
curl -sS http://127.0.0.1:5300/metrics
```

The response uses Prometheus text format (`text/plain; version=0.0.4`) and
`Cache-Control: no-store`. It reuses the existing `ServiceBusLite` .NET meter and activity
source, plus the namespace aggregate reader used by local metrics. When disabled, no
Prometheus collector or listener is created and `/metrics` is not reserved; a queue named
`metrics` keeps its normal Atom administration route.

| Metric | Type | Meaning |
|---|---|---|
| `servicebuslite_operations_total` | counter | Completed broker and administration operations, labeled by `operation` and `outcome`. |
| `servicebuslite_operation_duration_seconds` | histogram | Operation latency in seconds, with the same `operation` and `outcome` labels and Prometheus `le` buckets. |
| `servicebuslite_messages_sent_total` | counter | Committed logical messages accepted at ingress. |
| `servicebuslite_messages_routed_copies_total` | counter | Committed subscription copies created by routing. |
| `servicebuslite_messages_delivered_total` | counter | Committed deliveries, including retries and deferred retrieval. |
| `servicebuslite_messages_completed_total` | counter | Committed completions. |
| `servicebuslite_messages_abandoned_total` | counter | Committed abandonments. |
| `servicebuslite_messages_expired_total` | counter | Committed expirations. |
| `servicebuslite_messages_dead_lettered_total` | counter | Committed moves to a dead-letter queue. |
| `servicebuslite_messages_main_depth` | gauge | Current entries in main stores. |
| `servicebuslite_messages_active`, `_locked`, `_deferred`, `_scheduled` | gauge | Current main-store message states. |
| `servicebuslite_dlq_depth` | gauge | Current messages in dead-letter queues across all states. |
| `servicebuslite_connections`, `servicebuslite_links` | gauge | Current AMQP connections and attached data links. |
| `servicebuslite_process_working_set_bytes`, `servicebuslite_sqlite_bytes` | gauge | Process resident memory and SQLite main file bytes. |

`operation` values are limited to `publish`, `receive`, `settlement` and `admin_http`;
`outcome` is `success` or `failure`. No metric has entity names, paths, message IDs,
connection endpoints, credentials or other per-message labels. The response contains no
message contents, application properties, headers or SQL. Message counts are namespace
totals from committed diagnostic transitions; a process restart starts them at zero.
Kestrel's [authority and origin checks](browser-safety.md) also apply to `/metrics`.

## Correlating .NET sends

With `Azure.Messaging.ServiceBus` 7.21.0, start a W3C `Activity` around the send (or around
`TryAddMessage` when building a batch). The SDK can propagate that activity in `Diagnostic-Id`.
For SDK message spans, set `AZURE_EXPERIMENTAL_ENABLE_ACTIVITY_SOURCE=true` in the **client**
process before the SDK initializes, or call
`AppContext.SetSwitch("Azure.Experimental.EnableActivitySource", true)` at startup. Subscribe
the client tracer provider to `Azure.Messaging.ServiceBus.Message` (or `Azure.Messaging.ServiceBus.*`
for all SDK operations). Configure the client exporter separately and review its attributes:
the broker's redaction applies only to `ServiceBusLite` spans.

Send both applications' traces to the same collector. In Aspire or another trace viewer,
search for the producer's trace ID. Sampling can affect which spans appear.

- The broker reads a valid W3C `traceparent` application property first, then `Diagnostic-Id`.
  If both are valid and disagree, `traceparent` wins. Values must be 55-character strings
  with valid separators and nonzero trace and span IDs. Missing or malformed values leave
  the operation as a root when neither property is usable. Delivery is unaffected.
- A single publish and instrumented AMQP receives and settlements use the message's
  producer context as their remote parent when available. Subscription copies retain
  their own application properties. Tracing never rewrites them or adds broker headers.
- A multi-message publish starts a separate trace with links to the distinct valid contexts
  of its members. Look at the span links to follow a batch across traces. Each member's
  receive and settlement still use only that member's context.

Only parsed IDs and trace flags participate in correlation. The broker ignores `tracestate`,
baggage and ambient request context. It never uses a trace ID as a metric label.
Explorer's correlation ID filter searches the message field; a W3C trace ID belongs
in the trace viewer. Neither value proves the sender's identity.
