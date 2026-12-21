# OpenTelemetry

Telemetry is off by default. To enable tracing and metrics over OTLP, set:

```powershell
$env:SERVICEBUSLITE_OTEL_ENABLED = "true"
```

The official OpenTelemetry .NET OTLP exporter uses the standard `OTEL_EXPORTER_OTLP_*`
environment variables for endpoint, protocol, headers, compression, and timeouts. For example:

```powershell
$env:OTEL_EXPORTER_OTLP_ENDPOINT = "http://localhost:4317"
```

Set `OTEL_SDK_DISABLED=true` to disable the SDK even when ServiceBusLite telemetry is opted in.
No providers or exporters are created unless `SERVICEBUSLITE_OTEL_ENABLED=true` and the SDK is
not disabled.

The `ServiceBusLite` activity source and meter report AMQP publish, receive and settlement, plus
administration HTTP operations. Spans and the `servicebuslite.operations` counter use only the
bounded `servicebuslite.operation` and `servicebuslite.outcome` attributes. The broker never
exports raw headers, application properties, bodies, credentials, delivery handles, entity names,
request paths or SQL. Web/HTTP auto-instrumentation is disabled.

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
- A single publish, each receive and each settlement use the message's producer context as
  their remote parent. Subscription copies retain their own application properties. Tracing
  never rewrites them or adds broker headers.
- A multi-message publish starts a separate trace with links to the distinct valid contexts
  of its members. Look at the span links to follow a batch across traces. Each member's
  receive and settlement still use only that member's context.

Only parsed IDs and trace flags participate in correlation. The broker ignores `tracestate`,
baggage and ambient request context. It never uses a trace ID as a metric label.

Telemetry export is separate from the optional Prometheus endpoint described in issue #20.
