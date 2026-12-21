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
bounded `servicebuslite.operation` and `servicebuslite.outcome` attributes. Entity names, request
paths, headers, credentials, message bodies, application properties and SQL are not collected.
Web/HTTP auto-instrumentation is not enabled.

Telemetry export is separate from the optional Prometheus endpoint described in issue #20.
