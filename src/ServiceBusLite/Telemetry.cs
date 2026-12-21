namespace ServiceBusLite;

using System.Diagnostics;
using System.Diagnostics.Metrics;
using OpenTelemetry;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;

internal static class Telemetry
{
    internal const string SourceName = "ServiceBusLite";
    internal const string MeterName = "ServiceBusLite";

    internal static readonly ActivitySource ActivitySource = new(SourceName);
    internal static readonly Meter Meter = new(MeterName);
    private static readonly Counter<long> Operations = Meter.CreateCounter<long>(
        "servicebuslite.operations", "{operation}");
    internal static bool MetricsEnabled => Operations.Enabled;

    internal static TelemetryProviders? StartIfEnabled()
    {
        if (!bool.TryParse(Environment.GetEnvironmentVariable("SERVICEBUSLITE_OTEL_ENABLED"), out var enabled)
            || !enabled
            || bool.TryParse(Environment.GetEnvironmentVariable("OTEL_SDK_DISABLED"), out var sdkDisabled) && sdkDisabled)
        {
            return null;
        }

        var traces = Sdk.CreateTracerProviderBuilder()
            .ConfigureResource(resource => resource.AddService(SourceName))
            .AddSource(SourceName)
            .AddOtlpExporter()
            .Build();
        try
        {
            var metrics = Sdk.CreateMeterProviderBuilder()
                .ConfigureResource(resource => resource.AddService(SourceName))
                .AddMeter(MeterName)
                .AddOtlpExporter()
                .Build();
            return new TelemetryProviders(traces, metrics);
        }
        catch
        {
            traces.Dispose();
            throw;
        }
    }

    private static ActivityContext Extract(Amqp.Message message)
    {
        var properties = message.ApplicationProperties?.Map;
        return Parse(properties?["traceparent"]) ?? Parse(properties?["Diagnostic-Id"]) ?? default;

        static ActivityContext? Parse(object? value) =>
            // TryParse validates the IDs and flags but skips the three separators.
            value is string { Length: 55 } id && id[2] == '-' && id[35] == '-' && id[52] == '-'
            && ActivityContext.TryParse(id, traceState: null, isRemote: true, out var context)
                ? context : null;
    }

    internal static Operation? StartOperation(string name, bool deferTrace = false)
    {
        var tracing = ActivitySource.HasListeners();
        if (!tracing && !Operations.Enabled)
            return null;
        var operation = new Operation(name, tracing);
        if (!deferTrace)
            operation.StartTrace();
        return operation;
    }

    internal sealed class Operation(string name, bool tracing) : IDisposable
    {
        private readonly DateTimeOffset _start = tracing ? DateTimeOffset.UtcNow : default;
        private Activity? _activity;
        private bool _pending = tracing;
        private bool _succeeded;

        internal void StartTrace(Amqp.Message? message = null, IReadOnlyList<Amqp.Message>? batch = null)
        {
            if (!_pending)
                return;
            _pending = false;
            if (batch is { Count: 1 })
                message = batch[0];
            var parent = message is null ? default : Extract(message);
            var links = batch is { Count: > 1 }
                ? batch.Select(Extract).Where(context => context != default).Distinct()
                    .Select(context => new ActivityLink(context)).ToArray()
                : null;

            // Never inherit ambient request metadata or make this span a parent of unrelated work.
            var ambient = Activity.Current;
            Activity.Current = null;
            try
            {
                _activity = ActivitySource.StartActivity($"servicebuslite.{name}", ActivityKind.Internal,
                    parent, links: links, startTime: _start);
            }
            finally
            {
                Activity.Current = ambient;
            }
        }

        internal void Succeed() => _succeeded = true;

        public void Dispose()
        {
            // A failure before decoding still gets a root span.
            if (_pending)
                StartTrace();
            var outcome = _succeeded ? "success" : "failure";
            _activity?.SetTag("servicebuslite.operation", name);
            _activity?.SetTag("servicebuslite.outcome", outcome);
            if (!_succeeded)
            {
                _activity?.SetStatus(ActivityStatusCode.Error);
            }

            var tags = new TagList
            {
                { "servicebuslite.operation", name },
                { "servicebuslite.outcome", outcome }
            };
            Operations.Add(1, tags);
            if (_activity is not null)
            {
                // Stop restores the null activity that was current at StartActivity.
                var ambient = Activity.Current;
                try { _activity.Dispose(); }
                finally { Activity.Current = ambient; }
            }
        }
    }
}

internal sealed class TelemetryProviders(TracerProvider traces, MeterProvider metrics) : IDisposable
{
    public void Dispose()
    {
        try
        {
            metrics.Dispose();
        }
        finally
        {
            traces.Dispose();
        }
    }
}
