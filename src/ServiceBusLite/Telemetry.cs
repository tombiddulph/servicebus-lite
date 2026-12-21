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

    internal static Operation? StartOperation(string name)
    {
        if (!ActivitySource.HasListeners() && !Operations.Enabled)
            return null;
        var ambient = Activity.Current;
        Activity.Current = null;
        try
        {
            return new Operation(name, ActivitySource.StartActivity($"servicebuslite.{name}", ActivityKind.Internal));
        }
        finally
        {
            // Inbound HTTP activities may carry raw URLs; keep these operations as independent roots.
            Activity.Current = ambient;
        }
    }

    internal sealed class Operation(string name, Activity? activity) : IDisposable
    {
        private bool _succeeded;

        internal void Succeed() => _succeeded = true;

        public void Dispose()
        {
            var outcome = _succeeded ? "success" : "failure";
            activity?.SetTag("servicebuslite.operation", name);
            activity?.SetTag("servicebuslite.outcome", outcome);
            if (!_succeeded)
            {
                activity?.SetStatus(ActivityStatusCode.Error);
            }

            var tags = new TagList
            {
                { "servicebuslite.operation", name },
                { "servicebuslite.outcome", outcome }
            };
            Operations.Add(1, tags);
            activity?.Dispose();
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
