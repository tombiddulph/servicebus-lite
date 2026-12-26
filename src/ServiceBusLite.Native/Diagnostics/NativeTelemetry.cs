using System.Diagnostics;
using System.Diagnostics.Metrics;
using ServiceBusLite.Native.Codec;

namespace ServiceBusLite.Native.Diagnostics;

/// <summary>
/// Native entry points for the shared ServiceBusLite telemetry contract.
/// OTLP export and operation logs stay opt-in and use the existing environment switches.
/// </summary>
internal static class NativeTelemetry
{
    internal const string SourceName = ServiceBusLite.Telemetry.SourceName;
    internal const string MeterName = ServiceBusLite.Telemetry.MeterName;
    internal const string OperationLogsEnvironmentVariable = ServiceBusLite.Telemetry.OperationLogsEnvironmentVariable;

    internal static ActivitySource ActivitySource => ServiceBusLite.Telemetry.ActivitySource;
    internal static Meter Meter => ServiceBusLite.Telemetry.Meter;
    internal static bool MetricsEnabled => ServiceBusLite.Telemetry.MetricsEnabled;
    internal static bool OperationLogsEnabled => ServiceBusLite.Telemetry.OperationLogsEnabled;

    internal static ServiceBusLite.TelemetryProviders? StartIfEnabled() =>
        ServiceBusLite.Telemetry.StartIfEnabled();

    internal static NativeOperation? StartOperation(string name, bool deferTrace = false,
        string? targetKind = null, string? targetMethod = null, string? targetIdentity = null) =>
        ServiceBusLite.Telemetry.StartOperation(name, deferTrace, targetKind, targetMethod, targetIdentity) is { } operation
            ? new NativeOperation(operation)
            : null;

    internal static NativeOperation? StartHttpOperation(string method, string path) =>
        StartOperation("admin_http", targetKind: "http", targetMethod: method, targetIdentity: path);

    internal static string Target(string? targetKind, string? targetIdentity) =>
        ServiceBusLite.Telemetry.BuildTarget(targetKind, null, targetIdentity);
}

/// <summary>Disposable operation scope wrapping the shared telemetry operation.</summary>
internal sealed class NativeOperation(ServiceBusLite.Telemetry.Operation operation) : Administration.INativeAdministrationOperation
{
    private ServiceBusLite.Telemetry.Operation? _operation = operation;

    internal void StartTrace(AmqpEnvelope? envelope = null, IReadOnlyList<AmqpEnvelope>? batch = null)
    {
        var current = _operation;
        if (current is null)
        {
            return;
        }

        if (batch is { Count: > 1 })
        {
            current.StartTrace(envelope?.ApplicationProperties,
                [.. batch.Select(item => (IReadOnlyDictionary<string, object?>?)item.ApplicationProperties)]);
        }
        else if (batch is { Count: 1 })
        {
            current.StartTrace(batch[0].ApplicationProperties);
        }
        else
        {
            current.StartTrace(envelope?.ApplicationProperties);
        }
    }

    internal void StartTrace(IReadOnlyDictionary<string, object?>? applicationProperties) =>
        _operation?.StartTrace(applicationProperties);

    internal void StartTrace(IReadOnlyList<ServiceBusLite.Broker.Message> batch)
    {
        var current = _operation;
        if (current is null)
        {
            return;
        }

        if (batch is { Count: > 1 })
        {
            current.StartTrace(null,
                [.. batch.Select(item => (IReadOnlyDictionary<string, object?>?)item.UserProperties)]);
        }
        else if (batch is { Count: 1 })
        {
            current.StartTrace(batch[0].UserProperties);
        }
        else
        {
            current.StartTrace();
        }
    }

    internal void StartTrace(ServiceBusLite.Broker.Message? message,
        IReadOnlyList<ServiceBusLite.Broker.Message>? batch = null)
    {
        var current = _operation;
        if (current is null)
        {
            return;
        }

        if (batch is { Count: > 1 })
        {
            current.StartTrace(message?.UserProperties,
                [.. batch.Select(item => (IReadOnlyDictionary<string, object?>?)item.UserProperties)]);
        }
        else if (batch is { Count: 1 })
        {
            current.StartTrace(batch[0].UserProperties);
        }
        else
        {
            current.StartTrace(message?.UserProperties);
        }
    }

    public void Succeed() => _operation?.Succeed();

    internal void MarkFault(string faultType, string ruleId, string operation, string? entityTarget) =>
        _operation?.MarkFault(faultType, ruleId, operation, entityTarget);

    public void Dispose() => Interlocked.Exchange(ref _operation, null)?.Dispose();
}
