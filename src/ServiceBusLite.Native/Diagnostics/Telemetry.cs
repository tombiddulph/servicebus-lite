using System.Buffers;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using OpenTelemetry;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;

namespace ServiceBusLite;

/// <summary>
/// Native equivalent of the managed telemetry core. It keeps the same activity
/// source, meter, tags, hashed targets and operation-log JSON contract without
/// taking an AMQPNetLite dependency.
/// </summary>
internal static class Telemetry
{
    internal const string SourceName = "ServiceBusLite";
    internal const string MeterName = "ServiceBusLite";
    internal const string OperationLogsEnvironmentVariable = "SERVICEBUSLITE_OPERATION_LOGS";

    internal static readonly ActivitySource ActivitySource = new(SourceName);
    internal static readonly Meter Meter = new(MeterName);
    private static readonly SearchValues<char> KindCharacters = SearchValues.Create(
        "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-");
    private static readonly Counter<long> Operations = Meter.CreateCounter<long>(
        "servicebuslite.operations", "{operation}");
    private static readonly Counter<long> FaultsInjected = Meter.CreateCounter<long>(
        "servicebuslite.faults.injected", "{fault}");

    internal static void RecordFaultInjected(string operation, string faultType)
    {
        var tags = new TagList
        {
            { "operation", operation },
            { "fault_type", faultType }
        };
        FaultsInjected.Add(1, tags);
    }

    internal static bool MetricsEnabled => Operations.Enabled;
    internal static bool OperationLogsEnabled =>
        bool.TryParse(Environment.GetEnvironmentVariable(OperationLogsEnvironmentVariable), out var enabled) && enabled;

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

    internal static ActivityContext? Extract(IReadOnlyDictionary<string, object?>? properties) =>
        Parse(properties?.GetValueOrDefault("traceparent")) ??
        Parse(properties?.GetValueOrDefault("Diagnostic-Id")) ?? default;

    private static ActivityContext? Parse(object? value) =>
        // TryParse validates the IDs and flags but skips the three separators.
        value is string { Length: 55 } id && id[2] == '-' && id[35] == '-' && id[52] == '-'
        && ActivityContext.TryParse(id, traceState: null, isRemote: true, out var context)
            ? context : null;

    internal static Operation? StartOperation(string name, bool deferTrace = false,
        string? targetKind = null, string? targetMethod = null, string? targetIdentity = null)
    {
        var logging = OperationLogsEnabled;
        var tracing = ActivitySource.HasListeners();
        if (!tracing && !Operations.Enabled && !logging)
        {
            return null;
        }

        var operation = new Operation(name, tracing, logging, targetKind, targetMethod, targetIdentity);
        if (!deferTrace)
        {
            operation.StartTrace();
        }

        return operation;
    }

    internal static string BuildTarget(string? kind, string? method, string? identity)
    {
        if (string.IsNullOrEmpty(kind))
        {
            return "unknown";
        }

        var normalizedKind = NormalizeKind(kind);
        if (normalizedKind is null)
        {
            return "unknown";
        }

        if (normalizedKind == "http")
        {
            var verb = CanonicalHttpMethod(method);
            if (string.IsNullOrEmpty(identity) || identity.Length > 512 ||
                identity.Contains('?') || identity.Contains('#'))
            {
                return "http:" + verb + ":invalid";
            }

            return "http:" + verb + ":" + ShortHash(identity);
        }
        if (string.IsNullOrEmpty(identity) || identity.Length > 512)
        {
            return normalizedKind + ":invalid";
        }

        return normalizedKind + ":" + ShortHash(identity);
    }

    private static string? NormalizeKind(string kind) =>
        kind.Length <= 16 && !kind.AsSpan().ContainsAnyExcept(KindCharacters) ? kind : null;

    private static string CanonicalHttpMethod(string? method) =>
        method?.ToUpperInvariant() switch
        {
            "GET" => "GET",
            "PUT" => "PUT",
            "DELETE" => "DELETE",
            "POST" => "POST",
            "PATCH" => "PATCH",
            "HEAD" => "HEAD",
            "OPTIONS" => "OPTIONS",
            _ => "OTHER"
        };

    private static string ShortHash(string identity)
    {
        Span<byte> utf8 = stackalloc byte[Encoding.UTF8.GetMaxByteCount(identity.Length)];
        int utf8Length = Encoding.UTF8.GetBytes(identity.AsSpan(), utf8);
        Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];
        _ = SHA256.TryHashData(utf8[..utf8Length], hash, out _);
        return Convert.ToHexStringLower(hash[..4]);
    }

    private static bool IsKindCharacter(char character) => KindCharacters.Contains(character);

    private static string NormalizeOperation(string operation)
    {
        if (string.IsNullOrEmpty(operation) || operation.Length > 32)
        {
            return "invalid";
        }

        var builder = new StringBuilder(operation.Length);
        foreach (var character in operation)
        {
            builder.Append(IsKindCharacter(character) ? character : '_');
        }

        return builder.ToString();
    }

    private static void WriteOperationLog(string operation, string target, string outcome,
        double durationMs, string traceId, string spanId, string? faultType = null,
        string? faultRuleId = null, string? faultOperation = null, string? faultEntity = null)
    {
        try
        {
            bool faulted = faultType is not null;
            var line = JsonSerializer.Serialize(new OperationLog(
                DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture),
                "operation",
                NormalizeOperation(operation),
                target,
                outcome,
                Math.Round(durationMs, 3),
                traceId,
                spanId,
                faulted ? true : null,
                faultType,
                faultRuleId,
                faultOperation,
                faultEntity), TelemetryJsonContext.Default.OperationLog);
            Console.Out.WriteLine(line);
        }
        catch
        {
            // Logging must never affect an AMQP or HTTP operation.
        }
    }

    internal sealed class Operation : IDisposable
    {
        private readonly string _name;
        private readonly bool _logging;
        private readonly DateTimeOffset _start;
        private readonly long _startTimestamp;
        private readonly string? _target;
        private Activity? _activity;
        private bool _pending;
        private bool _succeeded;
        private ActivityTraceId? _logTraceId;
        private string? _faultType;
        private string? _faultRuleId;
        private string? _faultOperation;
        private string? _faultEntity;

        internal Operation(string name, bool tracing, bool logging,
            string? targetKind, string? targetMethod, string? targetIdentity)
        {
            _name = name;
            _logging = logging;
            _pending = tracing;
            if (tracing)
            {
                _start = DateTimeOffset.UtcNow;
            }

            if (logging)
            {
                _startTimestamp = Stopwatch.GetTimestamp();
                _target = BuildTarget(targetKind, targetMethod, targetIdentity);
            }
        }

        internal void StartTrace(IReadOnlyDictionary<string, object?>? properties = null,
            IReadOnlyList<IReadOnlyDictionary<string, object?>?>? batch = null)
        {
            if (_logging && _logTraceId is null)
            {
                var logProperties = batch is { Count: 1 } ? batch[0] : batch is { Count: > 1 } ? null : properties;
                if (logProperties is not null && Extract(logProperties) is { } context && context != default)
                {
                    _logTraceId = context.TraceId;
                }
            }
            if (!_pending)
            {
                return;
            }

            _pending = false;
            IReadOnlyDictionary<string, object?>? single = properties;
            if (batch is { Count: 1 })
            {
                single = batch[0];
            }

            var parent = single is null ? null : Extract(single);
            var links = batch is { Count: > 1 }
                ? batch.Select(item => item is null ? (ActivityContext?)null : Extract(item))
                    .Where(context => context is { } value && value != default)
                    .Select(context => context!.Value)
                    .Distinct()
                    .Select(context => new ActivityLink(context)).ToArray()
                : null;

            // Never inherit ambient request metadata or make this span a parent of unrelated work.
            var ambient = Activity.Current;
            Activity.Current = null;
            try
            {
                _activity = ActivitySource.StartActivity($"servicebuslite.{_name}", ActivityKind.Internal,
                    parent ?? default, links: links, startTime: _start);
            }
            finally
            {
                Activity.Current = ambient;
            }
        }

        internal void Succeed() => _succeeded = true;

        internal void MarkFault(string faultType, string ruleId, string operation, string? entityTarget)
        {
            _faultType = faultType;
            _faultRuleId = ruleId;
            _faultOperation = operation;
            _faultEntity = entityTarget;
        }

        public void Dispose()
        {
            // A failure before decoding still gets a root span.
            if (_pending)
            {
                StartTrace();
            }

            var outcome = _succeeded ? "success" : "failure";
            _activity?.SetTag("servicebuslite.operation", _name);
            _activity?.SetTag("servicebuslite.outcome", outcome);
            if (_faultType is not null)
            {
                _activity?.SetTag("servicebuslite.fault_injected", true);
                _activity?.SetTag("servicebuslite.fault_type", _faultType);
                _activity?.SetTag("servicebuslite.fault_rule_id", _faultRuleId);
                _activity?.SetTag("servicebuslite.fault_operation", _faultOperation);
                if (_faultEntity is not null)
                {
                    _activity?.SetTag("servicebuslite.fault_entity", _faultEntity);
                }
            }

            if (!_succeeded)
            {
                _activity?.SetStatus(ActivityStatusCode.Error);
            }

            if (_logging)
            {
                var traceId = _activity?.TraceId ?? _logTraceId ?? ActivityTraceId.CreateRandom();
                var spanId = _activity?.SpanId ?? ActivitySpanId.CreateRandom();
                var elapsed = Stopwatch.GetElapsedTime(_startTimestamp).TotalMilliseconds;
                WriteOperationLog(_name, _target ?? "unknown", outcome, elapsed,
                    traceId.ToHexString(), spanId.ToHexString(),
                    _faultType, _faultRuleId, _faultOperation, _faultEntity);
            }

            var tags = new TagList
            {
                { "servicebuslite.operation", _name },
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

    internal sealed record OperationLog(
        [property: JsonPropertyName("timestamp")] string Timestamp,
        [property: JsonPropertyName("event")] string Event,
        [property: JsonPropertyName("operation")] string Operation,
        [property: JsonPropertyName("target")] string Target,
        [property: JsonPropertyName("outcome")] string Outcome,
        [property: JsonPropertyName("duration_ms")] double DurationMs,
        [property: JsonPropertyName("trace_id")] string TraceId,
        [property: JsonPropertyName("span_id")] string SpanId,
        [property: JsonPropertyName("fault_injected"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        bool? FaultInjected,
        [property: JsonPropertyName("fault_type"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        string? FaultType,
        [property: JsonPropertyName("fault_rule_id"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        string? FaultRuleId,
        [property: JsonPropertyName("fault_operation"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        string? FaultOperation,
        [property: JsonPropertyName("fault_entity"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        string? FaultEntity);
}

[JsonSourceGenerationOptions(DefaultIgnoreCondition = JsonIgnoreCondition.Never)]
[JsonSerializable(typeof(Telemetry.OperationLog), TypeInfoPropertyName = "OperationLog")]
internal sealed partial class TelemetryJsonContext : JsonSerializerContext;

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
