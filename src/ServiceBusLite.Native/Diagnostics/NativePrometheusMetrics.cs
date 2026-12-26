using System.Buffers;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Globalization;
using System.Text;
using Microsoft.AspNetCore.Http;
using ServiceBusLite.Diagnostics;

namespace ServiceBusLite.Native.Diagnostics;

/// <summary>
/// Read-only Prometheus text exposition for the native broker. It preserves the
/// managed metric names, labels, escaping and no-store response contract while
/// reading native registry/listener snapshots and bounded operation telemetry.
/// </summary>
internal sealed class NativePrometheusMetrics : IDisposable
{
    internal const string ContentType = "text/plain; version=0.0.4; charset=utf-8";
    private static readonly double[] LatencyBuckets =
        [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10];
    private static readonly string[] LatencyBucketLabels =
        [.. LatencyBuckets.Select(bucket => bucket.ToString("G", CultureInfo.InvariantCulture))];

    private readonly Lock _gate = new();
    private readonly Dictionary<(string Operation, string Outcome), long> _operations = [];
    private readonly Dictionary<(string Operation, string FaultType), long> _faults = [];
    private readonly Dictionary<(string Operation, string Outcome), Histogram> _latencies = [];
    private readonly MeterListener _meterListener;
    private readonly ActivityListener _activityListener;
    private readonly Func<LocalMetricInput> _read;
    private bool _disposed;

    internal NativePrometheusMetrics(Func<LocalMetricInput> read)
    {
        ArgumentNullException.ThrowIfNull(read);
        _read = read;

        _meterListener = new MeterListener
        {
            InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Meter == NativeTelemetry.Meter &&
                    instrument.Name is "servicebuslite.operations" or "servicebuslite.faults.injected")
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            }
        };
        _meterListener.SetMeasurementEventCallback<long>((instrument, measurement, tags, _) =>
        {
            if (instrument.Name == "servicebuslite.faults.injected")
            {
                if (!TryReadFaultTags(tags, out var faultOperation, out var faultType))
                {
                    return;
                }

                lock (_gate)
                {
                    if (_disposed)
                    {
                        return;
                    }

                    var key = (faultOperation, faultType);
                    _faults[key] = _faults.GetValueOrDefault(key) + measurement;
                }

                return;
            }

            if (!TryReadTags(tags, out var operation, out var outcome))
            {
                return;
            }

            lock (_gate)
            {
                if (_disposed)
                {
                    return;
                }

                var key = (operation, outcome);
                _operations[key] = _operations.GetValueOrDefault(key) + measurement;
            }
        });
        _meterListener.Start();

        // The existing operation spans already carry bounded operation/outcome tags and duration.
        _activityListener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == NativeTelemetry.SourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            ActivityStopped = activity =>
            {
                var operation = activity.GetTagItem("servicebuslite.operation") as string;
                var outcome = activity.GetTagItem("servicebuslite.outcome") as string;
                if (!IsKnownOperation(operation) || outcome is not ("success" or "failure"))
                {
                    return;
                }

                var seconds = activity.Duration.TotalSeconds;
                lock (_gate)
                {
                    if (_disposed)
                    {
                        return;
                    }

                    var key = (operation!, outcome);
                    if (!_latencies.TryGetValue(key, out var histogram))
                    {
                        _latencies.Add(key, histogram = new Histogram(LatencyBuckets.Length));
                    }

                    histogram.Record(seconds, LatencyBuckets);
                }
            }
        };
        ActivitySource.AddActivityListener(_activityListener);
    }

    internal NativePrometheusMetrics(NativeMetricSource source)
        : this(source is null ? throw new ArgumentNullException(nameof(source)) : source.Read)
    {
    }

    internal Task WriteResponseAsync(HttpContext context, CancellationToken cancellationToken = default) =>
        WriteAsync(context, this, cancellationToken);

    internal static async Task WriteAsync(HttpContext context, NativePrometheusMetrics metrics,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(metrics);
        var body = new ArrayBufferWriter<byte>(1024);
        metrics.WriteTo(body);
        CancellationToken token = cancellationToken.CanBeCanceled ? cancellationToken : context.RequestAborted;
        context.Response.StatusCode = StatusCodes.Status200OK;
        context.Response.ContentType = ContentType;
        context.Response.Headers.CacheControl = "no-store";
        context.Response.ContentLength = body.WrittenCount;
        if (!HttpMethods.IsHead(context.Request.Method))
        {
            await context.Response.Body.WriteAsync(body.WrittenMemory, token).ConfigureAwait(false);
        }
    }

    internal string Render()
    {
        var buffer = new ArrayBufferWriter<byte>(1024);
        WriteTo(buffer);
        return Encoding.UTF8.GetString(buffer.WrittenSpan);
    }

    internal void WriteTo(IBufferWriter<byte> text)
    {
        List<KeyValuePair<(string Operation, string Outcome), long>> operations;
        List<KeyValuePair<(string Operation, string FaultType), long>> faults;
        List<KeyValuePair<(string Operation, string Outcome), HistogramSnapshot>> latencies;
        lock (_gate)
        {
            operations = [.. _operations
                .OrderBy(pair => pair.Key.Operation, StringComparer.Ordinal)
                .ThenBy(pair => pair.Key.Outcome, StringComparer.Ordinal)];
            faults = [.. _faults
                .OrderBy(pair => pair.Key.Operation, StringComparer.Ordinal)
                .ThenBy(pair => pair.Key.FaultType, StringComparer.Ordinal)];
            latencies = [.. _latencies
                .OrderBy(pair => pair.Key.Operation, StringComparer.Ordinal)
                .ThenBy(pair => pair.Key.Outcome, StringComparer.Ordinal)
                .Select(pair => new KeyValuePair<(string Operation, string Outcome), HistogramSnapshot>(
                    pair.Key, pair.Value.Snapshot()))];
        }
        var input = _read();

        AppendHelp(text, "servicebuslite_operations_total", "counter",
            "ServiceBusLite operations by operation and outcome.");
        foreach (var pair in operations)
        {
            AppendSample(text, "servicebuslite_operations_total", pair.Value,
                ("operation", pair.Key.Operation), ("outcome", pair.Key.Outcome));
        }

        AppendHelp(text, "servicebuslite_faults_injected_total", "counter",
            "Injected faults by operation and fault type.");
        foreach (var pair in faults)
        {
            AppendSample(text, "servicebuslite_faults_injected_total", pair.Value,
                ("operation", pair.Key.Operation), ("fault_type", pair.Key.FaultType));
        }

        AppendHelp(text, "servicebuslite_operation_duration_seconds", "histogram",
            "Duration of ServiceBusLite operations in seconds.");
        foreach (var pair in latencies)
        {
            var (operation, outcome) = pair.Key;
            var snapshot = pair.Value;
            for (var i = 0; i < LatencyBuckets.Length; i++)
            {
                AppendSample(text, "servicebuslite_operation_duration_seconds_bucket", snapshot.Buckets[i],
                    ("operation", operation), ("outcome", outcome), ("le", LatencyBucketLabels[i]));
            }
            AppendSample(text, "servicebuslite_operation_duration_seconds_bucket", snapshot.Buckets[^1],
                ("operation", operation), ("outcome", outcome), ("le", "+Inf"));
            AppendSample(text, "servicebuslite_operation_duration_seconds_sum", snapshot.Sum, "R",
                ("operation", operation), ("outcome", outcome));
            AppendSample(text, "servicebuslite_operation_duration_seconds_count", snapshot.Count,
                ("operation", operation), ("outcome", outcome));
        }

        AppendNumberMetric(text, "servicebuslite_messages_sent_total", "counter",
            "Committed logical messages accepted at ingress.", input.Totals.Sent);
        AppendNumberMetric(text, "servicebuslite_messages_routed_copies_total", "counter",
            "Committed subscription copies created by routing.", input.Totals.RoutedCopies);
        AppendNumberMetric(text, "servicebuslite_messages_delivered_total", "counter",
            "Committed message deliveries, including retries and deferred retrieval.", input.Totals.Delivered);
        AppendNumberMetric(text, "servicebuslite_messages_completed_total", "counter",
            "Committed completions.", input.Totals.Completed);
        AppendNumberMetric(text, "servicebuslite_messages_abandoned_total", "counter",
            "Committed abandonments.", input.Totals.Abandoned);
        AppendNumberMetric(text, "servicebuslite_messages_expired_total", "counter",
            "Committed message expirations.", input.Totals.Expired);
        AppendNumberMetric(text, "servicebuslite_messages_dead_lettered_total", "counter",
            "Committed moves to a dead-letter queue.", input.Totals.DeadLettered);

        AppendNumberMetric(text, "servicebuslite_messages_main_depth", "gauge",
            "Current committed entries in main stores.", input.Gauges.MainDepth);
        AppendNumberMetric(text, "servicebuslite_messages_active", "gauge",
            "Current active main-store messages.", input.Gauges.Active);
        AppendNumberMetric(text, "servicebuslite_messages_locked", "gauge",
            "Current locked main-store messages.", input.Gauges.Locked);
        AppendNumberMetric(text, "servicebuslite_messages_deferred", "gauge",
            "Current deferred main-store messages.", input.Gauges.Deferred);
        AppendNumberMetric(text, "servicebuslite_messages_scheduled", "gauge",
            "Current scheduled main-store messages.", input.Gauges.Scheduled);
        AppendNumberMetric(text, "servicebuslite_dlq_depth", "gauge",
            "Current messages in dead-letter queues across all states.", input.Gauges.DeadLetterDepth);
        AppendNumberMetric(text, "servicebuslite_connections", "gauge",
            "Current open AMQP connections.", input.Gauges.Connections);
        AppendNumberMetric(text, "servicebuslite_links", "gauge",
            "Current AMQP data links.", input.Gauges.Links);
        AppendNumberMetric(text, "servicebuslite_process_working_set_bytes", "gauge",
            "Resident process memory in bytes.", input.Gauges.WorkingSetBytes);
        AppendNumberMetric(text, "servicebuslite_sqlite_bytes", "gauge",
            "SQLite main file length in bytes.", input.Gauges.SqliteBytes);
    }

    private static bool TryReadFaultTags(ReadOnlySpan<KeyValuePair<string, object?>> tags,
        out string operation, out string faultType)
    {
        string? foundOperation = null;
        string? foundFault = null;
        foreach (var tag in tags)
        {
            if (tag.Key == "operation")
            {
                foundOperation = tag.Value as string;
            }
            else if (tag.Key == "fault_type")
            {
                foundFault = tag.Value as string;
            }
        }

        if (IsKnownFaultOperation(foundOperation) && IsKnownFaultType(foundFault))
        {
            operation = foundOperation!;
            faultType = foundFault!;
            return true;
        }

        operation = faultType = "";
        return false;
    }

    private static bool IsKnownFaultOperation(string? operation) =>
        operation is "send" or "receive" or "settle" or "renew_lock" or "management";

    private static bool IsKnownFaultType(string? faultType) =>
        faultType is "server_busy" or "message_lock_lost" or "session_lock_lost" or
            "latency" or "detach_link" or "close_connection";

    private static bool TryReadTags(ReadOnlySpan<KeyValuePair<string, object?>> tags,
        out string operation, out string outcome)
    {
        string? foundOperation = null;
        string? foundOutcome = null;
        foreach (var tag in tags)
        {
            if (tag.Key == "servicebuslite.operation")
            {
                foundOperation = tag.Value as string;
            }
            else if (tag.Key == "servicebuslite.outcome")
            {
                foundOutcome = tag.Value as string;
            }
        }
        if (IsKnownOperation(foundOperation) && foundOutcome is "success" or "failure")
        {
            operation = foundOperation!;
            outcome = foundOutcome;
            return true;
        }
        operation = outcome = "";
        return false;
    }

    private static bool IsKnownOperation(string? operation) =>
        operation is "publish" or "receive" or "settlement" or "admin_http";

    private static void AppendHelp(IBufferWriter<byte> text, string name, string type, string help)
    {
        WriteUtf8(text, "# HELP ");
        WriteUtf8(text, name);
        WriteByte(text, (byte)' ');
        WriteUtf8(text, help);
        WriteByte(text, (byte)'\n');
        WriteUtf8(text, "# TYPE ");
        WriteUtf8(text, name);
        WriteByte(text, (byte)' ');
        WriteUtf8(text, type);
        WriteByte(text, (byte)'\n');
    }

    private static void AppendNumberMetric(IBufferWriter<byte> text, string name, string type, string help, long? value)
    {
        AppendHelp(text, name, type, help);
        if (value is { } number)
        {
            WriteUtf8(text, name);
            WriteByte(text, (byte)' ');
            WriteInt64(text, number);
            WriteByte(text, (byte)'\n');
        }
    }

    private static void AppendSample(IBufferWriter<byte> text, string name, long value,
        params ReadOnlySpan<(string Name, string Value)> labels)
    {
        WriteUtf8(text, name);
        Labels(text, labels);
        WriteByte(text, (byte)' ');
        WriteInt64(text, value);
        WriteByte(text, (byte)'\n');
    }

    private static void AppendSample(IBufferWriter<byte> text, string name, double value, string format,
        params ReadOnlySpan<(string Name, string Value)> labels)
    {
        WriteUtf8(text, name);
        Labels(text, labels);
        WriteByte(text, (byte)' ');
        WriteDouble(text, value, format);
        WriteByte(text, (byte)'\n');
    }

    private static void Labels(IBufferWriter<byte> text, params ReadOnlySpan<(string Name, string Value)> labels)
    {
        WriteByte(text, (byte)'{');
        for (int i = 0; i < labels.Length; i++)
        {
            if (i > 0)
            {
                WriteByte(text, (byte)',');
            }

            WriteUtf8(text, labels[i].Name);
            WriteUtf8(text, "=\"");
            WriteEscapedLabel(text, labels[i].Value);
            WriteByte(text, (byte)'"');
        }
        WriteByte(text, (byte)'}');
    }

    internal static void WriteEscapedLabel(IBufferWriter<byte> text, string value)
    {
        Span<byte> span = text.GetSpan(Encoding.UTF8.GetMaxByteCount(value.Length) * 2);
        int written = 0;
        foreach (Rune rune in value.EnumerateRunes())
        {
            if (rune.Value == '\\')
            {
                span[written++] = (byte)'\\';
                span[written++] = (byte)'\\';
            }
            else if (rune.Value == '"')
            {
                span[written++] = (byte)'\\';
                span[written++] = (byte)'"';
            }
            else if (rune.Value == '\n')
            {
                span[written++] = (byte)'\\';
                span[written++] = (byte)'n';
            }
            else
            {
                written += rune.EncodeToUtf8(span[written..]);
            }
        }
        text.Advance(written);
    }

    private static void WriteUtf8(IBufferWriter<byte> text, string value)
    {
        if (value.Length == 0)
        {
            return;
        }

        Span<byte> span = text.GetSpan(Encoding.UTF8.GetMaxByteCount(value.Length));
        int written = Encoding.UTF8.GetBytes(value.AsSpan(), span);
        text.Advance(written);
    }

    private static void WriteByte(IBufferWriter<byte> text, byte value)
    {
        Span<byte> span = text.GetSpan(1);
        span[0] = value;
        text.Advance(1);
    }

    private static void WriteInt64(IBufferWriter<byte> text, long value)
    {
        Span<byte> span = text.GetSpan(20);
        if (!value.TryFormat(span, out int written, default, CultureInfo.InvariantCulture))
        {
            throw new InvalidOperationException("Could not format metric value.");
        }

        text.Advance(written);
    }

    private static void WriteDouble(IBufferWriter<byte> text, double value, string format)
    {
        Span<byte> span = text.GetSpan(64);
        if (!value.TryFormat(span, out int written, format, CultureInfo.InvariantCulture))
        {
            throw new InvalidOperationException("Could not format metric value.");
        }

        text.Advance(written);
    }

    public void Dispose()
    {
        lock (_gate)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            _operations.Clear();
            _faults.Clear();
            _latencies.Clear();
        }
        _meterListener.Dispose();
        _activityListener.Dispose();
    }

    private sealed class Histogram(int bucketCount)
    {
        private readonly long[] _buckets = new long[bucketCount + 1];
        private double _sum;
        private long _count;

        internal void Record(double value, double[] bounds)
        {
            _count++;
            _sum += value;
            var index = 0;
            while (index < bounds.Length && value > bounds[index])
            {
                index++;
            }

            for (var i = index; i <= bounds.Length; i++)
            {
                _buckets[i]++;
            }
        }

        internal HistogramSnapshot Snapshot() => new((long[])_buckets.Clone(), _sum, _count);
    }

    private sealed record HistogramSnapshot(long[] Buckets, double Sum, long Count);
}
