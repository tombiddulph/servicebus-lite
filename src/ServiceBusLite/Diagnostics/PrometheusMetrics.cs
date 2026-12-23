
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Globalization;
using System.Text;

namespace ServiceBusLite.Diagnostics;
/// <summary>
/// Read-only Prometheus text exposition for one broker. It observes the existing ServiceBusLite
/// meter and activity source, and reads namespace aggregates without entity labels.
/// </summary>
internal sealed class PrometheusMetrics : IDisposable
{
    internal const string ContentType = "text/plain; version=0.0.4; charset=utf-8";
    private static readonly double[] LatencyBuckets =
        [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10];

    private readonly object _gate = new();
    private readonly Dictionary<(string Operation, string Outcome), long> _operations = [];
    private readonly Dictionary<(string Operation, string Outcome), Histogram> _latencies = [];
    private readonly MeterListener _meterListener;
    private readonly ActivityListener _activityListener;
    private readonly Func<LocalMetricInput>? _read;
    private bool _disposed;

    internal PrometheusMetrics(AmqpHost? host = null)
    {
        if (host is not null)
        {
            var source = new AmqpHost.MetricSource(host);
            _read = source.Read;
        }

        _meterListener = new MeterListener
        {
            InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Meter == Telemetry.Meter && instrument.Name == "servicebuslite.operations")
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            }
        };
        _meterListener.SetMeasurementEventCallback<long>((_, measurement, tags, _) =>
        {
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
            ShouldListenTo = source => source.Name == Telemetry.SourceName,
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

    internal static async Task WriteAsync(HttpContext context, PrometheusMetrics metrics)
    {
        var body = Encoding.UTF8.GetBytes(metrics.Render());
        context.Response.StatusCode = StatusCodes.Status200OK;
        context.Response.ContentType = ContentType;
        context.Response.Headers.CacheControl = "no-store";
        context.Response.ContentLength = body.Length;
        if (!HttpMethods.IsHead(context.Request.Method))
        {
            await context.Response.Body.WriteAsync(body, context.RequestAborted);
        }
    }

    internal string Render()
    {
        List<KeyValuePair<(string Operation, string Outcome), long>> operations;
        List<KeyValuePair<(string Operation, string Outcome), HistogramSnapshot>> latencies;
        lock (_gate)
        {
            operations = [.. _operations
                .OrderBy(pair => pair.Key.Operation, StringComparer.Ordinal)
                .ThenBy(pair => pair.Key.Outcome, StringComparer.Ordinal)];
            latencies = [.. _latencies
                .OrderBy(pair => pair.Key.Operation, StringComparer.Ordinal)
                .ThenBy(pair => pair.Key.Outcome, StringComparer.Ordinal)
                .Select(pair => new KeyValuePair<(string Operation, string Outcome), HistogramSnapshot>(
                    pair.Key, pair.Value.Snapshot()))];
        }
        var input = _read?.Invoke() ?? default;
        var text = new StringBuilder();

        AppendHelp(text, "servicebuslite_operations_total", "counter",
            "ServiceBusLite operations by operation and outcome.");
        foreach (var pair in operations)
        {
            AppendSample(text, "servicebuslite_operations_total",
                Labels(("operation", pair.Key.Operation), ("outcome", pair.Key.Outcome)),
                pair.Value.ToString(CultureInfo.InvariantCulture));
        }

        AppendHelp(text, "servicebuslite_operation_duration_seconds", "histogram",
            "Duration of ServiceBusLite operations in seconds.");
        foreach (var pair in latencies)
        {
            var (operation, outcome) = pair.Key;
            var snapshot = pair.Value;
            for (var i = 0; i < LatencyBuckets.Length; i++)
            {
                AppendSample(text, "servicebuslite_operation_duration_seconds_bucket",
                    Labels(("operation", operation), ("outcome", outcome),
                        ("le", LatencyBuckets[i].ToString("G", CultureInfo.InvariantCulture))),
                    snapshot.Buckets[i].ToString(CultureInfo.InvariantCulture));
            }
            AppendSample(text, "servicebuslite_operation_duration_seconds_bucket",
                Labels(("operation", operation), ("outcome", outcome), ("le", "+Inf")),
                snapshot.Buckets[^1].ToString(CultureInfo.InvariantCulture));
            AppendSample(text, "servicebuslite_operation_duration_seconds_sum",
                Labels(("operation", operation), ("outcome", outcome)),
                FormatDouble(snapshot.Sum));
            AppendSample(text, "servicebuslite_operation_duration_seconds_count",
                Labels(("operation", operation), ("outcome", outcome)),
                snapshot.Count.ToString(CultureInfo.InvariantCulture));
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
            "Current attached AMQP data links.", input.Gauges.Links);
        AppendNumberMetric(text, "servicebuslite_process_working_set_bytes", "gauge",
            "Resident process memory in bytes.", input.Gauges.WorkingSetBytes);
        AppendNumberMetric(text, "servicebuslite_sqlite_bytes", "gauge",
            "SQLite main file length in bytes.", input.Gauges.SqliteBytes);
        return text.ToString();
    }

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

    private static void AppendHelp(StringBuilder text, string name, string type, string help) =>
        text.Append("# HELP ").Append(name).Append(' ').Append(help).Append('\n')
            .Append("# TYPE ").Append(name).Append(' ').Append(type).Append('\n');

    private static void AppendNumberMetric(StringBuilder text, string name, string type, string help, long? value)
    {
        AppendHelp(text, name, type, help);
        if (value is { } number)
        {
            AppendSample(text, name, "", number.ToString(CultureInfo.InvariantCulture));
        }
    }

    private static void AppendSample(StringBuilder text, string name, string labels, string value) =>
        text.Append(name).Append(labels).Append(' ').Append(value).Append('\n');

    private static string Labels(params (string Name, string Value)[] labels)
    {
        var text = new StringBuilder("{");
        for (var i = 0; i < labels.Length; i++)
        {
            if (i > 0)
            {
                text.Append(',');
            }

            text.Append(labels[i].Name).Append("=\"").Append(EscapeLabel(labels[i].Value)).Append('"');
        }
        return text.Append('}').ToString();
    }

    private static string EscapeLabel(string value) =>
        value.Replace("\\", "\\\\", StringComparison.Ordinal)
            .Replace("\"", "\\\"", StringComparison.Ordinal)
            .Replace("\n", "\\n", StringComparison.Ordinal);

    private static string FormatDouble(double value) => value.ToString("R", CultureInfo.InvariantCulture);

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
