using System.Diagnostics.Metrics;

namespace ServiceBusLite.Diagnostics;

// Cumulative committed message counts. Missing sources must stay null, including at startup.
internal readonly record struct MessageTotals(
    long? Sent = null, long? RoutedCopies = null, long? Delivered = null, long? Completed = null,
    long? Abandoned = null, long? Expired = null, long? DeadLettered = null);

internal readonly record struct MetricGauges(
    long? Active = null, long? Locked = null, long? Deferred = null, long? Scheduled = null,
    long? DeadLetterDepth = null, long? Connections = null, long? Links = null);

internal readonly record struct LocalMetricInput(MessageTotals Totals, MetricGauges Gauges);

internal sealed record MetricRates(
    double? Sent, double? RoutedCopies, double? Delivered, double? Completed, double? Abandoned,
    double? Expired, double? DeadLettered,
    double? SuccessfulPublishOperations, double? SuccessfulReceiveOperations, double? SuccessfulSettlementOperations);

internal sealed record LocalMetricSample(DateTimeOffset SampledAt, MetricRates PerSecond, MetricGauges Gauges);

internal sealed record LocalMetricSnapshot(
    int WindowMinutes, double SampleAgeSeconds, IReadOnlyList<LocalMetricSample> Samples);

/// <summary>One on-demand series per host, shared by all local observers.</summary>
internal sealed class LocalMetricSampler(Func<LocalMetricInput> read, TimeProvider? timeProvider = null) : IDisposable
{
    private const int IntervalSeconds = 5;
    private const int Capacity = 3600 / IntervalSeconds;
    private static readonly TimeSpan Interval = TimeSpan.FromSeconds(IntervalSeconds);
    private readonly TimeProvider _clock = timeProvider ?? TimeProvider.System;
    private readonly Queue<(long Timestamp, LocalMetricSample Sample)> _history = new(Capacity);
    private readonly Dictionary<int, IReadOnlyList<LocalMetricSample>> _windows = [];
    private readonly MeterListener _listener = new();
    private long _published, _received, _settled;
    private (long Published, long Received, long Settled) _previousOperations;
    private MessageTotals _previous;
    private long _last;
    private bool _disposed;

    internal LocalMetricSnapshot Snapshot(int windowMinutes = 1)
    {
        if (windowMinutes is not (1 or 5 or 15 or 60))
            throw new ArgumentOutOfRangeException(nameof(windowMinutes));

        lock (_history)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_history.Count == 0 || _clock.GetElapsedTime(_last) >= Interval)
                Sample();

            if (!_windows.TryGetValue(windowMinutes, out var samples))
            {
                var window = TimeSpan.FromMinutes(windowMinutes);
                samples = Array.AsReadOnly(_history
                    .Where(item => _clock.GetElapsedTime(item.Timestamp, _last) < window)
                    .Select(item => item.Sample).ToArray());
                _windows.Add(windowMinutes, samples);
            }
            return new(windowMinutes, _clock.GetElapsedTime(_last).TotalSeconds, samples);
        }
    }

    private void Sample()
    {
        var input = read();
        if (_history.Count == 0)
            Listen();
        var now = _clock.GetTimestamp();
        var sampledAt = _clock.GetUtcNow();
        var elapsed = _history.Count == 0 ? TimeSpan.Zero : _clock.GetElapsedTime(_last, now);
        var published = Interlocked.Read(ref _published);
        var received = Interlocked.Read(ref _received);
        var settled = Interlocked.Read(ref _settled);
        var totals = input.Totals;

        // Don't spread counts across missing intervals, resets or unavailable observations.
        double? Rate(long? current, long? previous) =>
            elapsed > TimeSpan.Zero && elapsed < Interval * 2 && previous is >= 0 && current >= previous
                ? (current - previous) / elapsed.TotalSeconds : null;

        var rates = new MetricRates(
            Rate(totals.Sent, _previous.Sent),
            Rate(totals.RoutedCopies, _previous.RoutedCopies),
            Rate(totals.Delivered, _previous.Delivered),
            Rate(totals.Completed, _previous.Completed),
            Rate(totals.Abandoned, _previous.Abandoned),
            Rate(totals.Expired, _previous.Expired),
            Rate(totals.DeadLettered, _previous.DeadLettered),
            Rate(published, _previousOperations.Published),
            Rate(received, _previousOperations.Received),
            Rate(settled, _previousOperations.Settled));

        while (_history.TryPeek(out var oldest) &&
               (_history.Count >= Capacity || _clock.GetElapsedTime(oldest.Timestamp, now) >= TimeSpan.FromHours(1)))
            _history.Dequeue();
        _history.Enqueue((now, new(sampledAt, rates, input.Gauges)));
        _windows.Clear();
        _previous = totals;
        _previousOperations = (published, received, settled);
        _last = now;
    }

    private void Listen()
    {
        var meter = Telemetry.Meter;
        _listener.InstrumentPublished = (instrument, listener) =>
        {
            if (instrument.Meter == meter && instrument.Name == "servicebuslite.operations")
                listener.EnableMeasurementEvents(instrument);
        };
        _listener.SetMeasurementEventCallback<long>((_, count, tags, _) =>
        {
            string? operation = null;
            var success = false;
            foreach (var tag in tags)
            {
                if (tag.Key == "servicebuslite.operation")
                    operation = tag.Value as string;
                if (tag.Key == "servicebuslite.outcome")
                    success = tag.Value is "success";
            }
            if (!success)
                return;
            switch (operation)
            {
                case "publish": Interlocked.Add(ref _published, count); break;
                case "receive": Interlocked.Add(ref _received, count); break;
                case "settlement": Interlocked.Add(ref _settled, count); break;
            }
        });
        _listener.Start();
    }

    public void Dispose()
    {
        lock (_history)
        {
            _disposed = true;
            _listener.Dispose();
            _history.Clear();
            _windows.Clear();
        }
    }
}
