using System.Diagnostics.Metrics;
using ServiceBusLite.Management;

namespace ServiceBusLite.Diagnostics;

// Cumulative committed message counts. Missing sources must stay null, including at startup.
internal readonly record struct MessageTotals(
    long? Sent = null, long? RoutedCopies = null, long? Delivered = null, long? Completed = null,
    long? Abandoned = null, long? Expired = null, long? DeadLettered = null);

internal readonly record struct LocalMetricInput(MessageTotals Totals, MetricGauges Gauges,
    Dictionary<EntityId, LocalMetricInput>? Entities = null, bool EntitiesTruncated = false, bool Gap = false);

/// <summary>One on-demand series per host, shared by all local observers.</summary>
internal sealed class LocalMetricSampler(Func<LocalMetricInput> read, TimeProvider? timeProvider = null,
    bool listenForOperations = true) : IDisposable
{
    private const int IntervalSeconds = 5;
    private const int Capacity = 3600 / IntervalSeconds;
    private static readonly TimeSpan Interval = TimeSpan.FromSeconds(IntervalSeconds);
    private readonly TimeProvider _clock = timeProvider ?? TimeProvider.System;
    private readonly Lock _gate = new();
    private readonly Queue<(long Timestamp, LocalMetricSample Sample)> _history = new(Capacity);
    private readonly Dictionary<int, IReadOnlyList<LocalMetricSample>> _windows = [];
    private readonly MeterListener? _listener = listenForOperations ? new() : null;
    private long _published, _received, _settled;
    private (long Published, long Received, long Settled) _previousOperations;
    private LocalMetricInput _previous;
    private long _last;
    private bool _disposed;

    internal LocalMetricSnapshot Snapshot(int windowMinutes = 1)
    {
        if (windowMinutes is not (1 or 5 or 15 or 60))
        {
            throw new ArgumentOutOfRangeException(nameof(windowMinutes));
        }

        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_history.Count == 0 || _clock.GetElapsedTime(_last) >= Interval)
            {
                Sample();
            }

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
        if (_history.Count == 0 && _listener is not null)
        {
            Listen(_listener);
        }

        var now = _clock.GetTimestamp();
        var sampledAt = _clock.GetUtcNow();
        var elapsed = _history.Count == 0 ? TimeSpan.Zero : _clock.GetElapsedTime(_last, now);
        var published = Interlocked.Read(ref _published);
        var received = Interlocked.Read(ref _received);
        var settled = Interlocked.Read(ref _settled);

        // Don't spread counts across missing intervals, resets or unavailable observations.
        double? Rate(long? current, long? previous) =>
            elapsed > TimeSpan.Zero && elapsed < Interval * 2 && previous is >= 0 && current >= previous
                ? (current - previous) / elapsed.TotalSeconds : null;

        MetricRates Rates(MessageTotals totals, MessageTotals previous, bool operations = false) => new(
            Rate(totals.Sent, previous.Sent),
            Rate(totals.RoutedCopies, previous.RoutedCopies),
            Rate(totals.Delivered, previous.Delivered),
            Rate(totals.Completed, previous.Completed),
            Rate(totals.Abandoned, previous.Abandoned),
            Rate(totals.Expired, previous.Expired),
            Rate(totals.DeadLettered, previous.DeadLettered),
            operations ? Rate(published, _previousOperations.Published) : null,
            operations ? Rate(received, _previousOperations.Received) : null,
            operations ? Rate(settled, _previousOperations.Settled) : null);

        var prior = input.Gap ? default : _previous;
        var rates = Rates(input.Totals, prior.Totals, _listener is not null);
        var entities = input.Entities?.ToDictionary(pair => pair.Key, pair =>
            new LocalMetricSample(sampledAt, Rates(pair.Value.Totals,
                prior.Entities?.GetValueOrDefault(pair.Key).Totals ?? default), pair.Value.Gauges));

        while (_history.TryPeek(out var oldest) &&
               (_history.Count >= Capacity || _clock.GetElapsedTime(oldest.Timestamp, now) >= TimeSpan.FromHours(1)))
        {
            _history.Dequeue();
        }

        _history.Enqueue((now, new(sampledAt, rates, input.Gauges, entities?.AsReadOnly(), input.EntitiesTruncated)));
        _windows.Clear();
        _previous = input;
        _previousOperations = (published, received, settled);
        _last = now;
    }

    private void Listen(MeterListener listener)
    {
        var meter = Telemetry.Meter;
        listener.InstrumentPublished = (instrument, listener) =>
        {
            if (instrument.Meter == meter && instrument.Name == "servicebuslite.operations")
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((_, count, tags, _) =>
        {
            string? operation = null;
            var success = false;
            foreach (var tag in tags)
            {
                if (tag.Key == "servicebuslite.operation")
                {
                    operation = tag.Value as string;
                }

                if (tag.Key == "servicebuslite.outcome")
                {
                    success = tag.Value is "success";
                }
            }
            if (!success)
            {
                return;
            }

            switch (operation)
            {
                case "publish": Interlocked.Add(ref _published, count); break;
                case "receive": Interlocked.Add(ref _received, count); break;
                case "settlement": Interlocked.Add(ref _settled, count); break;
            }
        });
        listener.Start();
    }

    public void Dispose()
    {
        lock (_gate)
        {
            _disposed = true;
            _listener?.Dispose();
            _previous = default;
            _history.Clear();
            _windows.Clear();
        }
    }
}
