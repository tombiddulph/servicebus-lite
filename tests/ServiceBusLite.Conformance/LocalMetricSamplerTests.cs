using OpenTelemetry;
using OpenTelemetry.Metrics;
using ServiceBusLite.Diagnostics;
using Xunit;

namespace ServiceBusLite.Conformance;

[Collection("telemetry")]
public sealed class LocalMetricSamplerTests
{
    [Fact]
    public void Reads_once_per_interval_and_keeps_operations_separate_from_committed_messages()
    {
        var clock = new Clock();
        var reads = 0;
        var input = new LocalMetricInput(new(100, 150, 22, 9, 6, 2, 1), default);
        using var sampler = new LocalMetricSampler(() => { reads++; return input; }, clock);
        Assert.False(Telemetry.MetricsEnabled);
        var first = sampler.Snapshot();
        var baseline = Assert.Single(first.Samples);
        Assert.Null(baseline.PerSecond.Sent);
        Assert.Null(baseline.Gauges.Active);
        Assert.True(Telemetry.MetricsEnabled);
        Assert.False(Telemetry.ActivitySource.HasListeners());

        Succeed("publish");
        Succeed("receive");
        Succeed("settlement");
        Succeed("admin_http");
        using (Telemetry.StartOperation("publish")) { } // unsuccessful
        input = new(new(112, 174, 28, 12, 8, 3, 5), new(0, 2, 3, 4, 5, 6, 7));
        clock.Advance(4);
        var cached = sampler.Snapshot();
        Assert.Same(first.Samples, cached.Samples);
        Assert.Equal(4, cached.SampleAgeSeconds);
        Assert.Same(baseline, Assert.Single(sampler.Snapshot(60).Samples));
        Assert.Equal(1, reads);

        clock.Advance(2);
        var latest = sampler.Snapshot(5).Samples[^1];
        Assert.Equal(clock.GetUtcNow(), latest.SampledAt);
        Assert.Equal(input.Gauges, latest.Gauges);
        Assert.Equal(new MetricRates(2, 4, 1, .5, 2d / 6, 1d / 6, 4d / 6, 1d / 6, 1d / 6, 1d / 6), latest.PerSecond);
        Assert.Equal(2, reads);
        Assert.Single(first.Samples);
    }

    [Fact]
    public void Concurrent_observers_share_one_read_even_with_different_windows()
    {
        var clock = new Clock();
        var reads = 0;
        using var sampler = new LocalMetricSampler(() => { Interlocked.Increment(ref reads); return default; }, clock);
        var samples = new LocalMetricSample[32];
        Parallel.For(0, samples.Length, i =>
            samples[i] = Assert.Single(sampler.Snapshot(i % 2 == 0 ? 1 : 15).Samples));
        Assert.Equal(1, reads);
        Assert.All(samples, sample => Assert.Same(samples[0], sample));
        Succeed("publish");
        clock.Advance(5);
        var rates = sampler.Snapshot().Samples[^1].PerSecond;
        Assert.Equal(.2, rates.SuccessfulPublishOperations);
        Assert.Null(rates.Sent);
        Assert.Null(rates.RoutedCopies);
    }

    [Fact]
    public void Idle_reset_missing_and_missed_intervals_are_distinct()
    {
        var clock = new Clock();
        var totals = new MessageTotals(Sent: 90, Delivered: 4);
        using var sampler = new LocalMetricSampler(() => new(totals, default), clock);
        sampler.Snapshot();
        Succeed("publish");
        Succeed("settlement");
        clock.Advance(5);
        totals = new(Sent: 2, Delivered: 4);
        var rates = sampler.Snapshot().Samples[^1].PerSecond;
        Assert.Null(rates.Sent);
        Assert.Null(rates.Completed);
        Assert.Equal(.2, rates.SuccessfulPublishOperations);
        Assert.Equal(.2, rates.SuccessfulSettlementOperations);
        Assert.Equal(0, rates.Delivered);

        clock.Advance(5);
        totals = new(Sent: 7);
        rates = sampler.Snapshot().Samples[^1].PerSecond;
        Assert.Equal(1, rates.Sent);
        Assert.Null(rates.Delivered);
        Assert.Equal(0, rates.SuccessfulPublishOperations);

        clock.Advance(5);
        totals = new(Sent: 7, Delivered: 20);
        Assert.Null(sampler.Snapshot().Samples[^1].PerSecond.Delivered);
        clock.Advance(10);
        totals = new(Sent: 15);
        Assert.Null(sampler.Snapshot().Samples[^1].PerSecond.Sent);
        clock.Advance(5);
        Assert.Equal(0, sampler.Snapshot().Samples[^1].PerSecond.Sent);
    }

    [Fact]
    public void Limits_windows_and_never_backfills_a_long_gap()
    {
        var clock = new Clock();
        var reads = 0;
        using var sampler = new LocalMetricSampler(() => { reads++; return default; }, clock);
        Assert.Throws<ArgumentOutOfRangeException>(() => sampler.Snapshot(0));
        Assert.Throws<ArgumentOutOfRangeException>(() => sampler.Snapshot(61));
        Assert.Throws<ArgumentOutOfRangeException>(() => sampler.Snapshot(2));
        Assert.Equal(0, reads);
        for (var i = 0; i < 725; i++)
        {
            clock.Advance(5);
            sampler.Snapshot();
        }
        foreach (var minutes in new[] { 1, 5, 15, 60 })
        {
            var samples = sampler.Snapshot(minutes).Samples;
            Assert.Equal(minutes * 12, samples.Count);
            Assert.Equal(clock.GetUtcNow().AddMinutes(-minutes).AddSeconds(5), samples[0].SampledAt);
            Assert.Equal(clock.GetUtcNow(), samples[^1].SampledAt);
        }
        clock.Advance(31_536_000);
        Assert.Null(Assert.Single(sampler.Snapshot(60).Samples).PerSecond.SuccessfulReceiveOperations);
        Assert.Equal(726, reads);
    }

    [Fact]
    public void Disposing_detaches_listener_and_export_only_sees_existing_bounded_tags()
    {
        var clock = new Clock();
        using var sampler = new LocalMetricSampler(() => new(new(Sent: 123456), new(Active: 654321)), clock);
        sampler.Snapshot();
        var metrics = new List<Metric>();
        using (var provider = Sdk.CreateMeterProviderBuilder()
                   .AddMeter(Telemetry.MeterName).AddInMemoryExporter(metrics).Build())
        {
            Succeed("publish");
            clock.Advance(5);
            var rates = sampler.Snapshot().Samples[^1].PerSecond;
            Assert.Equal(.2, rates.SuccessfulPublishOperations);
            Assert.Equal(0, rates.Sent);
            Assert.True(provider.ForceFlush());
            var metric = Assert.Single(metrics);
            Assert.Equal("servicebuslite.operations", metric.Name);
            var tags = new Dictionary<string, object?>();
            foreach (ref readonly var point in metric.GetMetricPoints())
            {
                Assert.Equal(1, point.GetSumLong());
                foreach (var tag in point.Tags)
                {
                    tags.Add(tag.Key, tag.Value);
                }
            }
            Assert.Equal(2, tags.Count);
            Assert.Equal("publish", tags["servicebuslite.operation"]);
            Assert.Equal("success", tags["servicebuslite.outcome"]);
        }
        Assert.True(Telemetry.MetricsEnabled);
        sampler.Dispose();
        Assert.False(Telemetry.MetricsEnabled);
        Assert.Throws<ObjectDisposedException>(() => sampler.Snapshot());
    }

    private static void Succeed(string name)
    {
        using var operation = Telemetry.StartOperation(name);
        Assert.NotNull(operation);
        operation.Succeed();
    }

    private sealed class Clock : TimeProvider
    {
        private long _seconds;
        internal void Advance(int seconds) => _seconds += seconds;
        public override long TimestampFrequency => 1;
        public override long GetTimestamp() => _seconds;
        public override DateTimeOffset GetUtcNow() => DateTimeOffset.UnixEpoch.AddSeconds(_seconds);
    }
}
