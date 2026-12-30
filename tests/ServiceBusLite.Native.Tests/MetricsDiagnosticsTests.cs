using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Diagnostics;
using ServiceBusLite.Diagnostics;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Diagnostics;
using ServiceBusLite.Native.Transport;
using Xunit;

namespace ServiceBusLite.Native.Tests;

[Collection("native-telemetry")]
public sealed class MetricsDiagnosticsTests
{
    [Fact]
    public void Local_metrics_gate_on_readiness_and_sample_committed_rates()
    {
        var clock = new MetricsClock();
        var history = new DiagnosticHistory(timeProvider: clock);
        using var queue = new MessageQueue("orders", new QueueOptions(), clock) { History = history };
        var registry = new NativeEntityRegistry();
        registry.Register("orders", queue);
        bool ready = false;
        using var diagnostics = new NativeDiagnostics(
            registry,
            () => new NativeListenerSnapshot([], [], []),
            history: history,
            isReady: () => ready,
            timeProvider: clock);

        ManagementException unavailable = Assert.Throws<ManagementException>(() => diagnostics.GetMetrics());
        Assert.Equal(ManagementError.Unavailable, unavailable.Error);
        Assert.Throws<ManagementException>(() => diagnostics.GetMetrics(60));

        ready = true;
        LocalMetricSnapshot first = diagnostics.GetMetrics();
        LocalMetricSample baseline = Assert.Single(first.Samples);
        Assert.Null(baseline.PerSecond.Sent);
        Assert.Equal(0, baseline.Gauges.Active);
        Assert.Equal(0, baseline.Gauges.MainDepth);
        Assert.Equal(0, baseline.Gauges.Connections);
        Assert.Equal(0, baseline.Gauges.Links);

        for (int index = 0; index < 3; index++)
        {
            queue.Enqueue(new Message { Payload = [1, 2, 3] });
        }
        clock.Advance(5);
        LocalMetricSnapshot second = diagnostics.GetMetrics();
        Assert.Equal(2, second.Samples.Count);
        LocalMetricSample latest = second.Samples[^1];
        Assert.Equal(0.6, latest.PerSecond.Sent);
        Assert.Equal(0, latest.PerSecond.Delivered);
        Assert.Equal(3, latest.Gauges.Active);
        Assert.Equal(3, latest.Gauges.MainDepth);
        Assert.True(latest.Gauges.WorkingSetBytes > 0);
        LocalMetricSample entity = Assert.Single(latest.Entities!).Value;
        Assert.Equal(0.6, entity.PerSecond.Sent);
        Assert.Equal(3, entity.Gauges.Active);
        Assert.Equal(0, entity.Gauges.Links);

        Assert.Throws<ArgumentOutOfRangeException>(() => diagnostics.GetMetrics(2));
        diagnostics.Dispose();
        Assert.Throws<ObjectDisposedException>(() => diagnostics.GetMetrics());
        Assert.Throws<ObjectDisposedException>(() => diagnostics.GetActivityStatus());
    }

    [Fact]
    public void Prometheus_metrics_are_lazy_and_opt_in_then_detach_on_dispose()
    {
        var history = new DiagnosticHistory();
        using var queue = new MessageQueue("orders") { History = history };
        var registry = new NativeEntityRegistry();
        registry.Register("orders", queue);
        var diagnostics = new NativeDiagnostics(
            registry, () => new NativeListenerSnapshot([], [], []), history: history);
        try
        {
            Assert.False(NativeTelemetry.MetricsEnabled);
            Assert.NotEmpty(diagnostics.GetMetrics().Samples);
            Assert.False(NativeTelemetry.MetricsEnabled);

            NativePrometheusMetrics prometheus = diagnostics.Prometheus;
            Assert.True(NativeTelemetry.MetricsEnabled);
            string rendered = prometheus.Render();
            Assert.Contains("# TYPE servicebuslite_operations_total counter\n", rendered);
        }
        finally
        {
            diagnostics.Dispose();
        }
        Assert.False(NativeTelemetry.MetricsEnabled);
        Assert.Throws<ObjectDisposedException>(() => _ = diagnostics.Prometheus);
    }

    [Fact]
    public void Scoped_and_incremental_metrics_queries_filter_samples_and_entities_on_sampler()
    {
        var clock = new MetricsClock();
        var history = new DiagnosticHistory(timeProvider: clock);
        using var queueA = new MessageQueue("alpha", new QueueOptions(), clock) { History = history };
        using var queueB = new MessageQueue("beta", new QueueOptions(), clock) { History = history };
        var registry = new NativeEntityRegistry();
        registry.Register("alpha", queueA);
        registry.Register("beta", queueB);
        using var diagnostics = new NativeDiagnostics(
            registry,
            () => new NativeListenerSnapshot([], [], []),
            history: history,
            isReady: () => true,
            timeProvider: clock);

        queueA.Enqueue(new Message { Payload = [1] });
        queueB.Enqueue(new Message { Payload = [2] });
        queueB.Enqueue(new Message { Payload = [3] });

        LocalMetricSnapshot nsFirst = diagnostics.GetMetrics(new LocalMetricsQuery(60, ScopeFiltered: true));
        Assert.Equal(history.BrokerInstanceId, nsFirst.BrokerInstanceId);
        Assert.Equal(2, nsFirst.AvailableEntities?.Count);
        LocalMetricSample firstSample = Assert.Single(nsFirst.Samples);
        Assert.Null(firstSample.Entities);
        Assert.Equal(3, firstSample.Gauges.Active);

        EntityId betaId = nsFirst.AvailableEntities!.Single(id => id.Name == "beta");
        LocalMetricSnapshot entityFirst = diagnostics.GetMetrics(new LocalMetricsQuery(60, betaId, ScopeFiltered: true));
        LocalMetricSample entitySample = Assert.Single(entityFirst.Samples);
        Assert.Equal(betaId, Assert.Single(entitySample.Entities!).Key);
        Assert.Equal(2, entitySample.Entities![betaId].Gauges.Active);

        // No new sample yet -> empty delta with AvailableEntities intact.
        LocalMetricSnapshot emptyDelta = diagnostics.GetMetrics(
            new LocalMetricsQuery(60, betaId, ScopeFiltered: true, SinceUtc: entitySample.SampledAt));
        Assert.Empty(emptyDelta.Samples);
        Assert.Equal(2, emptyDelta.AvailableEntities?.Count);
        Assert.Equal(history.BrokerInstanceId, emptyDelta.BrokerInstanceId);

        // Advance clock by 5s -> exactly one new sample returned.
        queueB.Enqueue(new Message { Payload = [4] });
        clock.Advance(5);
        LocalMetricSnapshot nextDelta = diagnostics.GetMetrics(
            new LocalMetricsQuery(60, betaId, ScopeFiltered: true, SinceUtc: entitySample.SampledAt));
        LocalMetricSample added = Assert.Single(nextDelta.Samples);
        Assert.True(added.SampledAt > entitySample.SampledAt);
        Assert.Equal(3, added.Entities![betaId].Gauges.Active);
    }
}
