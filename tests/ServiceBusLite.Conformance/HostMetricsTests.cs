using System.Net;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Diagnostics;
using ServiceBusLite.Diagnostics;
using ServiceBusLite.Management;
using Xunit;

namespace ServiceBusLite.Conformance;

[Collection("telemetry")]
public sealed class HostMetricsTests
{
    [Fact]
    public async Task Committed_batch_copies_delivery_and_depth_are_scoped_to_the_host()
    {
        var port = FreePort();
        using var host = new AmqpHost(port);
        var config = await File.ReadAllTextAsync(Path.Combine(AppContext.BaseDirectory, "Config.json"));
        host.AddTopic(Assert.Single(ConfigJsonParser.Parse(config).Topics));
        var metrics = (IMetricReader)host.CreateManagementReader();
        Assert.Throws<ManagementException>(() => metrics.GetMetrics());
        host.Start();
        var first = Assert.Single(metrics.GetMetrics().Samples);
        Assert.Same(first, Assert.Single(((IMetricReader)host.CreateManagementReader()).GetMetrics(60).Samples));
        Assert.Equal(0, first.Gauges.Connections);
        Assert.Equal(0, first.Gauges.Links);
        Assert.Null(first.Gauges.SqliteBytes);
        Assert.Null(first.PerSecond.Sent);
        Assert.False(Telemetry.MetricsEnabled);

        var clock = new Clock();
        using var sampler = new LocalMetricSampler(host.DiagnosticsSource.MetricSource.Read, clock, listenForOperations: false);
        sampler.Snapshot();
        await using var client = new ServiceBusClient(
            $"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusClientOptions { RetryOptions = { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) } });
        await using var sender = client.CreateSender("events");
        await sender.SendMessagesAsync(Enumerable.Range(0, 3).Select(_ =>
            new ServiceBusMessage("private-value") { ApplicationProperties = { ["region"] = "west" } }));
        await using var receiver = client.CreateReceiver("events", "all");
        await receiver.CompleteMessageAsync(await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5)));
        await receiver.DeadLetterMessageAsync(await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5)), "private-reason");
        var locked = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        clock.Advance();
        var sample = sampler.Snapshot().Samples[^1];
        Assert.Equal(new MetricRates(.6, 1.2, .6, .2, 0, 0, .2, null, null, null), sample.PerSecond);
        Assert.Equal(4, sample.Gauges.MainDepth);
        Assert.Equal(3, sample.Gauges.Active);
        Assert.Equal(1, sample.Gauges.Locked);
        Assert.Equal(1, sample.Gauges.DeadLetterDepth);
        Assert.True(sample.Gauges.Connections > 0);
        Assert.True(sample.Gauges.Links >= 2);
        Assert.True(sample.Gauges.WorkingSetBytes > 0);
        var topic = sample.Entities!.Single(p => p.Key.Kind == EntityKind.Topic).Value;
        Assert.Equal(.6, topic.PerSecond.Sent);
        Assert.Equal(1.2, topic.PerSecond.RoutedCopies);
        var all = sample.Entities!.Single(p => p.Key.Name == "all").Value;
        Assert.Equal(.6, all.PerSecond.RoutedCopies);
        Assert.Equal(.2, all.PerSecond.DeadLettered);
        Assert.Equal(1, all.Gauges.Links);
        Assert.Equal(1, all.Gauges.Locked);

        await receiver.AbandonMessageAsync(locked);
        clock.Advance();
        sample = sampler.Snapshot().Samples[^1];
        Assert.Equal(.2, sample.PerSecond.Abandoned);
        Assert.Equal(0, sample.Gauges.Locked);
        Assert.Equal(4, sample.Gauges.Active);
        Assert.False(Telemetry.MetricsEnabled);
    }

    [Fact]
    public async Task Large_queues_keep_constant_time_depth_and_truncated_namespaces_hide_partial_totals()
    {
        using var host = new AmqpHost(FreePort());
        host.Start();
        var reader = host.CreateManagementReader();
        var queue = Assert.Single((await reader.ListEntitiesAsync(new(EntityKind.Queue), default)).Items).Id;
        var sender = (IMessageSender)reader;
        for (int i = 0; i < 4097; i++)
        {
            await sender.SendAsync(new(queue, default), default);
        }

        var source = host.DiagnosticsSource.MetricSource;
        var sample = source.Read();
        Assert.Equal(4097, sample.Gauges.MainDepth);
        Assert.Equal(0, sample.Gauges.DeadLetterDepth);
        // Counts are maintained on every transition, so they stay exact without a scan budget.
        Assert.Equal(4097, sample.Gauges.Active);
        Assert.Equal(4097, sample.Entities![queue].Gauges.Active);

        for (int i = 0; i < 64; i++)
        {
            host.AddTopic(new TopicConfiguration($"events{i}", new(null, null, null), []));
        }

        sample = source.Read();
        Assert.True(sample.EntitiesTruncated);
        Assert.Equal(64, sample.Entities!.Count);
        Assert.Null(sample.Gauges.MainDepth);
        Assert.Equal(4097, sample.Entities[queue].Gauges.MainDepth);
    }

    [Fact]
    public void Cursor_gaps_are_unknown_and_the_next_complete_interval_recovers()
    {
        using var host = new AmqpHost(FreePort());
        host.Start();
        var clock = new Clock();
        using var sampler = new LocalMetricSampler(host.DiagnosticsSource.MetricSource.Read, clock, listenForOperations: false);
        LocalMetricSample Next()
        {
            clock.Advance();
            return sampler.Snapshot().Samples[^1];
        }

        Next();
        var history = host.History;
        for (int i = 0; i < 255; i++)
        {
            history.Record(DiagnosticEventKind.Scheduled, new(), "orders");
        }

        var deferred = new DiagnosticMessage();
        history.Record(DiagnosticEventKind.DeferredRetrieved, deferred, "orders");
        history.Record(DiagnosticEventKind.ReceivedAndDeleted, deferred, "orders");
        var sample = Next();
        Assert.Equal(51, sample.PerSecond.Sent);
        Assert.Equal(.2, sample.PerSecond.Delivered);
        history.Record(DiagnosticEventKind.Published, new(), "orders");
        history.Clear();
        history.Record(DiagnosticEventKind.Published, new(), "orders");
        sample = Next();
        Assert.Null(sample.PerSecond.Sent);
        Assert.Null(Assert.Single(sample.Entities!).Value.PerSecond.Sent);
        Assert.Equal(0, Next().PerSecond.Sent);
        history.Enabled = false;
        Assert.Null(Next().PerSecond.Completed);
        history.Record(DiagnosticEventKind.Completed, new(), "orders");
        history.Enabled = true;
        Assert.Null(Next().PerSecond.Completed);
        history.Record(DiagnosticEventKind.Completed, new(), "orders");
        Assert.Equal(.2, Next().PerSecond.Completed);
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private sealed class Clock : TimeProvider
    {
        private long _seconds;
        public void Advance() => _seconds += 5;
        public override long TimestampFrequency => 1;
        public override long GetTimestamp() => _seconds;
        public override DateTimeOffset GetUtcNow() => DateTimeOffset.UnixEpoch.AddSeconds(_seconds);
    }
}
