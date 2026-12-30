using ServiceBusLite.Diagnostics;
using ServiceBusLite.Fixtures;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;
using Xunit;

namespace ServiceBusLite.Management.Tests;

public sealed class ScopedMetricsAndBatchCountsChannelTests
{
    private static string NewInstance() => $"sc-{Guid.NewGuid():N}"[..16];

    [Fact]
    public async Task Scoped_and_incremental_metrics_avoid_frame_limit_crash_at_64_entities_and_720_samples()
    {
        var brokerInstanceId = Guid.NewGuid();
        var entities = Enumerable.Range(0, 64)
            .Select(i => new EntityId(EntityKind.Queue, $"orders-processing-queue-{i:D3}", Guid.NewGuid()))
            .ToArray();
        var baseTime = new DateTimeOffset(2026, 7, 1, 12, 0, 0, TimeSpan.Zero);
        var metricSource = new LargeMetricReader(brokerInstanceId, entities, baseTime, initialSamples: 720);
        var instance = NewInstance();

        await using var server = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = instance,
            Reader = new LocalTestServices(),
            MetricReader = metricSource
        });
        await using var client = await LocalManagementClient.ConnectAsync(
            new LocalManagementClientOptions { Instance = instance });

        // Unfiltered 60m snapshot with 64 entities x 720 samples exceeds the 12 MiB default frame cap.
        var tooLarge = await Assert.ThrowsAsync<LocalChannelException>(() => client.GetMetricsAsync(60, default));
        Assert.Equal(LocalChannelError.FrameTooLarge, tooLarge.Error);
        Assert.True(client.IsConnected);

        // Namespace-scoped 60m snapshot succeeds and returns all 64 AvailableEntities without per-sample entity maps.
        var nsSnapshot = await client.GetMetricsAsync(
            new LocalMetricsQuery(WindowMinutes: 60, EntityScope: null, ScopeFiltered: true), default);
        Assert.Equal(60, nsSnapshot.WindowMinutes);
        Assert.Equal(720, nsSnapshot.Samples.Count);
        Assert.All(nsSnapshot.Samples, sample => Assert.Null(sample.Entities));
        Assert.Equal(64, nsSnapshot.AvailableEntities?.Count);
        Assert.Equal(brokerInstanceId, nsSnapshot.BrokerInstanceId);

        // Entity-scoped 60m snapshot succeeds and returns only the selected entity per sample.
        var selected = entities[17];
        var entitySnapshot = await client.GetMetricsAsync(
            new LocalMetricsQuery(WindowMinutes: 60, EntityScope: selected, ScopeFiltered: true), default);
        Assert.Equal(720, entitySnapshot.Samples.Count);
        Assert.Equal(64, entitySnapshot.AvailableEntities?.Count);
        Assert.All(entitySnapshot.Samples, sample =>
        {
            var entry = Assert.Single(sample.Entities!);
            Assert.Equal(selected, entry.Key);
            Assert.Equal(17, entry.Value.Gauges.Active);
        });

        // Incremental poll with no new sample returns empty Samples while preserving AvailableEntities & BrokerInstanceId.
        var lastUtc = entitySnapshot.Samples[^1].SampledAt;
        var emptyDelta = await client.GetMetricsAsync(
            new LocalMetricsQuery(WindowMinutes: 60, EntityScope: selected, ScopeFiltered: true, SinceUtc: lastUtc), default);
        Assert.Empty(emptyDelta.Samples);
        Assert.Equal(64, emptyDelta.AvailableEntities?.Count);
        Assert.Equal(brokerInstanceId, emptyDelta.BrokerInstanceId);

        // Advance one sample and verify incremental poll returns only the single new sample.
        metricSource.AddSample();
        var oneDelta = await client.GetMetricsAsync(
            new LocalMetricsQuery(WindowMinutes: 60, EntityScope: selected, ScopeFiltered: true, SinceUtc: lastUtc), default);
        var single = Assert.Single(oneDelta.Samples);
        Assert.True(single.SampledAt > lastUtc);
        Assert.Equal(selected, Assert.Single(single.Entities!).Key);

        // Validation rejects EntityScope when ScopeFiltered is false.
        var invalid = await Assert.ThrowsAsync<ManagementException>(() => client.GetMetricsAsync(
            new LocalMetricsQuery(WindowMinutes: 60, EntityScope: selected, ScopeFiltered: false), default));
        Assert.Equal(ManagementError.InvalidRequest, invalid.Error);
    }

    [Fact]
    public async Task ListEntitiesAsync_forwards_IncludeCounts_and_returns_inline_counts_over_ipc()
    {
        var instance = NewInstance();
        var reader = new InlineCountsReader();
        await using var server = await LocalManagementServer.StartAsync(new LocalManagementServerOptions
        {
            Enabled = true,
            Instance = instance,
            Reader = reader
        });
        await using var client = await LocalManagementClient.ConnectAsync(
            new LocalManagementClientOptions { Instance = instance });

        var withoutCounts = await client.ListEntitiesAsync(new EntityQuery(EntityKind.Queue), default);
        Assert.False(reader.LastQuery?.IncludeCounts);
        Assert.Null(Assert.Single(withoutCounts.Items).Counts);

        var withCounts = await client.ListEntitiesAsync(
            new EntityQuery(EntityKind.Queue, IncludeCounts: true), default);
        Assert.True(reader.LastQuery?.IncludeCounts);
        var counts = Assert.Single(withCounts.Items).Counts;
        Assert.NotNull(counts);
        Assert.Equal(5, counts.Active);
        Assert.Equal(2, counts.DeadLetter);
        Assert.Equal(1, counts.AttachedReceivers);
    }

    private sealed class LargeMetricReader : IMetricReader
    {
        private readonly Guid _brokerInstanceId;
        private readonly EntityId[] _entities;
        private readonly List<LocalMetricSample> _samples = [];
        private DateTimeOffset _nextTime;

        public LargeMetricReader(Guid brokerInstanceId, EntityId[] entities, DateTimeOffset startTime, int initialSamples)
        {
            _brokerInstanceId = brokerInstanceId;
            _entities = entities;
            _nextTime = startTime;
            for (int i = 0; i < initialSamples; i++)
            {
                AddSample();
            }
        }

        public void AddSample()
        {
            var sampledAt = _nextTime;
            _nextTime = _nextTime.AddSeconds(5);
            var perEntity = new Dictionary<EntityId, LocalMetricSample>(_entities.Length);
            for (int i = 0; i < _entities.Length; i++)
            {
                perEntity[_entities[i]] = new LocalMetricSample(
                    sampledAt,
                    new MetricRates(1.5, 0.0, 1.2, 1.2, 0.0, 0.0, 0.1, null, null, null),
                    new MetricGauges(Active: i, Locked: 1, Deferred: 0, Scheduled: 2, DeadLetterDepth: 3, Links: 1, MainDepth: i + 3));
            }

            _samples.Add(new LocalMetricSample(
                sampledAt,
                new MetricRates(96.0, 0.0, 76.8, 76.8, 0.0, 0.0, 6.4, 96.0, 76.8, 76.8),
                new MetricGauges(Active: 2016, Locked: 64, Deferred: 0, Scheduled: 128, DeadLetterDepth: 192,
                    Connections: 8, Links: 64, MainDepth: 2208, WorkingSetBytes: 128 * 1024 * 1024),
                perEntity));
        }

        public LocalMetricSnapshot GetMetrics(int windowMinutes = 1) =>
            new(windowMinutes, 0.5, [.. _samples], BrokerInstanceId: _brokerInstanceId);
    }

    private sealed class InlineCountsReader : IManagementReader
    {
        private readonly EntitySummary _queue = new(
            ManagementExamples.Orders, false, true, true, true, new(Status: "Active"));
        private readonly MessageCounts _counts = new(
            5, 1, 0, 3, 2, ManagementExamples.Now,
            AttachedReceivers: 1, SessionReceivers: 0, AvailableCredit: 10,
            RequiresSession: false, Status: "Active");

        public EntityQuery? LastQuery { get; private set; }

        public Task<BrokerSummary> GetBrokerAsync(CancellationToken cancellationToken) =>
            Task.FromResult(new BrokerSummary(true, "test", "in-memory", ManagementExamples.Now));

        public Task<EntityPage> ListEntitiesAsync(EntityQuery query, CancellationToken cancellationToken)
        {
            LastQuery = query;
            var item = query.IncludeCounts ? _queue with { Counts = _counts } : _queue;
            return Task.FromResult(new EntityPage([item]));
        }

        public Task<MessageCounts> GetCountsAsync(EntityId entity, CancellationToken cancellationToken) =>
            Task.FromResult(_counts);

        public Task<MessagePage> ListMessagesAsync(MessageQuery query, CancellationToken cancellationToken) =>
            Task.FromResult(new MessagePage([]));

        public Task<MessageDetail> GetMessageAsync(MessageKey key, CancellationToken cancellationToken) =>
            throw new NotSupportedException();
    }
}
