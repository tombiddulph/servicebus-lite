using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;
using Xunit;

namespace ServiceBusLite.Management.Tests;

public sealed class WaitingEntitiesChannelTests
{
    private static string NewInstance() => $"wt-{Guid.NewGuid():N}"[..16];

    [Fact]
    public async Task Extended_counts_and_waiting_entities_round_trip_over_reader_only_ipc()
    {
        var now = new DateTimeOffset(2026, 7, 1, 16, 0, 0, TimeSpan.Zero);
        var reader = new SyntheticObservationReader(now);
        var instance = NewInstance();
        await using var server = await LocalManagementServer.StartAsync(
            new LocalManagementServerOptions
            {
                Enabled = true,
                Instance = instance,
                Reader = reader,
            }
        );
        await using var client = await LocalManagementClient.ConnectAsync(
            new LocalManagementClientOptions { Instance = instance }
        );
        Assert.Equal(LocalManagementCapabilities.Reader, client.Capabilities);
        var entities = await client.ListEntitiesAsync(
            new EntityQuery(EntityKind.Queue, Search: "labels"),
            default
        );
        var labels = Assert.Single(entities.Items);
        Assert.Equal("sorting", labels.ForwardTo);
        Assert.Equal("errors", labels.ForwardDeadLetteredMessagesTo);

        var counts = await client.GetCountsAsync(reader.AttachedZeroCredit.Id, default);
        Assert.Equal(4, counts.Active);
        Assert.Equal(1, counts.AttachedReceivers);
        Assert.Equal(0, counts.SessionReceivers);
        Assert.Equal(0L, counts.AvailableCredit);
        Assert.Equal(now.AddMinutes(-3), counts.OldestActiveEnqueuedAt);
        Assert.Equal(now.AddSeconds(-40), counts.LastSettledAt);
        Assert.False(counts.RequiresSession);
        Assert.Equal("Active", counts.Status);

        var all = await client.ListWaitingEntitiesAsync(cancellationToken: default);
        Assert.Equal(5, all.ScannedEntities);
        Assert.Equal(3, all.TotalWaiting);
        Assert.Equal(1, all.ReceiverTelemetryUnavailable);
        Assert.False(all.Truncated);
        // Non-paused entities ordered oldest-active first, paused entities after.
        Assert.Equal(["labels", "sessions", "paused"], all.Items.Select(i => i.Id.Name));
        Assert.False(all.Items[0].RequiresSession);
        Assert.False(all.Items[0].IsPaused);
        Assert.True(all.Items[1].RequiresSession);
        Assert.False(all.Items[1].IsPaused);
        Assert.True(all.Items[2].IsPaused);
        Assert.Equal("ReceiveDisabled", all.Items[2].Status);

        var filtered = await client.ListWaitingEntitiesAsync(
            new WaitingEntitiesQuery(IncludePaused: false, IncludeSessionEntities: false, Limit: 1),
            default
        );
        Assert.Equal(1, filtered.TotalWaiting);
        Assert.Single(filtered.Items);
        Assert.Equal("labels", filtered.Items[0].Id.Name);

        var limited = await client.ListWaitingEntitiesAsync(
            new WaitingEntitiesQuery(Limit: 2),
            default
        );
        Assert.Equal(2, limited.Items.Count);
        Assert.Equal(3, limited.TotalWaiting);
        Assert.True(limited.Truncated);

        // Invalid queries fail cleanly with InvalidRequest.
        var topicKindError = await Assert.ThrowsAsync<ManagementException>(() =>
            client.ListWaitingEntitiesAsync(
                new WaitingEntitiesQuery(Kind: EntityKind.Topic),
                default
            )
        );
        Assert.Equal(ManagementError.InvalidRequest, topicKindError.Error);

        var queueWithTopicError = await Assert.ThrowsAsync<ManagementException>(() =>
            client.ListWaitingEntitiesAsync(
                new WaitingEntitiesQuery(Kind: EntityKind.Queue, Topic: "events"),
                default
            )
        );
        Assert.Equal(ManagementError.InvalidRequest, queueWithTopicError.Error);

        var limitError = await Assert.ThrowsAsync<ManagementException>(() =>
            client.ListWaitingEntitiesAsync(new WaitingEntitiesQuery(Limit: 51), default)
        );
        Assert.Equal(ManagementError.InvalidRequest, limitError.Error);
    }

    private sealed class SyntheticObservationReader : IManagementReader
    {
        private readonly DateTimeOffset _now;
        private readonly Dictionary<EntityId, MessageCounts> _counts = [];
        private readonly EntitySummary[] _queues;

        public EntitySummary AttachedZeroCredit { get; }

        public SyntheticObservationReader(DateTimeOffset now)
        {
            _now = now;
            var labels = new EntitySummary(
                new(EntityKind.Queue, "labels", Guid.NewGuid()),
                false,
                true,
                true,
                true,
                new(Status: "Active"),
                RequiresSession: false,
                ForwardTo: "sorting",
                ForwardDeadLetteredMessagesTo: "errors"
            );
            var sessions = new EntitySummary(
                new(EntityKind.Queue, "sessions", Guid.NewGuid()),
                false,
                true,
                true,
                true,
                new(Status: "Active"),
                RequiresSession: true
            );
            var paused = new EntitySummary(
                new(EntityKind.Queue, "paused", Guid.NewGuid()),
                false,
                true,
                true,
                false,
                new(Status: "ReceiveDisabled"),
                RequiresSession: false
            );
            AttachedZeroCredit = new EntitySummary(
                new(EntityKind.Queue, "slow-printer", Guid.NewGuid()),
                false,
                true,
                true,
                true,
                new(Status: "Active"),
                RequiresSession: false
            );
            var legacy = new EntitySummary(
                new(EntityKind.Queue, "legacy", Guid.NewGuid()),
                false,
                true,
                true,
                true,
                new(Status: "Active"),
                RequiresSession: false
            );
            _queues = [labels, sessions, paused, AttachedZeroCredit, legacy];

            _counts[labels.Id] = new(
                3,
                0,
                0,
                0,
                0,
                now,
                AttachedReceivers: 0,
                SessionReceivers: 0,
                AvailableCredit: 0,
                OldestActiveEnqueuedAt: now.AddMinutes(-5),
                LastSettledAt: null,
                RequiresSession: false,
                Status: "Active"
            );
            _counts[sessions.Id] = new(
                2,
                0,
                0,
                0,
                0,
                now,
                AttachedReceivers: 0,
                SessionReceivers: 0,
                AvailableCredit: 0,
                OldestActiveEnqueuedAt: now.AddMinutes(-2),
                LastSettledAt: now.AddMinutes(-1),
                RequiresSession: true,
                Status: "Active"
            );
            _counts[paused.Id] = new(
                5,
                0,
                0,
                0,
                0,
                now,
                AttachedReceivers: 0,
                SessionReceivers: 0,
                AvailableCredit: 0,
                OldestActiveEnqueuedAt: now.AddMinutes(-10),
                LastSettledAt: null,
                RequiresSession: false,
                Status: "ReceiveDisabled"
            );
            _counts[AttachedZeroCredit.Id] = new(
                4,
                1,
                0,
                0,
                0,
                now,
                AttachedReceivers: 1,
                SessionReceivers: 0,
                AvailableCredit: 0,
                OldestActiveEnqueuedAt: now.AddMinutes(-3),
                LastSettledAt: now.AddSeconds(-40),
                RequiresSession: false,
                Status: "Active"
            );
            _counts[legacy.Id] = new(1, 0, 0, 0, 0, now);
        }

        public Task<BrokerSummary> GetBrokerAsync(CancellationToken cancellationToken) =>
            Task.FromResult(new BrokerSummary(true, "test", "in-memory", _now));

        public Task<EntityPage> ListEntitiesAsync(
            EntityQuery query,
            CancellationToken cancellationToken
        )
        {
            if (query.Kind != EntityKind.Queue)
            {
                return Task.FromResult(new EntityPage([]));
            }

            var filtered = _queues
                .Where(e =>
                    string.IsNullOrEmpty(query.Search)
                    || e.Id.Name.Contains(query.Search, StringComparison.OrdinalIgnoreCase)
                )
                .OrderBy(e => e.Id.Name, StringComparer.OrdinalIgnoreCase)
                .Take(query.Limit)
                .ToArray();
            return Task.FromResult(new EntityPage(filtered));
        }

        public Task<MessageCounts> GetCountsAsync(
            EntityId entity,
            CancellationToken cancellationToken
        ) =>
            _counts.TryGetValue(entity, out var counts)
                ? Task.FromResult(counts)
                : throw new ManagementException(ManagementError.NotFound, "Missing entity.");

        public Task<MessagePage> ListMessagesAsync(
            MessageQuery query,
            CancellationToken cancellationToken
        ) => throw new NotSupportedException();

        public Task<MessageDetail> GetMessageAsync(
            MessageKey key,
            CancellationToken cancellationToken
        ) => throw new NotSupportedException();
    }
}
