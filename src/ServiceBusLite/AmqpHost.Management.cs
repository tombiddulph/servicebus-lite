using Microsoft.Data.Sqlite;
using ServiceBusLite.Broker;
using ServiceBusLite.Management;

namespace ServiceBusLite;

public sealed partial class AmqpHost
{
    private readonly DateTimeOffset _startedAt = DateTimeOffset.UtcNow;

    public IManagementReader CreateManagementReader() => new ManagementReader(this);

    private sealed class ManagementReader(AmqpHost host) : IManagementReader
    {
        public Task<BrokerSummary> GetBrokerAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.FromResult(new BrokerSummary(host.IsReady, typeof(AmqpHost).Assembly.GetName().Version!.ToString(),
                host._messageStore is null ? "in-memory" : "SQLite", host._startedAt));
        }

        public Task<EntityPage> ListEntitiesAsync(EntityQuery query, CancellationToken cancellationToken)
        {
            if (query.Limit is < 1 or > 100 || !Enum.IsDefined(query.Kind) ||
                (query.Kind == EntityKind.Subscription ? query.Parent?.Kind != EntityKind.Topic : query.Parent != null))
                throw Invalid();

            var page = Read(cancellationToken, () =>
            {
                IEnumerable<EntitySummary> entities;
                if (query.Parent is { } parent)
                {
                    Resolve(parent);
                    var topic = host._topics[parent.Name];
                    entities = topic.Subscriptions.Select(pair =>
                        Describe(pair.Value, pair.Key, topic.Configuration.Name, topic.ConfigurationOwned));
                }
                else if (query.Kind == EntityKind.Topic)
                {
                    entities = host._topics.Values.Select(t => new EntitySummary(
                        new(EntityKind.Topic, t.Configuration.Name, t.Scheduled.InstanceId),
                        t.ConfigurationOwned, !t.ConfigurationOwned, CanSend: true, CanReceive: false,
                        new(t.Configuration.Properties.DefaultMessageTimeToLive)));
                }
                else
                {
                    entities = host._queues.Values.Where(e => e.AllowSend)
                        .Select(e => Describe(e.Queue, e.Queue.Name, null, false));
                }

                return entities.Where(e => e.Id.Name.Contains(query.Search ?? "", StringComparison.OrdinalIgnoreCase)
                        && StringComparer.OrdinalIgnoreCase.Compare(e.Id.Name, query.Continuation) > 0)
                    .OrderBy(e => e.Id.Name, StringComparer.OrdinalIgnoreCase)
                    .Take(query.Limit + 1).ToArray();
            });
            return Task.FromResult(page.Length <= query.Limit
                ? new EntityPage(page)
                : new EntityPage(page[..^1], page[^2].Id.Name));
        }

        private static EntitySummary Describe(MessageQueue queue, string name, string? topic, bool owned)
        {
            var options = queue.Options;
            var id = new EntityId(topic is null ? EntityKind.Queue : EntityKind.Subscription, name, queue.InstanceId, topic);
            return new(id, owned, !owned, CanSend: topic is null, CanReceive: true,
                new(options.DefaultTimeToLive, options.MaxDeliveryCount, options.LockDuration, options.DeadLetterOnExpiration));
        }

        public Task<MessageCounts> GetCountsAsync(EntityId entity, CancellationToken cancellationToken) =>
            Task.FromResult(Read(cancellationToken, () =>
            {
                var queue = Resolve(entity);
                var counts = queue.Inspect(maxMessages: 0).Counts;
                int dead = entity.Kind == EntityKind.Topic ? 0 : queue.DeadLetterQueue.Inspect(maxMessages: 0).Counts.Total;
                return new MessageCounts(counts.Active, counts.Locked, counts.Deferred, counts.Scheduled, dead, DateTimeOffset.UtcNow);
            }));

        public Task<MessagePage> ListMessagesAsync(MessageQuery query, CancellationToken cancellationToken)
        {
            if (query.Limit is < 1 or > 100 || query.FromSequence < 0 ||
                (query.State.HasValue && !Enum.IsDefined(query.State.Value)))
                throw Invalid();
            var snapshot = Read(cancellationToken, () => Resolve(query.Entity, query.Subqueue)
                .Inspect((MessageState?)query.State, query.FromSequence, query.Limit, includePayload: false));
            var rows = snapshot.Messages.Select(row => Summary(new(query.Entity, query.Subqueue, row.SequenceNumber), row));
            return Task.FromResult(new MessagePage(rows.ToArray(), snapshot.NextSequenceNumber));
        }

        public Task<MessageDetail> GetMessageAsync(MessageKey key, CancellationToken cancellationToken)
        {
            if (key.SequenceNumber <= 0)
                throw Invalid();
            var row = Read(cancellationToken, () => Resolve(key.Entity, key.Subqueue)
                .Inspect(fromSequenceNumber: key.SequenceNumber, maxMessages: 1, exact: true).Messages.SingleOrDefault())
                ?? throw new ManagementException(ManagementError.NotFound, "Message no longer available.");
            cancellationToken.ThrowIfCancellationRequested();
            return Task.FromResult(ManagementEnvelope.Decode(Summary(key, row), row));
        }

        private static MessageSummary Summary(MessageKey key, MessageSnapshot row) =>
            new(key, (DeliveryState)row.State, row.EnqueuedTime, row.DeliveryCount, row.PayloadSize,
                row.MessageId, row.CorrelationId, row.Subject, row.ContentType,
                row.ExpiresAt, row.LockedUntil, row.ScheduledFor, row.DeadLetterReason);

        private MessageQueue Resolve(EntityId entity, Subqueue subqueue = Subqueue.Main)
        {
            if (entity is null || string.IsNullOrWhiteSpace(entity.Name) || !Enum.IsDefined(subqueue))
                throw Invalid();
            MessageQueue? queue;
            switch (entity.Kind)
            {
                case EntityKind.Queue when entity.Topic is null:
                    queue = host._queues.GetValueOrDefault(entity.Name) is { AllowSend: true } endpoint ? endpoint.Queue : null;
                    break;
                case EntityKind.Topic when entity.Topic is null && subqueue == Subqueue.Main:
                    queue = host._topics.GetValueOrDefault(entity.Name)?.Scheduled;
                    break;
                case EntityKind.Subscription when !string.IsNullOrWhiteSpace(entity.Topic):
                    queue = host._topics.GetValueOrDefault(entity.Topic)?.Subscriptions.GetValueOrDefault(entity.Name);
                    break;
                default:
                    throw Invalid();
            }
            if (queue is null || queue.InstanceId != entity.InstanceId)
                throw new ManagementException(ManagementError.StaleTarget, "Entity changed. Refresh the entity list.");
            return subqueue == Subqueue.Main ? queue : queue.DeadLetterQueue;
        }

        // Registration and snapshots share the broker lock. Decode only the detached detail after releasing it.
        private T Read<T>(CancellationToken cancellationToken, Func<T> snapshot)
        {
            cancellationToken.ThrowIfCancellationRequested();
            lock (host._queueSync)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (!host.IsReady)
                    throw new ManagementException(ManagementError.Unavailable, "Broker is not ready.");
                try
                {
                    return snapshot();
                }
                catch (SqliteException ex)
                {
                    throw new ManagementException(AmqpStorageError.IsBusy(ex) ? ManagementError.Busy : ManagementError.Unavailable,
                        "Cannot read broker storage.");
                }
            }
        }

        private static ManagementException Invalid() => new(ManagementError.InvalidRequest, "Invalid Explorer query.");
    }
}
