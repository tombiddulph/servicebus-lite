using System.Reflection;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Broker;
using ServiceBusLite.Management;

namespace ServiceBusLite;

public sealed partial class AmqpHost
{
    private readonly DateTimeOffset _startedAt;
    private static readonly string BrokerVersion = typeof(AmqpHost).Assembly
        .GetCustomAttribute<AssemblyInformationalVersionAttribute>()!.InformationalVersion.Split('+')[0];

    public IManagementReader CreateManagementReader(bool? configFile = null) => new ManagementReader(this, configFile);

    private sealed partial class ManagementReader(AmqpHost host, bool? configFile) : IManagementReader, IMessageSender, IHostMetricsSource
    {
        public Task<BrokerSummary> GetBrokerAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.FromResult(new BrokerSummary(host.IsReady, BrokerVersion,
                host._messageStore is null ? "in-memory" : "SQLite", host._startedAt, host._localAmqpPort,
                configFile, host._sqlOptions.MaxLength, host._sqlOptions.MaxExpressions));
        }

        public Task<EntityPage> ListEntitiesAsync(EntityQuery query, CancellationToken cancellationToken)
        {
            if (query.Limit is < 1 or > 100 || !Enum.IsDefined(query.Kind) ||
                (query.Kind == EntityKind.Subscription ? query.Parent?.Kind != EntityKind.Topic : query.Parent != null))
            {
                throw Invalid();
            }

            var page = WithBroker(() =>
            {
                var topics = host._topics;
                var queues = host._queues;
                IEnumerable<EntitySummary> entities;
                if (query.Parent is { } parent)
                {
                    Resolve(parent);
                    var topic = topics[parent.Name];
                    entities = topic.Subscriptions.Select(pair =>
                        Describe(pair.Value, pair.Key, topic.Configuration.Name, topic.ConfigurationOwned));
                }
                else if (query.Kind == EntityKind.Topic)
                {
                    entities = topics.Values.Select(t => new EntitySummary(
                        new(EntityKind.Topic, t.Configuration.Name, t.Scheduled.InstanceId),
                        t.ConfigurationOwned, !t.ConfigurationOwned, CanSend: t.Scheduled.CanSend, CanReceive: false,
                        new(t.Configuration.Properties.DefaultMessageTimeToLive, Status: t.Configuration.Properties.Status.ToString())));
                }
                else
                {
                    entities = queues.Values.Where(e => e.AllowSend)
                        .Select(e => Describe(e.Queue, e.Queue.Name, null, false));
                }

                return entities.Where(e => (query.ExactName
                            ? e.Id.Name.Equals(query.Search, StringComparison.OrdinalIgnoreCase)
                            : e.Id.Name.Contains(query.Search ?? "", StringComparison.OrdinalIgnoreCase))
                        && StringComparer.OrdinalIgnoreCase.Compare(e.Id.Name, query.Continuation) > 0)
                    .OrderBy(e => e.Id.Name, StringComparer.OrdinalIgnoreCase)
                    .Take(query.Limit + 1).ToArray();
            }, cancellationToken);
            return Task.FromResult(page.Length <= query.Limit
                ? new EntityPage(page)
                : new EntityPage(page[..^1], page[^2].Id.Name));
        }

        private static EntitySummary Describe(MessageQueue queue, string name, string? topic, bool owned)
        {
            var options = queue.Options;
            var id = new EntityId(topic is null ? EntityKind.Queue : EntityKind.Subscription, name, queue.InstanceId, topic);
            return new(id, owned, !owned, CanSend: topic is null && queue.CanSend, CanReceive: queue.CanReceive,
                new(options.DefaultTimeToLive, options.MaxDeliveryCount, options.LockDuration, options.DeadLetterOnExpiration,
                    Status: options.Status.ToString()));
        }

        public Task<MessageCounts> GetCountsAsync(EntityId entity, CancellationToken cancellationToken) =>
            Task.FromResult(WithBroker(() =>
            {
                var queue = Resolve(entity);
                using var queueScope = host.LockForwardingClosure(queue);
                try
                {
                    var counts = queue.Inspect(maxMessages: 0).Counts;
                    int dead = entity.Kind == EntityKind.Topic ? 0 : queue.DeadLetterQueue.Inspect(maxMessages: 0).Counts.Total;
                    return new MessageCounts(counts.Active, counts.Locked, counts.Deferred, counts.Scheduled, dead, host._timeProvider.GetUtcNow());
                }
                catch (ObjectDisposedException)
                {
                    throw Stale();
                }
            }, cancellationToken));

        public Task<MessagePage> ListMessagesAsync(MessageQuery query, CancellationToken cancellationToken)
        {
            if (query.Limit is < 1 or > 100 || query.FromSequence < 0 ||
                (query.State.HasValue && !Enum.IsDefined(query.State.Value)))
            {
                throw Invalid();
            }

            var snapshot = WithBroker(() =>
            {
                var queue = Resolve(query.Entity, query.Subqueue);
                using var queueScope = host.LockForwardingClosure(queue);
                try
                {
                    return queue.Inspect((MessageState?)query.State, query.FromSequence, query.Limit, includePayload: false);
                }
                catch (ObjectDisposedException)
                {
                    throw Stale();
                }
            }, cancellationToken);
            var rows = snapshot.Messages.Select(row => Summary(new(query.Entity, query.Subqueue, row.SequenceNumber), row));
            return Task.FromResult(new MessagePage([.. rows], snapshot.NextSequenceNumber));
        }

        public Task<MessageDetail> GetMessageAsync(MessageKey key, CancellationToken cancellationToken)
        {
            if (key.SequenceNumber <= 0)
            {
                throw Invalid();
            }

            var row = WithBroker(() =>
            {
                var queue = Resolve(key.Entity, key.Subqueue);
                using var queueScope = host.LockForwardingClosure(queue);
                try
                {
                    return queue.Inspect(fromSequenceNumber: key.SequenceNumber, maxMessages: 1, exact: true).Messages.SingleOrDefault();
                }
                catch (ObjectDisposedException)
                {
                    throw Stale();
                }
            }, cancellationToken) ?? throw new ManagementException(ManagementError.NotFound, "Message no longer available.");
            cancellationToken.ThrowIfCancellationRequested();
            return Task.FromResult(ManagementEnvelope.Decode(Summary(key, row), row));
        }

        private static MessageSummary Summary(MessageKey key, MessageSnapshot row) =>
            new(key, (DeliveryState)row.State, row.EnqueuedTime, row.DeliveryCount, row.PayloadSize,
                row.MessageId, row.CorrelationId, row.Subject, row.ContentType,
                row.ExpiresAt, row.LockedUntil, row.ScheduledFor, row.DeadLetterReason);

        public Task<SendResult> SendAsync(SendRequest request, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (request is null)
            {
                throw Invalid();
            }

            var target = request.Destination;
            using var operation = Telemetry.StartOperation("publish", deferTrace: true,
                targetKind: target?.Kind == EntityKind.Topic ? "topic" : "queue", targetIdentity: target?.Name);
            using var message = ManagementSend.Create(request);
            operation?.StartTrace(message);
            var result = WithBroker(() =>
            {
                var destination = request.Destination;
                if (destination.Kind == EntityKind.Topic)
                {
                    Resolve(destination);
                    var topics = host._topics;
                    if (!topics.TryGetValue(destination.Name, out var runtime) ||
                        runtime.Scheduled.InstanceId != destination.InstanceId)
                    {
                        throw new ManagementException(ManagementError.StaleTarget, "Entity changed. Refresh the entity list.");
                    }
                    lock (runtime.Publisher.SyncRoot)
                    {
                        return SendCore(destination, message, request, cancellationToken);
                    }
                }
                else
                {
                    var queue = Resolve(destination);
                    using var queueScope = host.LockForwardingClosure(queue);
                    return SendCore(destination, message, request, cancellationToken);
                }
            }, cancellationToken);
            operation?.Succeed();
            return Task.FromResult(result);
        }

        private SendResult SendCore(EntityId destination, Amqp.Message message, SendRequest request,
            CancellationToken cancellationToken)
        {
            var pending = Prepare(destination, message, request.ScheduledFor is not null);
            cancellationToken.ThrowIfCancellationRequested();
            if (request.ScheduledFor is not null && ScheduledEnqueueTime(message) <= host._timeProvider.GetUtcNow())
            {
                throw new ManagementException(ManagementError.InvalidRequest, "Schedule must be in the future.");
            }

            var sequences = Commit(() => MessageQueue.EnqueueBatch(pending));
            var sequence = sequences.Length > 0 && sequences[0] > 0 ? sequences[0] : (long?)null;
            return new SendResult(message.Properties.MessageId,
                destination.Kind == EntityKind.Queue || request.ScheduledFor is not null ? sequence : null);
        }

        private List<(MessageQueue, Message, DateTimeOffset?)> Prepare(EntityId destination, Amqp.Message message,
            bool scheduled = false)
        {
            var queue = Resolve(destination);
            if (destination.Kind == EntityKind.Subscription || !queue.CanSend)
            {
                throw new ManagementException(ManagementError.InvalidRequest, "Sending is disabled for this entity.");
            }

            if (destination.Kind == EntityKind.Queue && scheduled &&
                !string.IsNullOrEmpty(queue.Options.ForwardTo))
            {
                throw new ManagementException(ManagementError.InvalidRequest,
                    "Scheduling messages on a forwarding queue is not supported.");
            }
            if (destination.Kind == EntityKind.Queue && queue.RequiresSession)
            {
                throw new ManagementException(ManagementError.InvalidRequest,
                    "Session-enabled entities require a SessionId; use the messaging SDK to send session messages.");
            }

            var pending = new List<(MessageQueue, Message, DateTimeOffset?)>();
            try
            {
                if (destination.Kind == EntityKind.Topic)
                {
                    var topics = host._topics;
                    if (!topics.TryGetValue(destination.Name, out var topic) ||
                        topic.Scheduled.InstanceId != destination.InstanceId)
                    {
                        throw new ManagementException(ManagementError.StaleTarget, "Entity changed. Refresh the entity list.");
                    }
                    topic.Publisher.PrepareSend(message, pending);
                }
                else
                {
                    PrepareQueueSend(message, queue, pending);
                }

                return MessageQueue.ExpandForwarding(pending);
            }
            catch (Amqp.AmqpException ex) when (ex.Error.Condition == SizeExceeded)
            {
                throw new ManagementException(ManagementError.InvalidRequest, "Encoded message exceeds 256 KiB.");
            }
            catch (Amqp.AmqpException ex) when (ex.Error.Condition == "com.microsoft:entity-disabled")
            {
                throw new ManagementException(ManagementError.InvalidRequest, "Sending is disabled for this entity.");
            }
            catch (Exception ex) when (ex is Amqp.AmqpException or InvalidDataException or ArgumentException or
                InvalidOperationException or InvalidCastException or OverflowException or Broker.Filters.SqlParseException)
            {
                throw new ManagementException(ManagementError.InvalidRequest, "Cannot encode or route message.");
            }
        }

        public Task CancelAsync(MessageKey key, CancellationToken cancellationToken)
        {
            if (key is not { Entity.Kind: EntityKind.Queue or EntityKind.Topic, Subqueue: Subqueue.Main, SequenceNumber: > 0 })
            {
                throw Invalid();
            }

            var cancelled = WithBroker(() =>
            {
                var queue = Resolve(key.Entity);
                using var queueScope = host.LockForwardingClosure(queue);
                if (!queue.CanSend)
                {
                    throw new ManagementException(ManagementError.InvalidRequest, "Scheduling is disabled for this entity.");
                }

                if (key.Entity.Kind == EntityKind.Queue)
                {
                    return Commit(() => queue.CancelScheduled(key.SequenceNumber));
                }

                // CancelScheduled runs queue activation; only PublishDue may activate topic publications.
                bool Pending() => queue.Inspect(MessageState.Scheduled, key.SequenceNumber, maxMessages: 1,
                    exact: true, includePayload: false).Messages.Count != 0;
                if (!Pending())
                {
                    return false;
                }

                return Commit(() =>
                {
                    queue.CancelScheduledBatch([key.SequenceNumber]);
                    return !Pending();
                });
            }, cancellationToken);
            if (!cancelled)
            {
                throw new ManagementException(ManagementError.NotFound, "Message is no longer scheduled.");
            }

            return Task.CompletedTask;
        }

        private static T Commit<T>(Func<T> write)
        {
            try
            {
                return write();
            }
            catch (SqliteException ex) when (AmqpStorageError.IsBusy(ex) || ex.SqliteErrorCode == SQLitePCL.raw.SQLITE_CONSTRAINT)
            {
                throw;
            }
            catch (ObjectDisposedException)
            {
                throw new ManagementException(ManagementError.StaleTarget, "Entity changed. Refresh the entity list.");
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                throw new ManagementException(ManagementError.Uncertain, "Storage outcome unknown. Check the destination before retrying.");
            }
        }

        private static void RequireReceive(MessageQueue queue)
        {
            if (!queue.CanReceive)
            {
                throw new ManagementException(ManagementError.InvalidRequest, "Receiving is disabled for this entity.");
            }
        }

        private MessageQueue Resolve(EntityId entity, Subqueue subqueue = Subqueue.Main)
        {
            if (entity is null || string.IsNullOrWhiteSpace(entity.Name) || !Enum.IsDefined(subqueue))
            {
                throw Invalid();
            }

            var queues = host._queues;
            var topics = host._topics;
            MessageQueue? queue = entity.Kind switch
            {
                EntityKind.Queue when entity.Topic is null => queues.GetValueOrDefault(entity.Name) is { AllowSend: true } endpoint ? endpoint.Queue : null,
                EntityKind.Topic when entity.Topic is null && subqueue == Subqueue.Main => topics.GetValueOrDefault(entity.Name)?.Scheduled,
                EntityKind.Subscription when !string.IsNullOrWhiteSpace(entity.Topic) => topics.GetValueOrDefault(entity.Topic)?.Subscriptions.GetValueOrDefault(entity.Name),
                _ => throw Invalid(),
            };
            if (queue is null || queue.InstanceId != entity.InstanceId)
            {
                throw new ManagementException(ManagementError.StaleTarget, "Entity changed. Refresh the entity list.");
            }

            try
            {
                return subqueue == Subqueue.Main ? queue : queue.DeadLetterQueue;
            }
            catch (ObjectDisposedException)
            {
                throw Stale();
            }
        }

        private static ManagementException Stale() =>
            new(ManagementError.StaleTarget, "Entity changed. Refresh the entity list.");

        // Resolve the entity and complete the operation under the same lock as registration.
        private T WithBroker<T>(Func<T> action, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!host.IsReady)
            {
                throw new ManagementException(ManagementError.Unavailable, "Broker is not ready.");
            }

            try
            {
                return action();
            }
            catch (SqliteException ex)
            {
                throw new ManagementException(AmqpStorageError.IsBusy(ex) ? ManagementError.Busy : ManagementError.Unavailable,
                    "Cannot access broker storage.");
            }
        }

        private static ManagementException Invalid() => new(ManagementError.InvalidRequest, "Invalid Explorer query.");
    }
}
