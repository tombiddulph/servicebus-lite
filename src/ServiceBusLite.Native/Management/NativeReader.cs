using System.Reflection;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Filters;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Transport;

namespace ServiceBusLite;

internal sealed partial class NativeReader(
    AmqpHost host,
    QueueMetadataStore store,
    TimeProvider clock,
    bool? configFile) : IManagementReader, IMessageSender, IManagementReceiver, IMessageRemoval
{
    private static readonly string BrokerVersion = typeof(NativeReader).Assembly
        .GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion.Split('+')[0] ?? "unknown";
    private readonly DateTimeOffset _startedAt = clock.GetUtcNow();

    public Task<BrokerSummary> GetBrokerAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(new BrokerSummary(host.IsReady, BrokerVersion,
            store.DatabasePath is null ? "in-memory" : "SQLite", _startedAt, null,
            configFile, store.SqlOptions.MaxLength, store.SqlOptions.MaxExpressions));
    }

    public Task<EntityPage> ListEntitiesAsync(EntityQuery query, CancellationToken cancellationToken)
    {
        if (query is null || query.Limit is < 1 or > 100 || !Enum.IsDefined(query.Kind) ||
            (query.Kind == EntityKind.Subscription ? query.Parent?.Kind != EntityKind.Topic : query.Parent != null))
        {
            throw Invalid();
        }

        var page = WithBroker(() =>
        {
            IEnumerable<EntitySummary> entities;
            if (query.Parent is { } parent)
            {
                var topic = ResolveTopic(parent);
                entities = topic.Configuration.Subscriptions.Select(subscription =>
                    DescribeSubscription(topic, subscription));
            }
            else if (query.Kind == EntityKind.Topic)
            {
                entities = store.GetTopics().Select(DescribeTopic);
            }
            else
            {
                entities = host.Registry.Snapshot()
                    .Where(binding => binding.AllowSend && !binding.IsDeadLetter)
                    .Select(binding => Describe(binding.RootQueue, binding.RootQueue.Name, null, false));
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

    private EntitySummary DescribeTopic(TopicMetadata topic)
    {
        var configuration = topic.Configuration;
        var scheduled = FindScheduled(configuration.Name);
        var instanceId = scheduled?.RootQueue.InstanceId ?? VersionInstanceId(configuration.Name, null);
        var canSend = scheduled is { } binding
            ? binding.RootQueue.CanSend
            : configuration.Properties.Status is MessagingStatus.Active or MessagingStatus.ReceiveDisabled;
        return new(new EntityId(EntityKind.Topic, configuration.Name, instanceId),
            topic.IsConfigurationOwned, !topic.IsConfigurationOwned, CanSend: canSend, CanReceive: false,
            new(configuration.Properties.DefaultMessageTimeToLive, Status: configuration.Properties.Status.ToString()));
    }

    private EntitySummary DescribeSubscription(TopicMetadata topic, SubscriptionConfiguration subscription)
    {
        var path = $"{topic.Configuration.Name}/Subscriptions/{subscription.Name}";
        if (host.Registry.TryGet(path, out var binding) && !binding.IsDeadLetter)
        {
            return Describe(binding.RootQueue, subscription.Name, topic.Configuration.Name, topic.IsConfigurationOwned);
        }

        var options = SubscriptionOptions(topic.Configuration, subscription);
        var id = new EntityId(EntityKind.Subscription, subscription.Name,
            VersionInstanceId(topic.Configuration.Name, subscription.Name), topic.Configuration.Name);
        return new(id, topic.IsConfigurationOwned, !topic.IsConfigurationOwned, CanSend: false,
            CanReceive: options.Status is MessagingStatus.Active or MessagingStatus.SendDisabled,
            new(options.DefaultTimeToLive, options.MaxDeliveryCount, options.LockDuration,
                options.DeadLetterOnExpiration, Status: options.Status.ToString()));
    }

    private static QueueOptions SubscriptionOptions(
        TopicConfiguration topic,
        SubscriptionConfiguration subscription)
    {
        var ttl = subscription.Properties.DefaultMessageTimeToLive;
        if (topic.Properties.DefaultMessageTimeToLive is { } topicTtl && (ttl is null || topicTtl < ttl.Value))
        {
            ttl = topicTtl;
        }

        return new QueueOptions
        {
            DefaultTimeToLive = ttl,
            Status = subscription.Properties.Status,
            MaxDeliveryCount = subscription.Properties.MaxDeliveryCount ?? 10,
            LockDuration = subscription.Properties.LockDuration ?? TimeSpan.FromMinutes(1),
            DeadLetterOnExpiration = subscription.Properties.DeadLetteringOnMessageExpiration ?? false,
            RequiresSession = subscription.Properties.RequiresSession ?? false,
            ForwardTo = subscription.Properties.ForwardTo,
            ForwardDeadLetteredMessagesTo = subscription.Properties.ForwardDeadLetteredMessagesTo
        };
    }

    private TopicMetadata ResolveTopic(EntityId entity)
    {
        if (entity is null || entity.Kind != EntityKind.Topic || entity.Topic is not null ||
            string.IsNullOrWhiteSpace(entity.Name))
        {
            throw Invalid();
        }

        var topic = store.GetTopic(entity.Name) ?? throw Stale();
        var scheduled = FindScheduled(topic.Configuration.Name);
        var instanceId = scheduled?.RootQueue.InstanceId ??
            VersionInstanceId(topic.Configuration.Name, null);
        if (instanceId != entity.InstanceId)
        {
            throw Stale();
        }

        return topic;
    }

    private NativeEntityBinding? FindScheduled(string topicName) =>
        host.Registry.TryGet($"{topicName}/$scheduled", out var binding) && !binding.IsDeadLetter
            ? binding
            : null;

    private Guid VersionInstanceId(string topic, string? subscription) =>
        Guid.TryParse(store.VersionOf(topic, subscription), out var id) ? id : Guid.Empty;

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
            using var queueScope = LockForwardingClosure(queue);
            try
            {
                var counts = queue.Inspect(maxMessages: 0).Counts;
                int dead = entity.Kind == EntityKind.Topic ? 0 : queue.DeadLetterQueue.Inspect(maxMessages: 0).Counts.Total;
                return new MessageCounts(counts.Active, counts.Locked, counts.Deferred, counts.Scheduled, dead,
                    clock.GetUtcNow());
            }
            catch (ObjectDisposedException)
            {
                throw Stale();
            }
        }, cancellationToken));

    public Task<MessagePage> ListMessagesAsync(MessageQuery query, CancellationToken cancellationToken)
    {
        if (query is null || query.Limit is < 1 or > 100 || query.FromSequence < 0 ||
            (query.State.HasValue && !Enum.IsDefined(query.State.Value)))
        {
            throw Invalid();
        }

        var snapshot = WithBroker(() =>
        {
            var queue = Resolve(query.Entity, query.Subqueue);
            using var queueScope = LockForwardingClosure(queue);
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
            using var queueScope = LockForwardingClosure(queue);
            try
            {
                return queue.Inspect(fromSequenceNumber: key.SequenceNumber, maxMessages: 1, exact: true)
                    .Messages.SingleOrDefault();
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

        var message = EnsureMessageId(ManagementSend.Create(request));
        var result = WithBroker(() =>
        {
            var destination = request.Destination;
            if (destination.Kind == EntityKind.Topic)
            {
                _ = Resolve(destination);
                throw new ManagementException(ManagementError.InvalidRequest,
                    "Topic publishing is not supported by the native reader.");
            }

            var queue = Resolve(destination);
            using var queueScope = LockForwardingClosure(queue);
            return SendCore(destination, message, request, cancellationToken);
        }, cancellationToken);
        return Task.FromResult(result);
    }

    private static Broker.Message EnsureMessageId(Broker.Message message)
    {
        if (message.MessageId is not null)
        {
            return message;
        }

        return new Broker.Message
        {
            PayloadMemory = message.PayloadMemory,
            MessageId = Guid.NewGuid().ToString("N"),
            CorrelationId = message.CorrelationId,
            Subject = message.Subject,
            ContentType = message.ContentType,
            PartitionKey = message.PartitionKey,
            SessionId = message.SessionId,
            TimeToLive = message.TimeToLive,
            UserProperties = message.UserProperties,
            DeadLetterReason = message.DeadLetterReason,
            DeadLetterDescription = message.DeadLetterDescription,
            PublishTopic = message.PublishTopic,
            CopyRule = message.CopyRule,
            TopicCopy = message.TopicCopy,
            DiagnosticBody = message.DiagnosticBody,
            DuplicateChecks = message.DuplicateChecks
        };
    }

    private SendResult SendCore(EntityId destination, Broker.Message message, SendRequest request,
        CancellationToken cancellationToken)
    {
        var pending = Prepare(destination, message, request.ScheduledFor);
        cancellationToken.ThrowIfCancellationRequested();
        if (request.ScheduledFor is { } scheduled)
        {
            var due = DateTimeOffset.FromUnixTimeMilliseconds(scheduled.ToUnixTimeMilliseconds());
            if (due <= clock.GetUtcNow())
            {
                throw new ManagementException(ManagementError.InvalidRequest, "Schedule must be in the future.");
            }
        }

        var sequences = Commit(() => MessageQueue.EnqueueBatch(pending));
        var sequence = sequences.Length > 0 && sequences[0] > 0 ? sequences[0] : (long?)null;
        return new SendResult(message.MessageId!,
            destination.Kind == EntityKind.Queue || request.ScheduledFor is not null ? sequence : null);
    }

    private List<(MessageQueue, Broker.Message, DateTimeOffset?)> Prepare(EntityId destination, Broker.Message message,
        DateTimeOffset? scheduledFor)
    {
        var queue = Resolve(destination);
        if (destination.Kind == EntityKind.Subscription || !queue.CanSend)
        {
            throw new ManagementException(ManagementError.InvalidRequest, "Sending is disabled for this entity.");
        }

        if (destination.Kind == EntityKind.Queue && scheduledFor is not null &&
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

        var pending = new List<(MessageQueue, Broker.Message, DateTimeOffset?)>
        {
            (queue, message, scheduledFor)
        };
        try
        {
            return MessageQueue.ExpandForwarding(pending);
        }
        catch (Exception ex) when (ex is InvalidDataException or ArgumentException or InvalidOperationException or
            InvalidCastException or OverflowException or SqlParseException)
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
            using var queueScope = LockForwardingClosure(queue);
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
        catch (SqliteException ex) when (IsBusy(ex) || ex.SqliteErrorCode == 19)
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

        MessageQueue? queue = entity.Kind switch
        {
            EntityKind.Queue when entity.Topic is null =>
                host.Registry.TryGet(entity.Name, out var queueBinding) &&
                !queueBinding.IsDeadLetter && queueBinding.AllowSend
                    ? queueBinding.RootQueue
                    : null,
            EntityKind.Topic when entity.Topic is null && subqueue == Subqueue.Main =>
                host.Registry.TryGet($"{entity.Name}/$scheduled", out var topicBinding) &&
                !topicBinding.IsDeadLetter
                    ? topicBinding.RootQueue
                    : null,
            EntityKind.Subscription when !string.IsNullOrWhiteSpace(entity.Topic) =>
                host.Registry.TryGet($"{entity.Topic}/Subscriptions/{entity.Name}", out var subscriptionBinding) &&
                !subscriptionBinding.IsDeadLetter
                    ? subscriptionBinding.RootQueue
                    : null,
            _ => throw Invalid()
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
            throw new ManagementException(IsBusy(ex) ? ManagementError.Busy : ManagementError.Unavailable,
                "Cannot access broker storage.");
        }
    }

    private static ManagementException Invalid() => new(ManagementError.InvalidRequest, "Invalid Explorer query.");

    private static bool IsBusy(SqliteException exception) => exception.SqliteErrorCode is 5 or 6;

    internal QueueLockScope LockForwardingClosure(MessageQueue root)
    {
        if (!root.RequiresForwardingClosure)
        {
            var scope = MessageQueue.AcquireLock(root);
            if (!root.RequiresForwardingClosure)
            {
                return scope;
            }

            scope.Dispose();
        }

        return LockForwardingClosure([(root, null)]);
    }

    private QueueLockScope LockForwardingClosure(
        IEnumerable<(MessageQueue Queue, QueueOptions? Override)> roots)
    {
        var rootList = roots.ToArray();
        while (true)
        {
            var preview = CollectForwardingClosure(rootList);
            var scope = MessageQueue.AcquireLocks(preview);
            var verified = CollectForwardingClosure(rootList);
            if (verified.All(scope.Contains))
            {
                return scope;
            }

            scope.Dispose();
        }
    }

    private HashSet<MessageQueue> CollectForwardingClosure(
        IEnumerable<(MessageQueue Queue, QueueOptions? Override)> roots)
    {
        var closure = new HashSet<MessageQueue>(ReferenceEqualityComparer.Instance);
        var pending = new Stack<(MessageQueue Queue, QueueOptions? Override)>();
        foreach (var root in roots)
        {
            pending.Push(root);
        }

        var seen = new HashSet<MessageQueue>(ReferenceEqualityComparer.Instance);
        while (pending.Count > 0)
        {
            var (queue, overridden) = pending.Pop();
            var family = queue.RootQueue;
            if (!seen.Add(family))
            {
                continue;
            }

            closure.Add(family);
            var options = overridden ?? family.Options;
            EnqueueTarget(options.ForwardTo);
            EnqueueTarget(options.ForwardDeadLetteredMessagesTo);
        }

        return closure;

        void EnqueueTarget(string? target)
        {
            if (string.IsNullOrEmpty(target))
            {
                return;
            }

            if (host.Registry.TryGet(target, out var binding) && !binding.IsDeadLetter && binding.AllowSend)
            {
                pending.Push((binding.RootQueue, null));
            }
        }
    }
}
