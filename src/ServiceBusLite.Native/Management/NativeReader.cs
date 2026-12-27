using System.Reflection;
using Microsoft.Azure.Amqp;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Filters;
using ServiceBusLite.Management;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.Diagnostics;
using ServiceBusLite.Native.Routing;
using ServiceBusLite.Native.Transport;

namespace ServiceBusLite;

internal sealed partial class NativeReader(
    AmqpHost host,
    QueueMetadataStore store,
    TimeProvider clock,
    bool? configFile
)
    : IManagementReader,
        IMessageSender,
        IManagementReceiver,
        IMessageRemoval,
        IRedrive,
        IRoutingPreview,
        IActivityReader,
        IActivityCapture,
        IMetricReader,
        ISnapshotManager
{
    private static readonly string BrokerVersion = typeof(NativeReader)
        .Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()
        ?.InformationalVersion.Split('+')[0]
        ?? "unknown";

    public Task<BrokerSummary> GetBrokerAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(
            new BrokerSummary(
                host.IsReady,
                BrokerVersion,
                store.DatabasePath is null ? "in-memory" : "SQLite",
                host.StartedAt,
                host.LocalAmqpPort,
                configFile,
                store.SqlOptions.MaxLength,
                store.SqlOptions.MaxExpressions,
                host.LocalAdministration?.Port,
                host.LocalAdministration?.Scheme == Uri.UriSchemeHttps,
                host.ClockMode,
                clock.GetUtcNow()
            )
        );
    }

    public Task<EntityPage> ListEntitiesAsync(
        EntityQuery query,
        CancellationToken cancellationToken
    )
    {
        if (
            query is null
            || query.Limit is < 1 or > 100
            || !Enum.IsDefined(query.Kind)
            || (
                query.Kind == EntityKind.Subscription
                    ? query.Parent?.Kind != EntityKind.Topic
                    : query.Parent != null
            )
        )
        {
            throw Invalid();
        }

        var page = WithBroker(
            () =>
            {
                IEnumerable<EntitySummary> entities;
                if (query.Parent is { } parent)
                {
                    var topic = ResolveTopic(parent);
                    entities = topic.Configuration.Subscriptions.Select(subscription =>
                        DescribeSubscription(topic, subscription)
                    );
                }
                else if (query.Kind == EntityKind.Topic)
                {
                    entities = store.GetTopics().Select(DescribeTopic);
                }
                else
                {
                    entities = host
                        .Registry.Snapshot()
                        .Where(binding =>
                            binding.AllowSend
                            && !binding.IsDeadLetter
                            && binding.RootQueue.TopicName is null
                        )
                        .Select(binding =>
                            Describe(binding.RootQueue, binding.RootQueue.Name, null, false)
                        );
                }

                return entities
                    .Where(e =>
                        (
                            query.ExactName
                                ? e.Id.Name.Equals(query.Search, StringComparison.OrdinalIgnoreCase)
                                : e.Id.Name.Contains(
                                    query.Search ?? "",
                                    StringComparison.OrdinalIgnoreCase
                                )
                        )
                        && StringComparer.OrdinalIgnoreCase.Compare(e.Id.Name, query.Continuation)
                            > 0
                    )
                    .OrderBy(e => e.Id.Name, StringComparer.OrdinalIgnoreCase)
                    .Take(query.Limit + 1)
                    .ToArray();
            },
            cancellationToken
        );
        return Task.FromResult(
            page.Length <= query.Limit
                ? new EntityPage(page)
                : new EntityPage(page[..^1], page[^2].Id.Name)
        );
    }

    private EntitySummary DescribeTopic(TopicMetadata topic)
    {
        var configuration = topic.Configuration;
        var scheduled = FindScheduled(configuration.Name);
        var instanceId = scheduled?.RootQueue.InstanceId ?? Guid.Empty;
        var canSend = scheduled is { } binding
            ? binding.RootQueue.CanSend
            : configuration.Properties.Status
                is MessagingStatus.Active
                    or MessagingStatus.ReceiveDisabled;
        var readOnly = store.IsConfigurationReadOnly(topic);
        return new(
            new EntityId(EntityKind.Topic, configuration.Name, instanceId),
            readOnly,
            !readOnly,
            CanSend: canSend,
            CanReceive: false,
            new(
                configuration.Properties.DefaultMessageTimeToLive,
                Status: configuration.Properties.Status.ToString()
            )
        );
    }

    private EntitySummary DescribeSubscription(
        TopicMetadata topic,
        SubscriptionConfiguration subscription
    )
    {
        var path = $"{topic.Configuration.Name}/Subscriptions/{subscription.Name}";
        var readOnly = store.IsConfigurationReadOnly(topic);
        if (host.Registry.TryGet(path, out var binding) && !binding.IsDeadLetter)
        {
            return Describe(
                binding.RootQueue,
                subscription.Name,
                topic.Configuration.Name,
                readOnly
            );
        }

        var options = SubscriptionOptions(topic.Configuration, subscription);
        var id = new EntityId(
            EntityKind.Subscription,
            subscription.Name,
            Guid.Empty,
            topic.Configuration.Name
        );
        return new(
            id,
            readOnly,
            !readOnly,
            CanSend: false,
            CanReceive: options.Status is MessagingStatus.Active or MessagingStatus.SendDisabled,
            new(
                options.DefaultTimeToLive,
                options.MaxDeliveryCount,
                options.LockDuration,
                options.DeadLetterOnExpiration,
                Status: options.Status.ToString()
            ),
            RequiresSession: options.RequiresSession,
            ForwardTo: options.ForwardTo,
            ForwardDeadLetteredMessagesTo: options.ForwardDeadLetteredMessagesTo
        );
    }

    private static QueueOptions SubscriptionOptions(
        TopicConfiguration topic,
        SubscriptionConfiguration subscription
    )
    {
        var ttl = subscription.Properties.DefaultMessageTimeToLive;
        if (
            topic.Properties.DefaultMessageTimeToLive is { } topicTtl
            && (ttl is null || topicTtl < ttl.Value)
        )
        {
            ttl = topicTtl;
        }

        return new QueueOptions
        {
            DefaultTimeToLive = ttl,
            Status = subscription.Properties.Status,
            MaxDeliveryCount = subscription.Properties.MaxDeliveryCount ?? 10,
            LockDuration = subscription.Properties.LockDuration ?? TimeSpan.FromMinutes(1),
            DeadLetterOnExpiration = subscription.Properties.DeadLetteringOnMessageExpiration
                ?? false,
            RequiresSession = subscription.Properties.RequiresSession ?? false,
            ForwardTo = subscription.Properties.ForwardTo,
            ForwardDeadLetteredMessagesTo = subscription.Properties.ForwardDeadLetteredMessagesTo,
        };
    }

    private TopicMetadata ResolveTopic(EntityId entity)
    {
        if (
            entity is null
            || entity.Kind != EntityKind.Topic
            || entity.Topic is not null
            || string.IsNullOrWhiteSpace(entity.Name)
        )
        {
            throw Invalid();
        }

        var topic = store.GetTopic(entity.Name) ?? throw Stale();
        var scheduled = FindScheduled(topic.Configuration.Name);
        var instanceId = scheduled?.RootQueue.InstanceId ?? Guid.Empty;
        if (instanceId != entity.InstanceId)
        {
            throw Stale();
        }

        return topic;
    }

    private NativeEntityBinding? FindScheduled(string topicName) =>
        host.Registry.TryGet(topicName, out var binding)
        && !binding.IsDeadLetter
        && binding.RootQueue.TopicName is not null
            ? binding
            : null;

    private static EntitySummary Describe(
        MessageQueue queue,
        string name,
        string? topic,
        bool owned
    )
    {
        var options = queue.Options;
        var id = new EntityId(
            topic is null ? EntityKind.Queue : EntityKind.Subscription,
            name,
            queue.InstanceId,
            topic
        );
        return new(
            id,
            owned,
            !owned,
            CanSend: topic is null && queue.CanSend,
            CanReceive: queue.CanReceive,
            new(
                options.DefaultTimeToLive,
                options.MaxDeliveryCount,
                options.LockDuration,
                options.DeadLetterOnExpiration,
                Status: options.Status.ToString()
            ),
            RequiresSession: options.RequiresSession,
            ForwardTo: options.ForwardTo,
            ForwardDeadLetteredMessagesTo: options.ForwardDeadLetteredMessagesTo
        );
    }

    public Task<MessageCounts> GetCountsAsync(
        EntityId entity,
        CancellationToken cancellationToken
    ) =>
        Task.FromResult(
            WithBroker(
                () =>
                {
                    var queue = Resolve(entity);
                    QueueCounts counts;
                    int dead;
                    DateTimeOffset? oldestActive;
                    DateTimeOffset? lastSettled;
                    bool requiresSession;
                    string status;
                    using (var queueScope = LockForwardingClosure(queue))
                    {
                        try
                        {
                            counts = queue.Inspect(maxMessages: 0).Counts;
                            dead =
                                entity.Kind == EntityKind.Topic
                                    ? 0
                                    : queue.DeadLetterQueue.Inspect(maxMessages: 0).Counts.Total;
                            oldestActive =
                                entity.Kind == EntityKind.Topic
                                    ? null
                                    : queue.OldestActiveEnqueuedAtUtc;
                            lastSettled =
                                entity.Kind == EntityKind.Topic ? null : queue.LastSettledAtUtc;
                            requiresSession = queue.RequiresSession;
                            status = queue.Options.Status.ToString();
                        }
                        catch (ObjectDisposedException)
                        {
                            throw Stale();
                        }
                    }

                    var observedAt = clock.GetUtcNow();
                    if (entity.Kind == EntityKind.Topic)
                    {
                        return new MessageCounts(
                            counts.Active,
                            counts.Locked,
                            counts.Deferred,
                            counts.Scheduled,
                            dead,
                            observedAt,
                            Status: status
                        );
                    }

                    var receivers = host.Listener.GetReceiverSummary(queue.InstanceId);
                    return new MessageCounts(
                        counts.Active,
                        counts.Locked,
                        counts.Deferred,
                        counts.Scheduled,
                        dead,
                        observedAt,
                        AttachedReceivers: receivers.AttachedReceivers,
                        SessionReceivers: receivers.SessionReceivers,
                        AvailableCredit: receivers.AvailableCredit,
                        OldestActiveEnqueuedAt: oldestActive,
                        LastSettledAt: lastSettled,
                        RequiresSession: requiresSession,
                        Status: status
                    );
                },
                cancellationToken
            )
        );

    public Task<MessagePage> ListMessagesAsync(
        MessageQuery query,
        CancellationToken cancellationToken
    )
    {
        if (
            query is null
            || query.Limit is < 1 or > 100
            || query.FromSequence < 0
            || (query.State.HasValue && !Enum.IsDefined(query.State.Value))
        )
        {
            throw Invalid();
        }

        var snapshot = WithBroker(
            () =>
            {
                var queue = Resolve(query.Entity, query.Subqueue);
                using var queueScope = LockForwardingClosure(queue);
                try
                {
                    return queue.Inspect(
                        (MessageState?)query.State,
                        query.FromSequence,
                        query.Limit,
                        includePayload: false
                    );
                }
                catch (ObjectDisposedException)
                {
                    throw Stale();
                }
            },
            cancellationToken
        );
        var rows = snapshot.Messages.Select(row =>
            Summary(new(query.Entity, query.Subqueue, row.SequenceNumber), row)
        );
        return Task.FromResult(new MessagePage([.. rows], snapshot.NextSequenceNumber));
    }

    public Task<MessageDetail> GetMessageAsync(MessageKey key, CancellationToken cancellationToken)
    {
        if (key.SequenceNumber <= 0)
        {
            throw Invalid();
        }

        var row = WithBroker(
            () =>
            {
                var queue = Resolve(key.Entity, key.Subqueue);
                using var queueScope = LockForwardingClosure(queue);
                try
                {
                    return queue
                        .Inspect(
                            fromSequenceNumber: key.SequenceNumber,
                            maxMessages: 1,
                            exact: true
                        )
                        .Messages.SingleOrDefault();
                }
                catch (ObjectDisposedException)
                {
                    throw Stale();
                }
            },
            cancellationToken
        )
            ?? throw new ManagementException(
                ManagementError.NotFound,
                "Message no longer available."
            );
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(ManagementEnvelope.Decode(Summary(key, row), row));
    }

    private static MessageSummary Summary(MessageKey key, MessageSnapshot row) =>
        new(
            key,
            (DeliveryState)row.State,
            row.EnqueuedTime,
            row.DeliveryCount,
            row.PayloadSize,
            row.MessageId,
            row.CorrelationId,
            row.Subject,
            row.ContentType,
            row.ExpiresAt,
            row.LockedUntil,
            row.ScheduledFor,
            row.DeadLetterReason
        );

    public Task<SendResult> SendAsync(SendRequest request, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (request is null)
        {
            throw Invalid();
        }

        var target = request.Destination;
        using var operation = NativeTelemetry.StartOperation(
            "publish",
            deferTrace: true,
            targetKind: target?.Kind == EntityKind.Topic ? "topic" : "queue",
            targetIdentity: target?.Name
        );
        var message = EnsureMessageId(ManagementSend.Create(request));
        operation?.StartTrace(message);
        var result = WithBroker(
            () =>
            {
                var destination = request.Destination;
                if (destination.Kind == EntityKind.Topic)
                {
                    Resolve(destination);
                    if (
                        !host.Routing.TryGetTopic(destination.Name, out var runtime)
                        || runtime.Scheduled.InstanceId != destination.InstanceId
                    )
                    {
                        throw Stale();
                    }

                    lock (runtime.Publisher.SyncRoot)
                    {
                        return SendCore(destination, message, request, cancellationToken);
                    }
                }

                var queue = Resolve(destination);
                using var queueScope = LockForwardingClosure(queue);
                return SendCore(destination, message, request, cancellationToken);
            },
            cancellationToken
        );
        operation?.Succeed();
        return Task.FromResult(result);
    }

    private static Broker.Message EnsureMessageId(Broker.Message message) =>
        message.MessageId is not null
            ? message
            : CloneMessage(message, messageId: Guid.NewGuid().ToString("N"));

    private static Broker.Message CloneMessage(
        Broker.Message message,
        string? messageId = null,
        byte[]? diagnosticBody = null
    ) =>
        new()
        {
            PayloadMemory = message.PayloadMemory,
            MessageId = messageId ?? message.MessageId,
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
            DiagnosticBody = diagnosticBody ?? message.DiagnosticBody,
            DuplicateChecks = message.DuplicateChecks,
            FlowId = message.FlowId,
            FlowStarted = message.FlowStarted,
            BranchId = message.BranchId,
        };

    private SendResult SendCore(
        EntityId destination,
        Broker.Message message,
        SendRequest request,
        CancellationToken cancellationToken
    )
    {
        DateTimeOffset? scheduledFor = request.ScheduledFor is { } scheduled
            ? DateTimeOffset.FromUnixTimeMilliseconds(scheduled.ToUnixTimeMilliseconds())
            : null;
        var pending = Prepare(destination, message, scheduledFor);
        cancellationToken.ThrowIfCancellationRequested();
        if (scheduledFor is { } due && due <= clock.GetUtcNow())
        {
            throw new ManagementException(
                ManagementError.InvalidRequest,
                "Schedule must be in the future."
            );
        }

        using var scope = LockForwardingClosure(
            pending.Select(item => (item.Queue, (QueueOptions?)null))
        );
        var sequences = Commit(() => MessageQueue.EnqueueBatch(pending));
        var sequence = sequences.Length > 0 && sequences[0] > 0 ? sequences[0] : (long?)null;
        return new SendResult(
            message.MessageId!,
            destination.Kind == EntityKind.Queue || request.ScheduledFor is not null
                ? sequence
                : null
        );
    }

    private List<(
        MessageQueue Queue,
        Broker.Message Message,
        DateTimeOffset? ScheduledFor
    )> Prepare(EntityId destination, Broker.Message message, DateTimeOffset? scheduledFor)
    {
        if (
            PartitionKeyValidation.Exception(
                message.PartitionKey,
                message.SessionId,
                requireSessionMatch: true
            ) is
            { } partitionError
        )
        {
            throw new ManagementException(
                ManagementError.InvalidRequest,
                partitionError.Error.Description ?? "Invalid PartitionKey."
            );
        }

        var queue = Resolve(destination);
        if (destination.Kind == EntityKind.Subscription || !queue.CanSend)
        {
            throw new ManagementException(
                ManagementError.InvalidRequest,
                "Sending is disabled for this entity."
            );
        }

        if (
            destination.Kind == EntityKind.Queue
            && scheduledFor is not null
            && !string.IsNullOrEmpty(queue.Options.ForwardTo)
        )
        {
            throw new ManagementException(
                ManagementError.InvalidRequest,
                "Scheduling messages on a forwarding queue is not supported."
            );
        }
        if (
            destination.Kind == EntityKind.Queue
            && queue.RequiresSession
            && string.IsNullOrWhiteSpace(message.SessionId)
        )
        {
            throw new ManagementException(
                ManagementError.InvalidRequest,
                "Session ID is required for session-enabled queues."
            );
        }

        var pending =
            new List<(MessageQueue Queue, Broker.Message Message, DateTimeOffset? ScheduledFor)>();
        try
        {
            if (destination.Kind == EntityKind.Topic)
            {
                if (
                    !host.Routing.TryGetTopic(destination.Name, out var runtime)
                    || runtime.Scheduled.InstanceId != destination.InstanceId
                )
                {
                    throw Stale();
                }

                pending.AddRange(host.Routing.PrepareTransactionalSend(destination.Name, message));
            }
            else
            {
                pending.Add((queue, StoredQueueMessage(queue, message), scheduledFor));
            }

            return MessageQueue.ExpandForwarding(pending);
        }
        catch (AmqpException ex)
            when (ex.Error.Condition.ToString() == AmqpMessageCodec.SizeExceededCondition)
        {
            throw new ManagementException(
                ManagementError.InvalidRequest,
                "Encoded message exceeds 256 KiB."
            );
        }
        catch (AmqpException ex)
            when (ex.Error.Condition.ToString() == NativeRouting.EntityDisabledCondition)
        {
            throw new ManagementException(
                ManagementError.InvalidRequest,
                "Sending is disabled for this entity."
            );
        }
        catch (Exception ex)
            when (ex
                    is AmqpException
                        or InvalidDataException
                        or ArgumentException
                        or InvalidOperationException
                        or InvalidCastException
                        or OverflowException
                        or SqlParseException
            )
        {
            throw new ManagementException(
                ManagementError.InvalidRequest,
                "Cannot encode or route message."
            );
        }
    }

    internal static Broker.Message StoredQueueMessage(MessageQueue queue, Broker.Message message) =>
        queue.History is not { CaptureBodies: true } || message.DiagnosticBody is not null
            ? message
            : CloneMessage(message, diagnosticBody: ManagementEnvelope.CapturedBody(message));

    public Task CancelAsync(MessageKey key, CancellationToken cancellationToken)
    {
        if (
            key
            is not {
                Entity.Kind: EntityKind.Queue or EntityKind.Topic,
                Subqueue: Subqueue.Main,
                SequenceNumber: > 0
            }
        )
        {
            throw Invalid();
        }

        var cancelled = WithBroker(
            () =>
            {
                var queue = Resolve(key.Entity);
                using var queueScope = LockForwardingClosure(queue);
                if (!queue.CanSend)
                {
                    throw new ManagementException(
                        ManagementError.InvalidRequest,
                        "Scheduling is disabled for this entity."
                    );
                }

                if (key.Entity.Kind == EntityKind.Queue)
                {
                    return Commit(() => queue.CancelScheduled(key.SequenceNumber));
                }

                // CancelScheduled runs queue activation; only PublishDue may activate topic publications.
                bool Pending() =>
                    queue
                        .Inspect(
                            MessageState.Scheduled,
                            key.SequenceNumber,
                            maxMessages: 1,
                            exact: true,
                            includePayload: false
                        )
                        .Messages.Count != 0;
                if (!Pending())
                {
                    return false;
                }

                return Commit(() =>
                {
                    queue.CancelScheduledBatch([key.SequenceNumber]);
                    return !Pending();
                });
            },
            cancellationToken
        );
        if (!cancelled)
        {
            throw new ManagementException(
                ManagementError.NotFound,
                "Message is no longer scheduled."
            );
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
            throw new ManagementException(
                ManagementError.StaleTarget,
                "Entity changed. Refresh the entity list."
            );
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            throw new ManagementException(
                ManagementError.Uncertain,
                "Storage outcome unknown. Check the destination before retrying."
            );
        }
    }

    private static void RequireReceive(MessageQueue queue)
    {
        if (!queue.CanReceive)
        {
            throw new ManagementException(
                ManagementError.InvalidRequest,
                "Receiving is disabled for this entity."
            );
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
            EntityKind.Queue when entity.Topic is null => host.Registry.TryGet(
                entity.Name,
                out var queueBinding
            )
            && !queueBinding.IsDeadLetter
            && queueBinding.AllowSend
            && queueBinding.RootQueue.TopicName is null
                ? queueBinding.RootQueue
                : null,
            EntityKind.Topic when entity.Topic is null && subqueue == Subqueue.Main =>
                host.Registry.TryGet(entity.Name, out var topicBinding)
                && !topicBinding.IsDeadLetter
                && topicBinding.RootQueue.TopicName is not null
                    ? topicBinding.RootQueue
                    : null,
            EntityKind.Subscription when !string.IsNullOrWhiteSpace(entity.Topic) =>
                host.Registry.TryGet(
                    $"{entity.Topic}/Subscriptions/{entity.Name}",
                    out var subscriptionBinding
                ) && !subscriptionBinding.IsDeadLetter
                    ? subscriptionBinding.RootQueue
                    : null,
            _ => throw Invalid(),
        };
        if (queue is null || queue.InstanceId != entity.InstanceId)
        {
            throw new ManagementException(
                ManagementError.StaleTarget,
                "Entity changed. Refresh the entity list."
            );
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
            throw new ManagementException(
                IsBusy(ex) ? ManagementError.Busy : ManagementError.Unavailable,
                "Cannot access broker storage."
            );
        }
    }

    private static ManagementException Invalid() =>
        new(ManagementError.InvalidRequest, "Invalid Explorer query.");

    private static bool IsBusy(SqliteException exception) => exception.SqliteErrorCode is 5 or 6;

    internal QueueLockScope LockForwardingClosure(MessageQueue root) =>
        host.Routing.LockForwardingClosure(root);

    private QueueLockScope LockForwardingClosure(
        IEnumerable<(MessageQueue Queue, QueueOptions? Override)> roots
    ) => host.Routing.LockForwardingClosure(roots);
}
