using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Framing;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Filters;
using ServiceBusLite.Broker.Routing;
using ServiceBusLite.Native.Transport;

namespace ServiceBusLite.Native.Routing;

/// <summary>
/// Native topic runtime: topic metadata events, subscription queues, topic routing,
/// scheduling, duplicate detection and local queue/topic forwarding helpers.
/// Queue metadata events are owned by the queue lifecycle host; this type only
/// handles <see cref="QueueMetadataStore.TopicAdded"/>, topic updates and removals.
/// </summary>
internal sealed partial class NativeRouting : IDisposable
{
    internal const string EntityDisabledCondition = "com.microsoft:entity-disabled";

    private readonly QueueMetadataStore _metadata;
    private readonly NativeEntityRegistry _registry;
    private readonly SqliteQueueStore? _sharedStorage;
    private readonly TimeProvider _time;
    private readonly SqlOptions _sqlOptions;
    private readonly Lock _topologySync;
    private readonly Broker.Diagnostics.MessageFlowTracker? _flowTracker;
    private volatile Dictionary<string, NativeTopicRuntime> _topics =
        [with(StringComparer.OrdinalIgnoreCase)];
    private readonly Action<TopicMetadata> _topicAddedHandler;
    private readonly Action<string> _topicRemovedHandler;
    private readonly Action<TopicMetadata, Action> _topicUpdatedHandler;
    private readonly Func<string, Func<bool>, bool> _topicRemoveHandler;
    private readonly bool _ownsStorage;
    private volatile bool _disposed;

    internal NativeRouting(
        QueueMetadataStore metadata,
        NativeEntityRegistry registry,
        SqliteQueueStore? sharedStorage,
        TimeProvider? timeProvider = null,
        SqlOptions? sqlOptions = null,
        Broker.Diagnostics.MessageFlowTracker? flowTracker = null)
        : this(metadata, registry, sharedStorage, timeProvider, sqlOptions, ownsStorage: false, flowTracker)
    {
    }

    internal NativeRouting(
        QueueMetadataStore metadata,
        NativeEntityRegistry registry,
        string databasePath,
        TimeProvider? timeProvider = null,
        SqlOptions? sqlOptions = null,
        Broker.Diagnostics.MessageFlowTracker? flowTracker = null)
        : this(
            metadata,
            registry,
            CreateSharedStorage(metadata, databasePath),
            timeProvider,
            sqlOptions,
            ownsStorage: true,
            flowTracker)
    {
    }

    private NativeRouting(
        QueueMetadataStore metadata,
        NativeEntityRegistry registry,
        SqliteQueueStore? sharedStorage,
        TimeProvider? timeProvider,
        SqlOptions? sqlOptions,
        bool ownsStorage,
        Broker.Diagnostics.MessageFlowTracker? flowTracker = null)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        ArgumentNullException.ThrowIfNull(registry);
        _metadata = metadata;
        _registry = registry;
        _sharedStorage = sharedStorage;
        _time = timeProvider ?? TimeProvider.System;
        _sqlOptions = sqlOptions ?? metadata.SqlOptions;
        _topologySync = metadata.QueueSync;
        _ownsStorage = ownsStorage;
        _flowTracker = flowTracker;
        _topicAddedHandler = AddTopic;
        _topicRemovedHandler = RemoveTopicAfterEvent;
        _topicUpdatedHandler = UpdateTopic;
        _topicRemoveHandler = RemoveLiveTopic;

        try
        {
            foreach (TopicMetadata topic in metadata.GetTopics())
            {
                RegisterTopic(topic);
            }
        }
        catch
        {
            foreach (NativeTopicRuntime topic in _topics.Values.ToArray())
            {
                RemoveRuntime(topic, commit: static () => true);
            }

            if (_ownsStorage)
            {
                _sharedStorage?.Dispose();
            }

            throw;
        }

        metadata.TopicAdded += _topicAddedHandler;
        metadata.TopicRemoved += _topicRemovedHandler;
        metadata.UpdateLiveTopic = _topicUpdatedHandler;
        metadata.RemoveLiveTopic = _topicRemoveHandler;
        metadata.BeginReload = () => new ReloadScope(this);
    }

    internal int TopicCount => _topics.Count;

    internal bool TryGetTopic(string name, out NativeTopicRuntime runtime)
    {
        runtime = null!;
        if (string.IsNullOrWhiteSpace(name))
        {
            return false;
        }

        return _topics.TryGetValue(name, out runtime!);
    }

    internal IReadOnlyList<NativeTopicRuntime> GetTopics()
    {
        return [.. _topics.Values.OrderBy(topic => topic.Name, StringComparer.OrdinalIgnoreCase)];
    }

    internal PublisherLockScope AcquirePublisherLocks()
    {
        IReadOnlyList<NativeTopicRuntime> topics = GetTopics();
        if (topics.Count == 0)
        {
            return new PublisherLockScope([]);
        }

        var locks = new Lock[topics.Count];
        int entered = 0;
        try
        {
            for (int i = 0; i < topics.Count; i++)
            {
                Lock sync = topics[i].Publisher.SyncRoot;
                sync.Enter();
                locks[entered++] = sync;
            }

            return new PublisherLockScope(locks);
        }
        catch
        {
            for (int i = entered - 1; i >= 0; i--)
            {
                locks[i].Exit();
            }

            throw;
        }
    }

    internal readonly struct PublisherLockScope(Lock[] locks) : IDisposable
    {
        public void Dispose()
        {
            for (int i = locks.Length - 1; i >= 0; i--)
            {
                locks[i].Exit();
            }
        }
    }

    internal void ClearRuntimeForRestore()
    {
        lock (_topologySync)
        {
            foreach (NativeTopicRuntime topic in _topics.Values)
            {
                topic.Publisher.MarkDeleted();
                topic.Scheduled.ScheduleChanged = null;
            }

            _topics = [with(StringComparer.OrdinalIgnoreCase)];
            _registry.RoutingVersion.Bump();
        }
    }

    internal void RegisterAllTopicsForRestore(IReadOnlyDictionary<string, MessageQueueSnapshot> states)
    {
        lock (_topologySync)
        {
            foreach (TopicMetadata topic in _metadata.GetTopics())
            {
                RegisterTopic(topic, states);
            }

            if (_started)
            {
                RescheduleTopicScheduler();
            }
        }
    }

    internal NativeTopicRuntime GetTopic(string name) =>
        TryGetTopic(name, out NativeTopicRuntime runtime)
            ? runtime
            : throw new KeyNotFoundException($"Topic '{name}' was not found.");

    private static SqliteQueueStore CreateSharedStorage(QueueMetadataStore metadata, string databasePath)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(databasePath);
        return new SqliteQueueStore(databasePath, metadata.SqliteSynchronous);
    }

    private void AddTopic(TopicMetadata metadata)
    {
        lock (_topologySync)
        {
            RegisterTopic(metadata);
        }

        if (_started)
        {
            RescheduleTopicScheduler();
        }
    }

    private void RegisterTopic(
        TopicMetadata metadata,
        IReadOnlyDictionary<string, MessageQueueSnapshot>? restoreStates = null)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        TopicConfiguration configuration = metadata.Configuration;
        var routes = BuildSubscriptionDefinitions(configuration, _sqlOptions);
        var subscriptions = new Dictionary<string, MessageQueue>(StringComparer.OrdinalIgnoreCase);
        var registrations = new List<(string Name, long Generation)>();
        MessageQueue? scheduled = null;
        try
        {
            foreach ((SubscriptionConfiguration subscription, SubscriptionRouter router) in routes)
            {
                string queueName = SubscriptionQueueName(configuration.Name, subscription.Name);
                var queue = CreateQueue(
                    queueName,
                    GetSubscriptionQueueOptions(configuration, subscription),
                    loadFromStore: true);
                if (_metadata.GetSubscriptionLastActivity(configuration.Name, subscription.Name) is { } subActivity)
                {
                    queue.SeedLastActivity(subActivity);
                    queue.MarkActivityFlushed(subActivity.ToUniversalTime().UtcTicks);
                }
                _metadata.ConfigureActivity(queue, configuration.Name, subscription: subscription.Name,
                    topicIdle: configuration.Properties.AutoDeleteOnIdle, exempt: metadata.IsConfigurationOwned);
                subscriptions.Add(subscription.Name, queue);
                _reload?.LockQueue(queue);
                var binding = _registry.Register(queueName, queue, allowSend: false);
                registrations.Add((queueName, binding.Generation));
                ApplyRestoredState(queue, restoreStates);
            }

            scheduled = CreateQueue(
                ScheduledQueueName(configuration.Name),
                GetTopicScheduledOptions(configuration),
                loadFromStore: true,
                topicName: configuration.Name);
            if (_metadata.GetTopicLastActivity(configuration.Name) is { } topicActivity)
            {
                scheduled.SeedLastActivity(topicActivity);
                scheduled.MarkActivityFlushed(topicActivity.ToUniversalTime().UtcTicks);
            }
            _metadata.ConfigureActivity(scheduled, configuration.Name, topic: true, exempt: metadata.IsConfigurationOwned);
            scheduled.ScheduleChanged = RescheduleTopicScheduler;
            _reload?.LockQueue(scheduled);
            var topicBinding = _registry.Register(configuration.Name, scheduled, allowSend: true);
            registrations.Add((configuration.Name, topicBinding.Generation));
            ApplyRestoredState(scheduled, restoreStates);

            var publisher = new NativeTopicPublisher(
                configuration.Name,
                scheduled,
                subscriptions,
                routes,
                configuration,
                _sqlOptions,
                _registry.RoutingVersion);
            var runtime = new NativeTopicRuntime(
                configuration,
                metadata.IsConfigurationOwned,
                subscriptions,
                scheduled,
                publisher);
            _reload?.LockPublisher(publisher);
            var updated = new Dictionary<string, NativeTopicRuntime>(_topics, StringComparer.OrdinalIgnoreCase)
            {
                [configuration.Name] = runtime
            };
            _topics = updated;
            _registry.RoutingVersion.Bump();
        }
        catch
        {
            if (scheduled is not null)
            {
                scheduled.ScheduleChanged = null;
                scheduled.Dispose();
            }

            foreach (MessageQueue queue in subscriptions.Values)
            {
                queue.Dispose();
            }

            // A failed registration can normalize to an existing binding. Only
            // undo generations actually registered by this attempt.
            foreach (var (name, generation) in registrations)
            {
                _registry.Delete(name, generation);
            }

            throw;
        }
    }

    private static List<(SubscriptionConfiguration Subscription, SubscriptionRouter Router)>
        BuildSubscriptionDefinitions(TopicConfiguration configuration, SqlOptions sqlOptions)
    {
        var result = new List<(SubscriptionConfiguration, SubscriptionRouter)>(configuration.Subscriptions.Count);
        foreach (SubscriptionConfiguration subscription in configuration.Subscriptions)
        {
            var router = SubscriptionRouter.FromConfiguration(subscription, sqlOptions);
            result.Add((subscription, router));
        }

        return result;
    }

    private void UpdateTopic(TopicMetadata metadata, Action commit)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        ArgumentNullException.ThrowIfNull(commit);
        lock (_topologySync)
        {
            if (!_topics.TryGetValue(metadata.Name, out NativeTopicRuntime? existing))
            {
                throw new KeyNotFoundException($"Topic '{metadata.Name}' is not live.");
            }

            TopicConfiguration configuration = metadata.Configuration;
            var subscriptions = new Dictionary<string, MessageQueue>(StringComparer.OrdinalIgnoreCase);
            var added = new List<(MessageQueue Queue, long Generation)>();
            try
            {
                foreach (SubscriptionConfiguration subscription in configuration.Subscriptions)
                {
                    string queueName = SubscriptionQueueName(configuration.Name, subscription.Name);
                    if (existing.Subscriptions.TryGetValue(subscription.Name, out MessageQueue? queue))
                    {
                        subscriptions.Add(subscription.Name, queue);
                        continue;
                    }

                    queue = CreateQueue(
                        queueName,
                        GetSubscriptionQueueOptions(configuration, subscription),
                        loadFromStore: false);
                    try
                    {
                        _reload?.LockQueue(queue);
                        var binding = _registry.Register(queueName, queue, allowSend: false);
                        added.Add((queue, binding.Generation));
                    }
                    catch
                    {
                        queue.Dispose();
                        throw;
                    }

                    subscriptions.Add(subscription.Name, queue);
                }

                var roots = new List<(MessageQueue Queue, QueueOptions? Override)>
                {
                    (existing.Scheduled, GetTopicScheduledOptions(configuration)),
                    (existing.Scheduled, null)
                };
                foreach (MessageQueue queue in existing.Subscriptions.Values)
                {
                    roots.Add((queue, null));
                }

                foreach (SubscriptionConfiguration subscription in configuration.Subscriptions)
                {
                    roots.Add((subscriptions[subscription.Name], GetSubscriptionQueueOptions(configuration, subscription)));
                }

                List<string>? deletedSubscriptions = null;
                lock (existing.Publisher.SyncRoot)
                {
                    using QueueLockScope queueScope = LockForwardingClosure(roots);
                    _reload?.Undo.Add(existing.Publisher.CaptureConfiguration());
                    existing.Publisher.UpdateConfiguration(
                        configuration,
                        subscriptions,
                        commit,
                        _sqlOptions);
                    bool topicPropsChanged = existing.Configuration.Properties != configuration.Properties;
                    if (topicPropsChanged)
                    {
                        UpdateQueueOptionsLocked(existing.Scheduled, GetTopicScheduledOptions(configuration));
                        _metadata.ConfigureActivity(existing.Scheduled, configuration.Name, topic: true, exempt: metadata.IsConfigurationOwned);
                    }

                    Dictionary<string, SubscriptionConfiguration>? previousSubConfigs = null;
                    if (!topicPropsChanged && existing.Configuration.Subscriptions.Count > 0)
                    {
                        previousSubConfigs = new Dictionary<string, SubscriptionConfiguration>(
                            existing.Configuration.Subscriptions.Count,
                            StringComparer.OrdinalIgnoreCase);
                        foreach (SubscriptionConfiguration prevSub in existing.Configuration.Subscriptions)
                        {
                            previousSubConfigs[prevSub.Name] = prevSub;
                        }
                    }

                    foreach (SubscriptionConfiguration subscription in configuration.Subscriptions)
                    {
                        if (existing.Subscriptions.TryGetValue(subscription.Name, out MessageQueue? queue))
                        {
                            bool subPropsChanged = topicPropsChanged ||
                                previousSubConfigs is null ||
                                !previousSubConfigs.TryGetValue(subscription.Name, out SubscriptionConfiguration? prevSub) ||
                                prevSub.Properties != subscription.Properties;
                            if (subPropsChanged)
                            {
                                UpdateQueueOptionsLocked(queue, GetSubscriptionQueueOptions(configuration, subscription));
                                _metadata.ConfigureActivity(queue, configuration.Name,
                                    subscription: subscription.Name, topicIdle: configuration.Properties.AutoDeleteOnIdle, exempt: metadata.IsConfigurationOwned);
                            }
                        }
                        else
                        {
                            _metadata.ConfigureActivity(subscriptions[subscription.Name], configuration.Name,
                                subscription: subscription.Name, topicIdle: configuration.Properties.AutoDeleteOnIdle, exempt: metadata.IsConfigurationOwned);
                        }
                    }

                    foreach (var removed in existing.Subscriptions
                                 .Where(pair => !subscriptions.ContainsKey(pair.Key)))
                    {
                        if (_reload is { } reload)
                        {
                            reload.RemovedSubscriptions.Add(removed.Value);
                        }
                        else
                        {
                            removed.Value.DeleteEntity(static () => true);
                            (deletedSubscriptions ??= []).Add(removed.Value.Name);
                        }
                    }

                    var updated = new Dictionary<string, NativeTopicRuntime>(_topics, StringComparer.OrdinalIgnoreCase)
                    {
                        [configuration.Name] = new NativeTopicRuntime(
                            configuration,
                            existing.IsConfigurationOwned,
                            subscriptions,
                            existing.Scheduled,
                            existing.Publisher)
                    };
                    _topics = updated;
                    _registry.RoutingVersion.Bump();
                }

                if (deletedSubscriptions is not null)
                {
                    foreach (string deletedName in deletedSubscriptions)
                    {
                        _registry.Delete(deletedName);
                    }
                }
            }
            catch
            {
                foreach (var (queue, generation) in added)
                {
                    queue.Dispose();
                    _registry.Delete(queue.Name, generation);
                }

                throw;
            }
        }
    }

    private void RemoveTopicAfterEvent(string name)
    {
        bool changed = false;
        lock (_topologySync)
        {
            if (_topics.TryGetValue(name, out NativeTopicRuntime? runtime))
            {
                RemoveRuntime(runtime, commit: static () => true);
                changed = true;
            }
        }

        if (changed && _started)
        {
            RescheduleTopicScheduler();
        }
    }

    private bool RemoveLiveTopic(string name, Func<bool> commitDeletion)
    {
        ArgumentNullException.ThrowIfNull(commitDeletion);
        lock (_topologySync)
        {
            if (!_topics.TryGetValue(name, out NativeTopicRuntime? topic))
            {
                return commitDeletion();
            }

            if (!RemoveRuntime(topic, commitDeletion))
            {
                return false;
            }
        }

        if (_started)
        {
            RescheduleTopicScheduler();
        }

        return true;
    }

    private bool RemoveRuntime(NativeTopicRuntime topic, Func<bool> commit)
    {
        string[] deletedNames;
        lock (topic.Publisher.SyncRoot)
        {
            using QueueLockScope scope = MessageQueue.AcquireLocks(
                [topic.Scheduled, .. topic.Subscriptions.Values]);
            if (!commit())
            {
                return false;
            }

            var updated = new Dictionary<string, NativeTopicRuntime>(_topics, StringComparer.OrdinalIgnoreCase);
            updated.Remove(topic.Name);
            _topics = updated;
            _registry.RoutingVersion.Bump();
            topic.Publisher.MarkDeleted();

            deletedNames = new string[topic.Subscriptions.Count + 1];
            int index = 0;
            deletedNames[index++] = topic.Name;
            foreach (MessageQueue queue in topic.Subscriptions.Values)
            {
                deletedNames[index++] = queue.Name;
                queue.DeleteEntity(static () => true);
            }

            topic.Scheduled.ScheduleChanged = null;
            topic.Scheduled.DeleteEntity(static () => true);
        }

        for (int i = 0; i < deletedNames.Length; i++)
        {
            _registry.Delete(deletedNames[i]);
        }

        return true;
    }

    private void DeleteSubscriptionQueue(MessageQueue queue)
    {
        queue.DeleteEntity(static () => true);
        _registry.Delete(queue.Name);
    }

    private void ApplyRestoredState(MessageQueue queue, IReadOnlyDictionary<string, MessageQueueSnapshot>? states)
    {
        if (states is null)
        {
            return;
        }

        ApplyOneRestoredState(queue, states);
        ApplyOneRestoredState(queue.DeadLetterQueue, states);
    }

    private void ApplyOneRestoredState(
        MessageQueue target,
        IReadOnlyDictionary<string, MessageQueueSnapshot> states)
    {
        if (!states.TryGetValue(target.StorageKey, out var state))
        {
            return;
        }

        if (_sharedStorage is null)
        {
            target.RestoreSnapshot(state);
        }
        else
        {
            target.SeedLastActivity(state.LastActivityUtc);
        }
    }

    private MessageQueue CreateQueue(
        string name,
        QueueOptions options,
        bool loadFromStore,
        string? topicName = null)
    {
        var queue = new MessageQueue(name, options, _sharedStorage, null, loadFromStore, _time)
        {
            History = _registry.History,
            FlowTracker = _flowTracker,
            TopicName = topicName,
            DeadLetterForwarder = TryForwardDeadLetter
        };
        queue.SetVersionedForwarder(ForwardQueueMessage, _registry.RoutingVersion);
        return queue;
    }

    internal static QueueOptions GetTopicScheduledOptions(TopicConfiguration topic)
    {
        ArgumentNullException.ThrowIfNull(topic);
        return new QueueOptions
        {
            Status = GetTopicBindingStatus(topic.Properties.Status),
            RequiresDuplicateDetection = topic.Properties.RequiresDuplicateDetection == true,
            DuplicateDetectionHistoryTimeWindow =
                topic.Properties.DuplicateDetectionHistoryTimeWindow ?? TimeSpan.FromMinutes(10),
            AutoDeleteOnIdle = topic.Properties.AutoDeleteOnIdle ?? TimeSpan.MaxValue
        };
    }

    // NativeEntityRegistry maps an entity name to a receive/send-capable MessageQueue.
    // Topic publishing shares the scheduled queue, so map active/send-enabled topic
    // statuses to ReceiveDisabled (send-only) to keep receiver links off the topic name.
    private static MessagingStatus GetTopicBindingStatus(MessagingStatus status) => status switch
    {
        MessagingStatus.Active or MessagingStatus.ReceiveDisabled => MessagingStatus.ReceiveDisabled,
        _ => MessagingStatus.Disabled
    };

    internal static QueueOptions GetSubscriptionQueueOptions(
        TopicConfiguration topic,
        SubscriptionConfiguration subscription)
    {
        ArgumentNullException.ThrowIfNull(topic);
        ArgumentNullException.ThrowIfNull(subscription);
        TimeSpan? ttl = subscription.Properties.DefaultMessageTimeToLive;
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
            ForwardDeadLetteredMessagesTo = subscription.Properties.ForwardDeadLetteredMessagesTo,
            AutoDeleteOnIdle = subscription.Properties.AutoDeleteOnIdle ?? TimeSpan.MaxValue
        };
    }

    private static string SubscriptionQueueName(string topicName, string subscriptionName) =>
        $"{topicName}/Subscriptions/{subscriptionName}";

    private static string ScheduledQueueName(string topicName) => $"{topicName}/$scheduled";

    private void UpdateQueueOptionsLocked(MessageQueue queue, QueueOptions options)
    {
        if (_reload is { } reload)
        {
            reload.StageOptions(queue, options);
            return;
        }

        string? previousForwardTo = queue.Options.ForwardTo;
        queue.UpdateOptions(options);
        if (!string.Equals(previousForwardTo, queue.Options.ForwardTo, StringComparison.OrdinalIgnoreCase))
        {
            DrainForwardingSafely(queue);
        }
    }

    internal static AmqpException DisabledException() => new(new Error
    {
        Condition = EntityDisabledCondition,
        Description = "The messaging entity is disabled for this operation."
    });

    internal static Error DisabledError() => new()
    {
        Condition = EntityDisabledCondition,
        Description = "The messaging entity is disabled for this operation."
    };

    internal static AmqpException NotFoundException(string? entityName = null) =>
        new(AmqpErrorCode.NotFound, string.IsNullOrWhiteSpace(entityName)
            ? "The messaging entity could not be found."
            : $"The messaging entity '{entityName}' could not be found.");

    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        lock (_topologySync)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            _metadata.TopicAdded -= _topicAddedHandler;
            _metadata.TopicRemoved -= _topicRemovedHandler;
            _metadata.UpdateLiveTopic = null;
            _metadata.RemoveLiveTopic = null;
            _metadata.BeginReload = null;
            StopSchedulerLocked();
            foreach (NativeTopicRuntime topic in _topics.Values.ToArray())
            {
                string[] deletedNames;
                lock (topic.Publisher.SyncRoot)
                {
                    topic.Publisher.MarkDeleted();
                    deletedNames = new string[topic.Subscriptions.Count + 1];
                    int index = 0;
                    deletedNames[index++] = topic.Name;
                    foreach (MessageQueue queue in topic.Subscriptions.Values)
                    {
                        deletedNames[index++] = queue.Name;
                        queue.Dispose();
                    }

                    topic.Scheduled.ScheduleChanged = null;
                    topic.Scheduled.Dispose();
                }

                for (int i = 0; i < deletedNames.Length; i++)
                {
                    _registry.Delete(deletedNames[i]);
                }
            }

            _topics = [with(StringComparer.OrdinalIgnoreCase)];
            _registry.RoutingVersion.Bump();
            if (_ownsStorage)
            {
                _sharedStorage?.Dispose();
            }
        }
    }
}

internal sealed class NativeTopicRuntime
{
    internal NativeTopicRuntime(
        TopicConfiguration configuration,
        bool isConfigurationOwned,
        IReadOnlyDictionary<string, MessageQueue> subscriptions,
        MessageQueue scheduled,
        NativeTopicPublisher publisher)
    {
        Configuration = configuration;
        IsConfigurationOwned = isConfigurationOwned;
        Subscriptions = subscriptions;
        Scheduled = scheduled;
        Publisher = publisher;
    }

    internal TopicConfiguration Configuration { get; }

    internal bool IsConfigurationOwned { get; }

    internal string Name => Configuration.Name;

    internal IReadOnlyDictionary<string, MessageQueue> Subscriptions { get; }

    internal MessageQueue Scheduled { get; }

    internal NativeTopicPublisher Publisher { get; }
}
