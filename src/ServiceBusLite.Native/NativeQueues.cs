using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Native.Transport;
using ServiceBusLite.Native.Routing;

namespace ServiceBusLite.Native;

/// <summary>Owns queue generations and the shared durable store for one broker.</summary>
internal sealed class NativeQueues : IDisposable
{
    private static readonly TimeSpan MaxAutoDeleteTimerDelay = TimeSpan.FromDays(20);
    private static readonly TimeSpan BlockedAutoDeleteRetryDelay = TimeSpan.FromSeconds(1);

    private readonly QueueMetadataStore _metadata;
    private readonly TimeProvider _clock;
    private readonly Dictionary<string, NativeEntityBinding> _queues = [with(StringComparer.OrdinalIgnoreCase)];
    private readonly Lock _timerSync = new();
    private ITimer? _autoDeleteTimer;
    private volatile bool _autoDeleteStarted;
    private bool _disposed;

    internal NativeEntityRegistry Registry { get; }
    internal SqliteQueueStore? Storage { get; }
    internal NativeRouting Routing { get; private set; } = null!;
    internal Broker.Diagnostics.MessageFlowTracker? FlowTracker { get; }

    internal NativeQueues(QueueMetadataStore metadata, TimeProvider clock, bool enableFlowTracing = false)
    {
        _metadata = metadata;
        _clock = clock;
        Registry = new NativeEntityRegistry { History = new Broker.Diagnostics.DiagnosticHistory(timeProvider: clock) };
        FlowTracker = enableFlowTracing ? new Broker.Diagnostics.MessageFlowTracker(clock) : null;
        Storage = metadata.DatabasePath is { } path ? new SqliteQueueStore(path, metadata.SqliteSynchronous) : null;
        try
        {
            metadata.WithMetadataLock(() =>
            {
                if (metadata.RemoveLiveQueue is not null)
                {
                    throw new InvalidOperationException("This metadata store already has a broker.");
                }
                metadata.Clock = clock;
                metadata.EntityTouched = OnEntityTouched;
                Routing = new NativeRouting(metadata, Registry, Storage, clock, flowTracker: FlowTracker);
                foreach (var queue in metadata.GetAll())
                {
                    Add(queue);
                }
                Routing.DrainPendingForwarding(_queues.Values.Select(q => q.RootQueue));
                Routing.DrainPendingForwarding();
                metadata.Added += Add;
                metadata.Updated += Update;
                metadata.RemoveLiveQueue = Remove;
                metadata.ReadCounts = ReadCounts;
                metadata.ReadRuntimeState = ReadRuntimeState;
                return true;
            });
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    internal void StartAutoDelete()
    {
        if (_disposed || _autoDeleteStarted)
        {
            return;
        }

        _autoDeleteStarted = true;
        lock (_timerSync)
        {
            _autoDeleteTimer = _clock.CreateTimer(
                static state => ((NativeQueues)state!).OnAutoDeleteTimer(),
                this,
                Timeout.InfiniteTimeSpan,
                Timeout.InfiniteTimeSpan);
        }

        RunAutoDeleteSweep();
    }

    private void OnAutoDeleteTimer()
    {
        if (_disposed || !_autoDeleteStarted)
        {
            return;
        }

        try
        {
            RunAutoDeleteSweep();
        }
        catch (Exception ex) when (ex is Microsoft.Data.Sqlite.SqliteException or InvalidOperationException or ObjectDisposedException)
        {
            SetAutoDeleteTimer(BlockedAutoDeleteRetryDelay);
        }
    }

    private void OnEntityTouched(string name, string? subscription, DateTimeOffset timestamp)
    {
        if (subscription is not null)
        {
            if (Routing.TryGetTopic(name, out var topic) &&
                topic.Subscriptions.TryGetValue(subscription, out var subQueue))
            {
                subQueue.AdvanceActivity(timestamp.UtcTicks);
            }
        }
        else if (Registry.TryGet(name, out var binding))
        {
            binding.RootQueue.AdvanceActivity(timestamp.UtcTicks);
        }

        if (_autoDeleteStarted && !_disposed)
        {
            RescheduleAutoDeleteTimer();
        }
    }

    internal void RunAutoDeleteSweep()
    {
        if (_disposed)
        {
            return;
        }

        TimeSpan? nextDelay = null;
        _metadata.WithMetadataLock(() =>
        {
            if (_disposed)
            {
                nextDelay = null;
                return false;
            }

            lock (_metadata.QueueSync)
            {
                FlushActivityLocked();
                var deletedAny = true;
                while (deletedAny)
                {
                    deletedAny = false;
                    var now = _clock.GetUtcNow();

                    foreach (var topic in _metadata.GetTopics())
                    {
                        if (topic.IsConfigurationOwned || !Routing.TryGetTopic(topic.Name, out var runtime))
                        {
                            continue;
                        }

                        foreach (var subscription in topic.Configuration.Subscriptions.ToArray())
                        {
                            var window = subscription.Properties.AutoDeleteOnIdle;
                            if (!AutoDeleteOnIdlePolicy.IsEnabled(window) ||
                                !runtime.Subscriptions.TryGetValue(subscription.Name, out var subQueue) ||
                                subQueue.HasActiveLinks)
                            {
                                continue;
                            }

                            if (now - subQueue.LastActivityUtc >= window!.Value)
                            {
                                var subLast = subQueue.LastActivityUtc;
                                if (subLast > runtime.Scheduled.LastActivityUtc)
                                {
                                    runtime.Scheduled.RecordActivity(subLast);
                                }

                                if (_metadata.TryRemoveSubscription(topic.Name, subscription.Name, touchTopicActivity: false)
                                    == TopicMutationResult.Success)
                                {
                                    deletedAny = true;
                                }
                            }
                        }
                    }

                    foreach (var binding in _queues.Values.ToArray())
                    {
                        var queue = binding.RootQueue;
                        var window = queue.Options.AutoDeleteOnIdle;
                        if (!AutoDeleteOnIdlePolicy.IsEnabled(window) ||
                            queue.HasActiveLinks)
                        {
                            continue;
                        }

                        if (now - queue.LastActivityUtc >= window &&
                            !_metadata.HasInboundForwarding(queue.Name))
                        {
                            try
                            {
                                if (_metadata.TryRemove(queue.Name))
                                {
                                    deletedAny = true;
                                }
                            }
                            catch (InvalidOperationException)
                            {
                                // Forwarding reference added concurrently; retry on next sweep.
                            }
                        }
                    }

                    foreach (var topic in _metadata.GetTopics())
                    {
                        var window = topic.Configuration.Properties.AutoDeleteOnIdle;
                        if (topic.IsConfigurationOwned ||
                            !AutoDeleteOnIdlePolicy.IsEnabled(window) ||
                            !Routing.TryGetTopic(topic.Name, out var runtime) ||
                            runtime.Scheduled.HasActiveLinks ||
                            runtime.Subscriptions.Values.Any(sub => sub.HasActiveLinks))
                        {
                            continue;
                        }

                        var effectiveLastActivity = EffectiveTopicLastActivity(runtime);
                        if (now - effectiveLastActivity >= window!.Value &&
                            !_metadata.HasInboundForwarding(topic.Name))
                        {
                            try
                            {
                                if (_metadata.TryRemoveTopic(topic.Name) == TopicMutationResult.Success)
                                {
                                    deletedAny = true;
                                }
                            }
                            catch (InvalidOperationException)
                            {
                                // Forwarding reference added concurrently; retry on next sweep.
                            }
                        }
                    }
                }

                nextDelay = ComputeNextAutoDeleteDelayLocked(_clock.GetUtcNow());
            }

            return true;
        });

        if (_autoDeleteStarted && !_disposed)
        {
            SetAutoDeleteTimer(nextDelay ?? Timeout.InfiniteTimeSpan);
        }
    }

    private void FlushActivityLocked()
    {
        List<(string Name, long Ticks)>? dirtyQueues = null;
        List<(MessageQueue Queue, long Ticks)>? flushed = null;
        foreach (var binding in _queues.Values)
        {
            var queue = binding.RootQueue;
            if (!AutoDeleteOnIdlePolicy.IsEnabled(queue.Options.AutoDeleteOnIdle))
            {
                continue;
            }

            var ticks = queue.LastActivityUtc.UtcTicks;
            if (ticks <= queue.LastFlushedActivityTicks)
            {
                continue;
            }

            (dirtyQueues ??= []).Add((queue.Name, ticks));
            (flushed ??= []).Add((queue, ticks));
        }

        List<(string Name, long Ticks)>? dirtyTopics = null;
        List<(string TopicName, string SubscriptionName, long Ticks)>? dirtySubscriptions = null;
        foreach (var topic in _metadata.GetTopics())
        {
            if (topic.IsConfigurationOwned || !Routing.TryGetTopic(topic.Name, out var runtime))
            {
                continue;
            }

            if (AutoDeleteOnIdlePolicy.IsEnabled(topic.Configuration.Properties.AutoDeleteOnIdle))
            {
                var ticks = EffectiveTopicLastActivity(runtime).UtcTicks;
                if (ticks > runtime.Scheduled.LastFlushedActivityTicks)
                {
                    (dirtyTopics ??= []).Add((topic.Name, ticks));
                    (flushed ??= []).Add((runtime.Scheduled, ticks));
                }
            }

            foreach (var subscription in topic.Configuration.Subscriptions)
            {
                if (AutoDeleteOnIdlePolicy.IsEnabled(subscription.Properties.AutoDeleteOnIdle) &&
                    runtime.Subscriptions.TryGetValue(subscription.Name, out var subQueue))
                {
                    var ticks = subQueue.LastActivityUtc.UtcTicks;
                    if (ticks > subQueue.LastFlushedActivityTicks)
                    {
                        (dirtySubscriptions ??= []).Add((topic.Name, subscription.Name, ticks));
                        (flushed ??= []).Add((subQueue, ticks));
                    }
                }
            }
        }

        if (flushed is null)
        {
            return;
        }

        _metadata.FlushActivities(
            dirtyQueues ?? (IReadOnlyList<(string Name, long Ticks)>)[],
            dirtyTopics ?? (IReadOnlyList<(string Name, long Ticks)>)[],
            dirtySubscriptions ?? (IReadOnlyList<(string TopicName, string SubscriptionName, long Ticks)>)[]);

        for (var index = 0; index < flushed.Count; index++)
        {
            var (queue, ticks) = flushed[index];
            queue.MarkActivityFlushed(ticks);
        }
    }

    private static DateTimeOffset EffectiveTopicLastActivity(NativeTopicRuntime runtime)
    {
        var latest = runtime.Scheduled.LastActivityUtc;
        foreach (var subQueue in runtime.Subscriptions.Values)
        {
            var subLast = subQueue.LastActivityUtc;
            if (subLast > latest)
            {
                latest = subLast;
            }
        }

        return latest;
    }

    private TimeSpan? ComputeNextAutoDeleteDelayLocked(DateTimeOffset now)
    {
        TimeSpan? earliest = null;
        void Consider(DateTimeOffset lastActivity, TimeSpan window, bool blocked, string? target = null)
        {
            if (!AutoDeleteOnIdlePolicy.IsEnabled(window))
            {
                return;
            }

            TimeSpan remaining;
            if (window >= DateTimeOffset.MaxValue - lastActivity)
            {
                remaining = MaxAutoDeleteTimerDelay;
            }
            else
            {
                remaining = (lastActivity + window) - now;
            }
            if (remaining <= TimeSpan.Zero)
            {
                // Only expired queues and topics need the inbound check. Subscriptions cannot be targets.
                blocked = blocked || (target is not null && _metadata.HasInboundForwarding(target));
                remaining = blocked ? BlockedAutoDeleteRetryDelay : TimeSpan.Zero;
            }
            else if (remaining > MaxAutoDeleteTimerDelay)
            {
                remaining = MaxAutoDeleteTimerDelay;
            }

            if (earliest is null || remaining < earliest.Value)
            {
                earliest = remaining;
            }
        }

        foreach (var binding in _queues.Values)
        {
            var queue = binding.RootQueue;
            var window = queue.Options.AutoDeleteOnIdle;
            if (AutoDeleteOnIdlePolicy.IsEnabled(window))
            {
                Consider(queue.LastActivityUtc, window, queue.HasActiveLinks, queue.Name);
            }
        }

        foreach (var topic in _metadata.GetTopics())
        {
            if (topic.IsConfigurationOwned || !Routing.TryGetTopic(topic.Name, out var runtime))
            {
                continue;
            }

            var window = topic.Configuration.Properties.AutoDeleteOnIdle;
            if (AutoDeleteOnIdlePolicy.IsEnabled(window))
            {
                var topicBlocked = runtime.Scheduled.HasActiveLinks ||
                    runtime.Subscriptions.Values.Any(sub => sub.HasActiveLinks);
                Consider(EffectiveTopicLastActivity(runtime), window!.Value, topicBlocked, topic.Name);
            }

            foreach (var subscription in topic.Configuration.Subscriptions)
            {
                if (runtime.Subscriptions.TryGetValue(subscription.Name, out var subQueue))
                {
                    Consider(subQueue.LastActivityUtc,
                        subscription.Properties.AutoDeleteOnIdle ?? TimeSpan.MaxValue,
                        subQueue.HasActiveLinks);
                }
            }
        }

        return earliest;
    }

    private void RescheduleAfterCommit()
    {
        try
        {
            RescheduleAutoDeleteTimer();
        }
        catch (Microsoft.Data.Sqlite.SqliteException)
        {
            // A failed activity scan cannot undo a committed reload.
            SetAutoDeleteTimer(BlockedAutoDeleteRetryDelay);
        }
    }

    private void RescheduleAutoDeleteTimer()
    {
        if (Routing.ActiveReload is { } reload)
        {
            reload.Reschedule = RescheduleAfterCommit;
            return;
        }

        if (!_autoDeleteStarted || _disposed)
        {
            return;
        }

        // Match mutation and sweep order, including the topic lookup when queues have no idle policy.
        var nextDelay = _metadata.WithMetadataLock(() =>
        {
            lock (_metadata.QueueSync)
            {
                return _disposed ? null : ComputeNextAutoDeleteDelayLocked(_clock.GetUtcNow());
            }
        });

        SetAutoDeleteTimer(nextDelay ?? Timeout.InfiniteTimeSpan);
    }

    private void SetAutoDeleteTimer(TimeSpan delay)
    {
        lock (_timerSync)
        {
            if (_autoDeleteTimer is null || !_autoDeleteStarted || _disposed)
            {
                return;
            }

            try
            {
                _autoDeleteTimer.Change(delay, Timeout.InfiniteTimeSpan);
            }
            catch (ObjectDisposedException)
            {
            }
        }
    }

    private RuntimeCounts ReadCounts(string path)
    {
        if (!Registry.TryGet(path, out var binding))
        {
            return default;
        }
        var (main, dead, states) = binding.RootQueue.MetricDepth();
        return new RuntimeCounts(main, dead, states.Scheduled);
    }

    private EntityRuntimeState ReadRuntimeState(string name)
    {
        if (Routing.TryGetTopic(name, out var topic))
        {
            var (topicMain, topicDead, topicStates) = topic.Scheduled.MetricDepth();
            int main = topicMain;
            int dead = topicDead;
            int scheduled = topicStates.Scheduled;
            bool active = topic.Scheduled.HasActiveLinks;
            foreach (var subscription in topic.Subscriptions.Values)
            {
                var (subscriptionMain, subscriptionDead, subscriptionStates) = subscription.MetricDepth();
                main += subscriptionMain;
                dead += subscriptionDead;
                scheduled += subscriptionStates.Scheduled;
                active |= subscription.HasActiveLinks;
            }

            return new EntityRuntimeState(main, dead, scheduled, active);
        }

        if (Registry.TryGet(name, out var binding))
        {
            var (main, dead, states) = binding.RootQueue.MetricDepth();
            return new EntityRuntimeState(main, dead, states.Scheduled, binding.RootQueue.HasActiveLinks);
        }

        return default;
    }

    private void Add(QueueMetadata metadata) => AddCore(metadata, null);

    private void AddCore(QueueMetadata metadata, IReadOnlyDictionary<string, MessageQueueSnapshot>? restoreStates)
    {
        lock (_metadata.QueueSync)
        {
            QueueOptions options;
            try
            {
                options = QueueMetadataOptionsMapper.Parse(metadata.DescriptionXml);
            }
            catch (Exception ex) when (ex is System.Xml.XmlException or FormatException or OverflowException or ArgumentException)
            {
                // Early preview databases allowed unvalidated queue descriptions.
                Console.Error.WriteLine($"Queue '{metadata.Name}' has invalid stored delivery settings; using defaults.");
                options = new QueueOptions();
            }
            var queue = new MessageQueue(metadata.Name, options, Storage, sync: null, timeProvider: _clock)
            {
                History = Registry.History,
                FlowTracker = FlowTracker
            };
            if (_metadata.GetQueueLastActivity(metadata.Name) is { } lastActivity)
            {
                queue.SeedLastActivity(lastActivity);
                queue.MarkActivityFlushed(lastActivity.ToUniversalTime().UtcTicks);
            }
            _metadata.ConfigureActivity(queue, metadata.Name);
            Routing.ConfigureQueueForwarding(queue);
            try
            {
                ApplyRestoredState(queue, restoreStates);
                ApplyRestoredState(queue.DeadLetterQueue, restoreStates);
                Routing.ActiveReload?.LockQueue(queue);
                _queues.Add(metadata.Name, Registry.Register(metadata.Name, queue));
            }
            catch
            {
                queue.Dispose();
                throw;
            }
        }
        if (_autoDeleteStarted && !_disposed)
        {
            RescheduleAutoDeleteTimer();
        }
    }

    internal IReadOnlyList<MessageQueue> GetLiveRootQueues()
    {
        lock (_metadata.QueueSync)
        {
            var roots = new List<MessageQueue>();
            foreach (var binding in _queues.Values)
            {
                roots.Add(binding.RootQueue);
            }

            foreach (var topic in Routing.GetTopics())
            {
                roots.Add(topic.Scheduled);
                roots.AddRange(topic.Subscriptions.Values);
            }

            return roots;
        }
    }

    internal T WithStorageExclusive<T>(Func<T> action)
    {
        ArgumentNullException.ThrowIfNull(action);
        return Storage is { } storage ? storage.WithExclusive(action) : action();
    }

    /// <summary>
    /// Disposes the current runtime queues and clears routing, returning entity names for
    /// registry deletion after queue and publisher locks are released.
    /// </summary>
    internal string[] DisposeRuntimeForRestore(IReadOnlyList<MessageQueue> roots)
    {
        ArgumentNullException.ThrowIfNull(roots);
        lock (_metadata.QueueSync)
        {
            var names = Registry.Snapshot()
                .Select(binding => binding.EntityName)
                .Distinct(StringComparer.OrdinalIgnoreCase)
                .ToArray();
            foreach (var root in roots)
            {
                root.Dispose();
            }

            _queues.Clear();
            Routing.ClearRuntimeForRestore();
            return names;
        }
    }

    /// <summary>Rebuilds queues and topic runtimes from restored metadata and durable storage.</summary>
    internal void RebuildRuntimeAfterRestore(IReadOnlyDictionary<string, MessageQueueSnapshot> restoreStates)
    {
        ArgumentNullException.ThrowIfNull(restoreStates);
        lock (_metadata.QueueSync)
        {
            Routing.RegisterAllTopicsForRestore(restoreStates);
            foreach (var queue in _metadata.GetAll())
            {
                AddCore(queue, restoreStates);
            }
        }

        if (_autoDeleteStarted && !_disposed)
        {
            RescheduleAutoDeleteTimer();
        }
    }

    private void ApplyRestoredState(MessageQueue queue, IReadOnlyDictionary<string, MessageQueueSnapshot>? states)
    {
        if (states is null || !states.TryGetValue(queue.StorageKey, out var state))
        {
            return;
        }

        if (Storage is null)
        {
            queue.RestoreSnapshot(state);
        }
        else
        {
            queue.SeedLastActivity(state.LastActivityUtc);
        }
    }

    private void Update(QueueMetadata metadata)
    {
        lock (_metadata.QueueSync)
        {
            var binding = _queues[metadata.Name];
            var previous = binding.RootQueue.Options.Status;
            Routing.UpdateQueueOptions(binding.RootQueue, QueueMetadataOptionsMapper.Parse(metadata.DescriptionXml));
            Registry.NotifyUpdated(binding, previous);
        }
        if (_autoDeleteStarted && !_disposed)
        {
            RescheduleAutoDeleteTimer();
        }
    }

    private bool Remove(string name, Func<bool> commit)
    {
        // The metadata store holds its metadata and topology locks. DeleteEntity
        // excludes concurrent writes until the metadata and BLOB deletes commit.
        if (!_queues.TryGetValue(name, out var binding) || !binding.RootQueue.DeleteEntity(commit))
        {
            return false;
        }
        _queues.Remove(name);
        Registry.Delete(name, binding.Generation);
        return true;
    }

    public void Dispose()
    {
        lock (_timerSync)
        {
            _autoDeleteTimer?.Dispose();
            _autoDeleteTimer = null;
        }

        _metadata.WithMetadataLock(() =>
        {
            if (_disposed)
            {
                return false;
            }
            _disposed = true;
            _autoDeleteStarted = false;
            lock (_metadata.QueueSync)
            {
                try
                {
                    FlushActivityLocked();
                }
                catch (Exception ex) when (ex is Microsoft.Data.Sqlite.SqliteException or ObjectDisposedException)
                {
                    // Best-effort final flush on shutdown.
                }
            }
            _metadata.Added -= Add;
            _metadata.Updated -= Update;
            if (_metadata.EntityTouched == OnEntityTouched)
            {
                _metadata.EntityTouched = null;
            }
            if (_metadata.RemoveLiveQueue == Remove)
            {
                _metadata.RemoveLiveQueue = null;
                _metadata.ReadCounts = null;
                _metadata.ReadRuntimeState = null;
            }
            foreach (var binding in _queues.Values)
            {
                binding.RootQueue.Dispose();
                Registry.Delete(binding.EntityName, binding.Generation);
            }
            _queues.Clear();
            Routing?.Dispose();
            Storage?.Dispose();
            return true;
        });
    }
}
