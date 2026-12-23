
using System.Runtime.InteropServices;
using System.Security.Authentication;
using Amqp;
using Amqp.Framing;
using Amqp.Handler;
using Amqp.Listener;
using Amqp.Transactions;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker.Filters;
using ServiceBusLite.Diagnostics;
using ServiceBusLite.Security;
using EventId = Amqp.Handler.EventId;

namespace ServiceBusLite;
public sealed partial class AmqpHost : IDisposable
{
    private static readonly TimeSpan MaxTopicTimerDelay = TimeSpan.FromDays(20);
    private static readonly TimeSpan FailedTopicPublishRetry = TimeSpan.FromMilliseconds(50);
    private static readonly Amqp.Types.Symbol SequenceNumberSymbol = new("x-opt-sequence-number");
    private static readonly Amqp.Types.Symbol EnqueuedTimeSymbol = new("x-opt-enqueued-time");
    private static readonly Amqp.Types.Symbol LockedUntilSymbol = new("x-opt-locked-until");
    internal static readonly Amqp.Types.Symbol ScheduledEnqueueTimeSymbol = new("x-opt-scheduled-enqueue-time");
    private readonly ContainerHost _host;
    private readonly int? _localAmqpPort;
    private readonly AmqpClientTracker _clients;
    private readonly QueueMetadataStore? _store;
    private readonly SqlOptions _sqlOptions;
    private readonly Broker.SqliteQueueStore? _messageStore;
    private readonly LocalSecurityOptions? _security;
    private readonly LocalAuthorizer? _authorizer;
    private readonly TimeProvider _timeProvider;
    // Lock order: QueueMetadataStore._gate -> _topologySync (== QueueMetadataStore.QueueSync)
    // -> _transactionSync -> TopicEndpoint.SyncRoot -> sorted MessageQueue locks
    // (by LockKey, LockId; parent and DLQ share one lock) -> SqliteQueueStore._gate
    // and the leaf _schedulerSync timer lock. Scheduled-topic callbacks are lock-free/leaf-only
    // so queue Pulse never acquires topology, topic, or another queue's lock.
    private readonly Lock _topologySync;
    private readonly Lock _schedulerSync = new();
    private volatile Dictionary<string, QueueEndpoint> _queues = [with(StringComparer.OrdinalIgnoreCase)];
    private volatile Dictionary<string, TopicRuntime> _topics = [with(StringComparer.OrdinalIgnoreCase)];
    private ITimer? _topicScheduler;
    private volatile bool _started;
    private volatile bool _disposed;

    public bool IsReady => _started;
    public bool IsTls => _security?.TlsCertificate is not null;
    public bool IsSasValidationEnabled => _security?.Policies is not null;

    public AmqpSnapshot GetAmqpSnapshot() => _clients.Snapshot();

    public AmqpHost(int port, QueueMetadataStore? store = null, bool listenOnAllInterfaces = false, SqlOptions? sqlOptions = null,
        LocalSecurityOptions? security = null, TimeProvider? timeProvider = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(port);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(port, 65535);
        if (security?.Policies is not null &&
            (security.TlsCertificate is null || string.IsNullOrWhiteSpace(security.SasNamespaceHost)))
        {
            throw new ArgumentException("SAS policy validation requires a TLS certificate and expected namespace hostname.", nameof(security));
        }

        _security = security;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _clients = new AmqpClientTracker(_timeProvider);
        _startedAt = _timeProvider.GetUtcNow();
        History = new Broker.Diagnostics.DiagnosticHistory(timeProvider: _timeProvider);
        ConnectionAuthorizations? authorizations = null;
        ValidateCbsToken? validator = null;
        if (security?.Identity is { } identity)
        {
            if (!IsTls || listenOnAllInterfaces || security.Policies is not null)
            {
                throw new ArgumentException("Synthetic identity requires exclusive loopback AMQPS.", nameof(security));
            }

            validator = identity.Validate;
        }
        else if (security?.Policies is { } policies)
        {
            validator = new SasTokenValidator(policies, security.SasNamespaceHost!).Validate;
        }

        if (validator is not null)
        {
            authorizations = new ConnectionAuthorizations();
            _authorizer = new LocalAuthorizer(authorizations, _timeProvider);
        }

        var address = listenOnAllInterfaces ? "0.0.0.0" : "127.0.0.1";
        _localAmqpPort = listenOnAllInterfaces ? null : port;
        _host = new ContainerHost(new Address($"{(IsTls ? "amqps" : "amqp")}://{address}:{port}"));
        _transactionCoordinator = new TransactionCoordinator(this);
        _store = store;
        _sqlOptions = store?.SqlOptions ?? sqlOptions ?? new SqlOptions();
        _topologySync = store?.QueueSync ?? new Lock();
        _host.AddressResolver = (_, attach) => !attach.Role && attach.Target is Amqp.Transactions.Coordinator
            ? CoordinatorAddress
            : ResolveQueueAddress(attach, attach.Role);
        _messageStore = store?.DatabasePath is { } path ? new Broker.SqliteQueueStore(path, store.SqliteSynchronous) : null;
        if (store is null)
        {
            RegisterQueue(CreateQueue("orders", options: null), allowSend: true);
        }
        else
        {
            try
            {
                foreach (var queue in store.GetAll())
                {
                    AddQueue(queue);
                }

                foreach (var topic in store.GetTopics())
                {
                    AddTopic(topic);
                }
            }
            catch
            {
                _messageStore?.Dispose();
                throw;
            }
            store.Added += AddQueue;
            store.Updated += UpdateQueue;
            store.Removed += RemoveQueue;
            store.RemoveLiveQueue = RemoveLiveQueue;
            store.RemoveLiveTopic = RemoveLiveTopic;
            store.TopicAdded += AddTopic;
            store.UpdateLiveTopic = UpdateTopic;
            store.TopicRemoved += RemoveTopic;
        }
        var cbs = new CbsLinkProcessor(validator, authorizations, _transactionCoordinator, _timeProvider);
        _host.RegisterLinkProcessor(new EntityLinks(this,
            new HostLinkProcessor(new SessionLinkProcessor(this), cbs)));

        foreach (var listener in _host.Listeners)
        {
            listener.BufferManager = new BoundedBufferManager();
            listener.SASL.EnableMechanism("ANONYMOUS", new AnonymousListenerProfile());
            listener.SASL.EnableMechanism("MSSBCBS", new AnonymousListenerProfile("MSSBCBS"));
            listener.HandlerFactory = _ => new SessionEndBarrier(_clients.Observe(new DeliveryTagHandler()));
            if (security?.TlsCertificate is { } certificate)
            {
                listener.SSL.Certificate = certificate;
                listener.SSL.Protocols = SslProtocols.Tls12 | SslProtocols.Tls13;
            }
        }
    }

    private IMessageProcessor AuthorizeSender(IMessageProcessor processor, string address) =>
        _authorizer is null ? processor : new AuthorizingMessageProcessor(processor, _authorizer, address);

    private IMessageSource AuthorizeReceiver(IMessageSource source, string address, Action? releaseSession = null) =>
        _authorizer is null ? source : new AuthorizingMessageSource(source, _authorizer, address, releaseSession);

    private IRequestProcessor AuthorizeManagement(IRequestProcessor processor, string address) =>
        _authorizer is null ? processor : new AuthorizingRequestProcessor(processor, _authorizer, address);

    internal void AddTopic(Broker.Configuration.TopicConfiguration topic)
    {
        lock (_topologySync)
        {
            RegisterTopic(topic);
        }
    }

    private void AddTopic(TopicMetadata topic)
    {
        lock (_topologySync)
        {
            RegisterTopic(topic.Configuration, topic.IsConfigurationOwned);
        }
    }

    private void RegisterTopic(Broker.Configuration.TopicConfiguration topic, bool configurationOwned = true)
    {
        lock (_topologySync)
        {
            var subscriptions = new Dictionary<string, Broker.MessageQueue>(StringComparer.OrdinalIgnoreCase);
            foreach (var sub in topic.Subscriptions)
            {
                var path = $"{topic.Name}/Subscriptions/{sub.Name}";
                var queue = CreateQueue(path, GetSubscriptionQueueOptions(topic, sub));
                subscriptions.Add(sub.Name, queue);
            }

            var scheduled = CreateQueue($"{topic.Name}/$scheduled", GetTopicScheduledOptions(topic), topicName: topic.Name);
            var publisher = new TopicEndpoint(topic, subscriptions, scheduled, _sqlOptions, this);
            var runtime = new TopicRuntime(topic, publisher, subscriptions, scheduled, configurationOwned);
            var address = "/" + topic.Name.ToUpperInvariant();
            var updatedTopics = new Dictionary<string, TopicRuntime>(_topics, StringComparer.OrdinalIgnoreCase)
            {
                [topic.Name] = runtime
            };
            _topics = updatedTopics;
            try
            {
                foreach (var queue in subscriptions.Values)
                {
                    RegisterQueue(queue, allowSend: false);
                }

                _host.RegisterRequestProcessor(address + "/$MANAGEMENT",
                    AuthorizeManagement(new QueueManagement(scheduled, this, scheduleOnly: true), address + "/$MANAGEMENT"));
            }
            catch
            {
                var restoredTopics = new Dictionary<string, TopicRuntime>(_topics, StringComparer.OrdinalIgnoreCase);
                restoredTopics.Remove(topic.Name);
                _topics = restoredTopics;
                _host.UnregisterRequestProcessor(address + "/$MANAGEMENT");
                scheduled.Dispose();
                foreach (var queue in subscriptions.Values)
                {
                    RemoveQueue(queue.Name);
                }

                throw;
            }
        }

        if (_started)
        {
            RescheduleTopicScheduler();
        }
    }

    private void UpdateTopic(TopicMetadata topic, Action commit)
    {
        lock (_topologySync)
        {
            var existing = _topics[topic.Name];
            var subscriptions = new Dictionary<string, Broker.MessageQueue>(StringComparer.OrdinalIgnoreCase);
            var added = new List<Broker.MessageQueue>();
            try
            {
                foreach (var subscription in topic.Configuration.Subscriptions)
                {
                    if (existing.Subscriptions.TryGetValue(subscription.Name, out var queue))
                    {
                        subscriptions.Add(subscription.Name, queue);
                        continue;
                    }

                    queue = CreateQueue(
                        $"{topic.Name}/Subscriptions/{subscription.Name}",
                        GetSubscriptionQueueOptions(topic.Configuration, subscription),
                        loadFromStore: false);
                    added.Add(queue);
                    RegisterQueue(queue, allowSend: false);
                    subscriptions.Add(subscription.Name, queue);
                }

                var roots = new List<(Broker.MessageQueue Queue, Broker.QueueOptions? Override)>
                {
                    (existing.Scheduled, GetTopicScheduledOptions(topic.Configuration)),
                    (existing.Scheduled, null)
                };
                foreach (var queue in existing.Subscriptions.Values)
                {
                    roots.Add((queue, null));
                }
                foreach (var subscription in topic.Configuration.Subscriptions)
                {
                    roots.Add((subscriptions[subscription.Name], GetSubscriptionQueueOptions(topic.Configuration, subscription)));
                }

                lock (existing.Publisher.SyncRoot)
                {
                    using var queueScope = LockForwardingClosure(roots);
                    existing.Publisher.UpdateConfiguration(topic.Configuration, subscriptions, commit, _sqlOptions);
                    existing.Scheduled.UpdateOptions(GetTopicScheduledOptions(topic.Configuration));
                    foreach (var subscription in topic.Configuration.Subscriptions)
                    {
                        if (existing.Subscriptions.TryGetValue(subscription.Name, out var queue))
                        {
                            if (_queues.TryGetValue(queue.Name, out var endpoint))
                            {
                                endpoint.UpdateOptions(GetSubscriptionQueueOptions(topic.Configuration, subscription));
                            }
                        }
                    }

                    foreach (var removed in existing.Subscriptions.Where(pair => !subscriptions.ContainsKey(pair.Key)))
                    {
                        DeleteSubscriptionQueue(removed.Value.Name);
                    }

                    var updatedTopics = new Dictionary<string, TopicRuntime>(_topics, StringComparer.OrdinalIgnoreCase)
                    {
                        [topic.Name] = existing with { Configuration = topic.Configuration, Subscriptions = subscriptions }
                    };
                    _topics = updatedTopics;
                }
            }
            catch
            {
                foreach (var queue in added)
                {
                    DeleteSubscriptionQueue(queue.Name);
                }

                throw;
            }
        }
    }

    private static Broker.QueueOptions GetTopicScheduledOptions(Broker.Configuration.TopicConfiguration topic) => new()
    {
        Status = topic.Properties.Status,
        RequiresDuplicateDetection = topic.Properties.RequiresDuplicateDetection == true,
        DuplicateDetectionHistoryTimeWindow = topic.Properties.DuplicateDetectionHistoryTimeWindow ?? TimeSpan.FromMinutes(10)
    };

    private static Broker.QueueOptions GetSubscriptionQueueOptions(
        Broker.Configuration.TopicConfiguration topic,
        Broker.Configuration.SubscriptionConfiguration subscription)
    {
        var ttl = subscription.Properties.DefaultMessageTimeToLive;
        if (topic.Properties.DefaultMessageTimeToLive is { } topicTtl && (ttl is null || topicTtl < ttl.Value))
        {
            ttl = topicTtl;
        }

        return new Broker.QueueOptions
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

    private void RemoveTopic(string name) => RemoveLiveTopic(name, static () => true);

    private bool RemoveLiveTopic(string name, Func<bool> commitDeletion)
    {
        lock (_topologySync)
        {
            var topics = _topics;
            if (!topics.TryGetValue(name, out var topic))
            {
                return commitDeletion();
            }

            lock (topic.Publisher.SyncRoot)
            {
                using var queueScope = Broker.MessageQueue.AcquireLocks(
                    [topic.Scheduled, .. topic.Subscriptions.Values]);
                if (!commitDeletion())
                {
                    return false;
                }

                var updatedTopics = new Dictionary<string, TopicRuntime>(topics, StringComparer.OrdinalIgnoreCase);
                updatedTopics.Remove(name);
                _topics = updatedTopics;
                var address = "/" + name.ToUpperInvariant();
                topic.Publisher.MarkDeleted();
                topic.Scheduled.DeleteEntity(static () => true);
                _host.UnregisterRequestProcessor(address + "/$MANAGEMENT");
                foreach (var queue in topic.Subscriptions.Values)
                {
                    DeleteSubscriptionQueue(queue.Name);
                }
            }
        }

        if (_started)
        {
            RescheduleTopicScheduler();
        }
        return true;
    }

    private void DeleteSubscriptionQueue(string name)
    {
        if (_queues.TryGetValue(name, out var endpoint))
        {
            endpoint.Deleted = true;
            endpoint.DeadLetters!.Deleted = true;
            endpoint.DeleteEntity(static () => true);
        }
        RemoveQueue(name);
    }

    private void AddQueue(QueueMetadata metadata)
    {
        lock (_topologySync)
        {
            RegisterQueue(CreateQueue(metadata.Name, GetQueueOptions(metadata)), allowSend: true);
        }
    }

    private Broker.MessageQueue CreateQueue(string name, Broker.QueueOptions? options, bool loadFromStore = true, string? topicName = null)
    {
        var queue = new Broker.MessageQueue(name, options, _messageStore, null, loadFromStore, _timeProvider)
        {
            History = History,
            TopicName = topicName,
            Forwarder = ForwardQueueMessage,
            DeadLetterForwarder = TryForwardDeadLetter
        };
        if (topicName is not null)
        {
            queue.ScheduleChanged = RescheduleTopicScheduler;
        }

        return queue;
    }

    private bool RemoveLiveQueue(string name, Func<bool> commitDeletion)
    {
        lock (_topologySync)
        {
            return _queues.TryGetValue(name, out var endpoint) ? endpoint.DeleteEntity(commitDeletion) : commitDeletion();
        }
    }

    private void UpdateQueue(QueueMetadata metadata)
    {
        lock (_topologySync)
        {
            if (!_queues.TryGetValue(metadata.Name, out var endpoint))
            {
                return;
            }

            var options = GetQueueOptions(metadata);
            using var queueScope = LockForwardingClosure([(endpoint.Queue, endpoint.Queue.Options), (endpoint.Queue, options)]);
            endpoint.UpdateOptions(options);
        }
    }

    private static Broker.QueueOptions GetQueueOptions(QueueMetadata metadata)
    {
        try
        {
            return QueueMetadataOptionsMapper.Parse(metadata.DescriptionXml);
        }
        catch (Exception ex) when (ex is System.Xml.XmlException or FormatException or OverflowException or ArgumentException)
        {
            // Older versions stored queue settings without validating their values.
            Console.Error.WriteLine($"Queue '{metadata.Name}' has invalid stored delivery settings; using defaults.");
            return new Broker.QueueOptions();
        }
    }

    private void RegisterQueue(Broker.MessageQueue queue, bool allowSend)
    {
        lock (_topologySync)
        {
            var name = queue.Name;
            var deadLetters = queue.DeadLetterQueue;
            var endpoint = new QueueEndpoint(queue, this)
            {
                AllowSend = allowSend,
                DeadLetters = new QueueEndpoint(deadLetters, this)
            };
            var management = new QueueManagement(queue, this);
            var updatedQueues = new Dictionary<string, QueueEndpoint>(_queues, StringComparer.OrdinalIgnoreCase)
            {
                [name] = endpoint
            };
            _queues = updatedQueues;
            var address = "/" + name.ToUpperInvariant();
            _host.RegisterRequestProcessor(address + "/$MANAGEMENT",
                AuthorizeManagement(management, address + "/$MANAGEMENT"));
            _host.RegisterRequestProcessor(address + "/$DEADLETTERQUEUE/$MANAGEMENT",
                AuthorizeManagement(new QueueManagement(deadLetters, this), address + "/$DEADLETTERQUEUE/$MANAGEMENT"));
        }
    }

    private void RemoveQueue(string name)
    {
        lock (_topologySync)
        {
            var queues = _queues;
            if (!queues.TryGetValue(name, out var endpoint))
            {
                return;
            }

            var updatedQueues = new Dictionary<string, QueueEndpoint>(queues, StringComparer.OrdinalIgnoreCase);
            updatedQueues.Remove(name);
            _queues = updatedQueues;
            endpoint.Deleted = true;
            endpoint.DeadLetters!.Deleted = true;
            var address = "/" + name.ToUpperInvariant();
            _host.UnregisterRequestProcessor(address + "/$MANAGEMENT");
            _host.UnregisterRequestProcessor(address + "/$DEADLETTERQUEUE/$MANAGEMENT");
        }
    }

    private HashSet<Broker.MessageQueue> CollectForwardingClosure(
        IEnumerable<(Broker.MessageQueue Queue, Broker.QueueOptions? Override)> roots)
    {
        var closure = new HashSet<Broker.MessageQueue>(ReferenceEqualityComparer.Instance);
        var pending = new Stack<(Broker.MessageQueue Queue, Broker.QueueOptions? Override)>();
        foreach (var root in roots)
        {
            pending.Push(root);
        }

        var seen = new HashSet<Broker.MessageQueue>(ReferenceEqualityComparer.Instance);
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

            var queues = _queues;
            var topics = _topics;
            if (queues.TryGetValue(target, out var endpoint))
            {
                if (endpoint.AllowSend)
                {
                    pending.Push((endpoint.Queue, null));
                }
                return;
            }

            if (topics.TryGetValue(target, out var topic))
            {
                pending.Push((topic.Scheduled, null));
                foreach (var subscription in topic.Subscriptions.Values)
                {
                    pending.Push((subscription, null));
                }
            }
        }
    }

    internal Broker.QueueLockScope LockForwardingClosure(Broker.MessageQueue root)
    {
        if (!root.RequiresForwardingClosure)
        {
            var scope = Broker.MessageQueue.AcquireLock(root);
            if (!root.RequiresForwardingClosure)
            {
                return scope;
            }

            scope.Dispose();
        }

        return LockForwardingClosure([(root, null)]);
    }

    private Broker.QueueLockScope LockForwardingClosure(
        IEnumerable<(Broker.MessageQueue Queue, Broker.QueueOptions? Override)> roots)
    {
        var rootList = roots.ToArray();
        while (true)
        {
            var preview = CollectForwardingClosure(rootList);
            var scope = Broker.MessageQueue.AcquireLocks(preview);
            var verified = CollectForwardingClosure(rootList);
            if (verified.All(scope.Contains))
            {
                return scope;
            }

            scope.Dispose();
        }
    }

    // Bind links to the entity generation that accepted the attach. Unregistering
    // a ContainerHost processor forces a detach that races the next SDK send.
    private sealed class EntityLinks(AmqpHost host, ILinkProcessor fallback) : ILinkProcessor
    {
        public void Process(AttachContext context)
        {
            var attach = context.Attach;
            var address = ResolveQueueAddress(attach, attach.Role);
            if (address is not null)
            {
                if (host._authorizer is { } authorizer &&
                    !authorizer.IsAuthorized(context.Link.Session.Connection, address,
                        attach.Role ? SasRights.Listen : SasRights.Send))
                {
                    context.Complete(LocalAuthorizer.UnauthorizedError());
                    return;
                }
                var queues = host._queues;
                var topics = host._topics;
                var name = address[1..];
                if (attach.Role)
                {
                    const string suffix = "/$DEADLETTERQUEUE";
                    var dead = name.EndsWith(suffix, StringComparison.Ordinal);
                    if (queues.TryGetValue(dead ? name[..^suffix.Length] : name, out var queue) && !queue.Deleted)
                    {
                        if (!queue.Queue.CanReceive)
                        {
                            context.Complete(DisabledError());
                            return;
                        }
                        var hasSessionFilter = attach.Source is Source source &&
                            SessionLinkProcessor.HasSessionFilter(source);
                        var requiresSession = queue.Queue.RequiresSession;
                        if (requiresSession && !hasSessionFilter)
                        {
                            context.Complete(new Error(ErrorCode.NotAllowed)
                            {
                                Description = "The messaging entity requires a session receiver."
                            });
                            return;
                        }
                        if (!requiresSession && hasSessionFilter)
                        {
                            context.Complete(new Error(ErrorCode.NotAllowed)
                            {
                                Description = "The messaging entity is not session-enabled."
                            });
                            return;
                        }
                        if (!requiresSession)
                        {
                            var endpoint = dead ? queue.DeadLetters! : queue;
                            context.Complete(new DrainableSource(endpoint, host.AuthorizeReceiver(endpoint, address), context.Link), 0);
                            return;
                        }
                    }
                }
                else
                {
                    IMessageProcessor? target = topics.TryGetValue(name, out var topic)
                        ? topic.Publisher
                        : queues.TryGetValue(name, out var queue) && queue.AllowSend && !queue.Deleted ? queue : null;
                    if (target is not null)
                    {
                        context.Complete(new TargetLinkEndpoint(host.AuthorizeSender(target, address), context.Link), target.Credit);
                        return;
                    }
                }
            }
            fallback.Process(context);
        }
    }

    private sealed class DrainableSource : SourceLinkEndpoint
    {
        private readonly QueueEndpoint _queue;

        public DrainableSource(QueueEndpoint queue, IMessageSource source, ListenerLink link) : base(source, link) => _queue = queue;

        public override void OnFlow(FlowContext context)
        {
            // AMQPNetLite 2.5.5 skips the receive pump when a drain repeats
            // the current delivery limit. Acknowledge even with zero credit.
            _queue.SetCredit(context.Link, context.Messages > 0);
            if (context.Link.IsDraining && context.Messages <= 0)
            {
                context.Link.CompleteDrain();
            }
            else
            {
                base.OnFlow(context);
            }
        }
    }

    internal static string? ResolveQueueAddress(Attach attach, bool clientIsReceiver)
    {
        var address = clientIsReceiver
            ? (attach.Source as Source)?.Address
            : (attach.Target as Target)?.Address;
        if (string.IsNullOrWhiteSpace(address) || address == "$cbs")
        {
            return null;
        }

        if (Uri.TryCreate(address, UriKind.Absolute, out var uri) &&
            uri.Scheme is "amqp" or "amqps")
        {
            address = uri.AbsolutePath;
        }

        var name = Uri.UnescapeDataString(address.Trim('/'));
        return name.Length > 0 && !name.Equals("$cbs", StringComparison.OrdinalIgnoreCase)
            ? "/" + name.ToUpperInvariant()
            : null;
    }

    public void Start()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_started)
        {
            return;
        }

        DrainPendingForwarding();
        _host.Open();
        _started = true;
        lock (_schedulerSync)
        {
            _topicScheduler = _timeProvider.CreateTimer(PublishScheduled, null, Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
        }
        RescheduleTopicScheduler();
    }

    internal void AdvanceTime()
    {
        var topics = _topics;
        foreach (var topic in topics.Values.ToArray())
        {
            topic.Publisher.PublishDue();
        }

        var queues = _queues;
        foreach (var queue in queues.Values.ToArray())
        {
            using var queueScope = LockForwardingClosure(queue.Queue);
            queue.Queue.ProcessTimeChange();
        }

        RescheduleTopicScheduler();
    }

    private void RescheduleTopicScheduler()
    {
        if (!_started || _disposed)
        {
            return;
        }

        // Serialize the snapshot scan with the timer update so a stale scan cannot overwrite
        // a timer armed from newer state. The scheduler lock stays a leaf lock; no queue,
        // topic, or topology lock is taken while it is held.
        lock (_schedulerSync)
        {
            if (!_started || _disposed)
            {
                return;
            }

            var topics = _topics;
            var earliest = DateTimeOffset.MaxValue;
            foreach (var topic in topics.Values)
            {
                var (hasScheduled, nextDue) = topic.Scheduled.GetScheduledState();
                if (hasScheduled && nextDue < earliest)
                {
                    earliest = nextDue;
                }
            }

            var delay = Timeout.InfiniteTimeSpan;
            if (earliest != DateTimeOffset.MaxValue)
            {
                var wait = earliest - _timeProvider.GetUtcNow();
                if (wait < TimeSpan.Zero)
                {
                    wait = TimeSpan.Zero;
                }
                else if (wait > MaxTopicTimerDelay)
                {
                    wait = MaxTopicTimerDelay;
                }

                delay = wait;
            }

            SetTopicTimerLocked(delay);
        }
    }

    private void SetTopicTimer(TimeSpan delay)
    {
        lock (_schedulerSync)
        {
            SetTopicTimerLocked(delay);
        }
    }

    private void SetTopicTimerLocked(TimeSpan delay)
    {
        if (_topicScheduler is null || !_started || _disposed)
        {
            return;
        }

        try
        {
            _topicScheduler.Change(delay, Timeout.InfiniteTimeSpan);
        }
        catch (ObjectDisposedException)
        {
        }
    }

    private void PublishScheduled(object? state)
    {
        if (!_started || _disposed)
        {
            return;
        }

        var retryFailedPublish = false;
        var topics = _topics;
        foreach (var topic in topics.Values.ToArray())
        {
            try
            {
                if (!topic.Publisher.TryPublishDue())
                {
                    retryFailedPublish = true;
                }
            }
            catch (Exception ex) when (ex is Microsoft.Data.Sqlite.SqliteException or AmqpException or InvalidDataException or ArgumentException or InvalidOperationException or ObjectDisposedException)
            {
                // Leave the scheduled row in place for retry after a failed publish.
                retryFailedPublish = true;
                using var operation = Telemetry.StartOperation("publish", targetKind: "topic", targetIdentity: topic.Configuration.Name);
            }
        }

        if (retryFailedPublish)
        {
            SetTopicTimer(FailedTopicPublishRetry);
        }
        else
        {
            RescheduleTopicScheduler();
        }
    }

    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _started = false;
        lock (_schedulerSync)
        {
            var scheduler = _topicScheduler;
            _topicScheduler = null;
            scheduler?.Dispose();
        }
        if (_store is not null)
        {
            _store.Added -= AddQueue;
            _store.Updated -= UpdateQueue;
            _store.Removed -= RemoveQueue;
            _store.RemoveLiveQueue = null;
            _store.RemoveLiveTopic = null;
            _store.TopicAdded -= AddTopic;
            _store.UpdateLiveTopic = null;
            _store.TopicRemoved -= RemoveTopic;
        }
        try
        {
            _host.Close();
        }
        finally
        {
            lock (_topologySync)
            {
                var queues = _queues;
                foreach (var queue in queues.Values.ToArray())
                {
                    queue.Dispose();
                }

                var topics = _topics;
                foreach (var topic in topics.Values.ToArray())
                {
                    topic.Scheduled.Dispose();
                }

                lock (_transactionSync)
                {
                    _transactionsByConnection.Clear();
                }
                _messageStore?.Dispose();
                _disposed = true;
            }
        }
    }

    private sealed class DeliveryTagHandler : IHandler
    {
        public bool CanHandle(EventId id) => id is EventId.LinkLocalOpen or EventId.SendDelivery;

        public void Handle(Amqp.Handler.Event protocolEvent)
        {
            if (protocolEvent.Id == EventId.SendDelivery)
            {
                var delivery = (IDelivery)protocolEvent.Context;
                if (delivery.UserToken is ReceiveContext { UserToken: string token })
                {
                    delivery.Tag = Convert.FromHexString(token);
                }
                else
                {
                    Span<byte> tag = stackalloc byte[16];
                    _ = Guid.NewGuid().TryWriteBytes(tag);
                    delivery.Tag = tag.ToArray();
                }
            }
            else if (protocolEvent.Id == EventId.LinkLocalOpen)
            {
                ((Attach)protocolEvent.Context).MaxMessageSize = MaxMessageSize;
            }
        }
    }

    internal static ByteBuffer ToByteBuffer(ReadOnlyMemory<byte> payload)
    {
        if (MemoryMarshal.TryGetArray(payload, out ArraySegment<byte> segment) && segment.Array is { } buffer)
        {
            return new ByteBuffer(buffer, segment.Offset, segment.Count, segment.Count);
        }

        var bytes = payload.ToArray();
        return new ByteBuffer(bytes, 0, bytes.Length, bytes.Length);
    }

    internal static Message DecodeDelivery(Broker.ReceivedMessage received, bool peek = false)
    {
        var message = Message.Decode(ToByteBuffer(received.PayloadMemory));
        message.Header ??= new Header();
        message.Header.DeliveryCount = (uint)Math.Max(0, received.DeliveryCount - 1);
        message.MessageAnnotations ??= new MessageAnnotations();
        message.MessageAnnotations[SequenceNumberSymbol] = received.SequenceNumber;
        message.MessageAnnotations[EnqueuedTimeSymbol] = received.EnqueuedTime.UtcDateTime;
        if (received.ExpiresAt is { } expiry && (!peek || received.Message.TimeToLive is not null))
        {
            message.Properties ??= new Properties();
            message.Properties.AbsoluteExpiryTime = expiry.UtcDateTime;
        }
        if (received.LockedUntil is { } deadline)
        {
            message.MessageAnnotations[LockedUntilSymbol] = deadline.UtcDateTime;
        }

        if (received.DeadLetterReason is { } reason)
        {
            message.ApplicationProperties ??= new ApplicationProperties();
            message.ApplicationProperties["DeadLetterReason"] = reason;
            if (received.DeadLetterDescription is { } description)
            {
                message.ApplicationProperties["DeadLetterErrorDescription"] = description;
            }
        }
        return message;
    }

    internal static DateTimeOffset? ScheduledEnqueueTime(Message message) =>
        message.MessageAnnotations?[ScheduledEnqueueTimeSymbol] switch
        {
            null => null,
            DateTime dateTime => new DateTimeOffset(dateTime),
            DateTimeOffset dateTimeOffset => dateTimeOffset,
            _ => throw new InvalidDataException("Invalid scheduled enqueue time.")
        };

    internal static Broker.Message StoredEnvelope(Message message, ReadOnlyMemory<byte> payload, TimeSpan? ttl = null,
        bool captureBody = false, IReadOnlyList<Broker.DuplicateCheck>? duplicateChecks = null) => new()
        {
            PayloadMemory = payload,
            DiagnosticBody = captureBody ? ManagementEnvelope.CapturedBody(message) : null,
            TimeToLive = ttl,
            MessageId = TopicEndpoint.StringIdentifier(message.Properties?.GetMessageId()),
            CorrelationId = TopicEndpoint.StringIdentifier(message.Properties?.GetCorrelationId()),
            Subject = message.Properties?.Subject,
            ContentType = message.Properties?.ContentType?.ToString(),
            DuplicateChecks = duplicateChecks ?? [],
            SessionId = message.Properties?.GroupId
        };

    internal const int MaxMessageSize = 256 * 1024;
    internal const string SizeExceeded = "amqp:link:message-size-exceeded";

    internal static ReadOnlyMemory<byte> EncodeSend(Message message)
    {
        if (message.Properties?.GetMessageId() is null)
        {
            message.Properties ??= new Properties();
            message.Properties.SetMessageId(Guid.NewGuid().ToString("N"));
        }
        var bytes = message.Encode();
        if (bytes.Length > MaxMessageSize)
        {
            throw new AmqpException(SizeExceeded, "Encoded message exceeds 256 KiB.");
        }

        return bytes.Buffer.AsMemory(bytes.Offset, bytes.Length);
    }

    internal static TimeSpan? MessageTtl(Message message) =>
        message.Header is { Ttl: > 0 and < uint.MaxValue } header ? TimeSpan.FromMilliseconds(header.Ttl) : null;

    private static void PrepareQueueSend(Message message, Broker.MessageQueue queue,
        List<(Broker.MessageQueue, Broker.Message, DateTimeOffset?)> pending, ReadOnlyMemory<byte>? encoded = null)
    {
        var payload = encoded ?? EncodeSend(message);
        pending.Add((queue, StoredEnvelope(message, payload, MessageTtl(message),
            queue.History is { CaptureBodies: true }), ScheduledEnqueueTime(message)));
    }

    internal static Error DisabledError() =>
        new("com.microsoft:entity-disabled") { Description = "The messaging entity is disabled for this operation." };

    private sealed class QueueEndpoint(Broker.MessageQueue queue, AmqpHost? host = null) : IMessageProcessor, IMessageSource
    {
        public Broker.MessageQueue Queue => queue;
        public bool AllowSend { get; init; }
        public volatile bool Deleted;
        public QueueEndpoint? DeadLetters { get; set; }

        public int Credit => 100;

        private readonly Dictionary<ListenerLink, int> _receivers = [];
        private readonly HashSet<ListenerLink> _paused = [];

        // A receive can already be waiting when the peer withdraws credit.
        // Keep that pump from dequeuing after the drain was acknowledged.
        internal void SetCredit(ListenerLink link, bool hasCredit)
        {
            lock (queue.SyncRoot)
            {
                if (hasCredit)
                {
                    _paused.Remove(link);
                }
                else if (!link.IsClosed)
                {
                    if (_receivers.TryAdd(link, 0))
                    {
                        link.AddClosedCallback(RemoveReceiver);
                    }

                    if (!link.IsClosed)
                    {
                        _paused.Add(link);
                    }
                }

                queue.NotifyWaiters();
            }
        }

        internal void UpdateOptions(Broker.QueueOptions options)
        {
            var previousForwardTo = queue.Options.ForwardTo;
            queue.UpdateOptions(options);
            if (!string.Equals(previousForwardTo, queue.Options.ForwardTo, StringComparison.OrdinalIgnoreCase))
            {
                DrainForwardingSafely(queue);
            }

            if (!queue.CanReceive)
            {
                DetachIdleReceivers();
                DeadLetters?.DetachIdleReceivers();
            }
        }

        // Reject the next attach before the SDK issues credit. Keep links with
        // outstanding locks alive so their owners can still settle them.
        private void DetachIdleReceivers()
        {
            foreach (var link in _receivers.Where(pair => pair.Value == 0).Select(pair => pair.Key).ToArray())
            {
                link.Close(TimeSpan.Zero, DisabledError());
            }
        }

        private void RemoveReceiver(IAmqpObject link, Error error)
        {
            lock (queue.SyncRoot)
            {
                _paused.Remove((ListenerLink)link);
                _receivers.Remove((ListenerLink)link);
                queue.NotifyWaiters();
            }
        }
        internal bool DeleteEntity(Func<bool> commitDeletion)
        {
            lock (queue.SyncRoot)
            {
                var deleted = queue.DeleteEntity(commitDeletion);
                if (deleted)
                {
                    Deleted = true;
                    DeadLetters?.Deleted = true;
                }
                return deleted;
            }
        }
        internal void Dispose() => queue.Dispose();

        public void Process(MessageContext messageContext)
        {
            using var operation = Telemetry.StartOperation("publish", deferTrace: true, targetKind: "queue", targetIdentity: queue.Name);
            if (Deleted)
            {
                messageContext.Complete(new Error(ErrorCode.NotFound) { Description = "The messaging entity could not be found." });
                return;
            }
            ReadOnlyMemory<byte>? encoded = null;
            if (BatchDecoder.IsBatch(messageContext.Message))
            {
                if (messageContext.Message.Encode().Length > MaxMessageSize)
                {
                    messageContext.Complete(new Error(SizeExceeded));
                    return;
                }
            }
            else
            {
                try
                {
                    encoded = EncodeSend(messageContext.Message);
                }
                catch (AmqpException ex)
                {
                    messageContext.Complete(ex.Error);
                    return;
                }
            }
            try
            {
                var messages = BatchDecoder.Decode(messageContext.Message);
                operation?.StartTrace(batch: messages);
                if (messageContext.DeliveryState is TransactionalState transactional)
                {
                    if (host is null)
                    {
                        throw new AmqpException(ErrorCode.NotAllowed, "Transactions are not enabled.");
                    }

                    host.StageQueueSend(messageContext.Link.Session.Connection, transactional.TxnId, this, queue, messages, encoded);
                    CompleteListenerMessage(messageContext, new TransactionalState
                    {
                        TxnId = transactional.TxnId,
                        Outcome = new Accepted()
                    });
                    operation?.Succeed();
                    return;
                }
                var pending = new List<(Broker.MessageQueue, Broker.Message, DateTimeOffset?)>(messages.Count);
                for (var index = 0; index < messages.Count; index++)
                {
                    var message = messages[index];
                    if (queue.RequiresSession && string.IsNullOrWhiteSpace(message.Properties?.GroupId))
                    {
                        throw new AmqpException(ErrorCode.InvalidField,
                            "SessionId is required when sending to a session-enabled entity.");
                    }

                    PrepareQueueSend(message, queue, pending, index == 0 ? encoded : null);
                }
                using var queueScope = host?.LockForwardingClosure(queue);
                if (Deleted)
                {
                    throw new AmqpException(ErrorCode.NotFound, "The messaging entity could not be found.");
                }
                if (!queue.CanSend)
                {
                    throw new AmqpException(DisabledError());
                }

                if (!string.IsNullOrEmpty(queue.Options.ForwardTo) &&
                    pending.Any(item => item.Item3.HasValue))
                {
                    throw new AmqpException(new Error(ErrorCode.NotAllowed)
                    {
                        Description = "Scheduling messages on a forwarding queue is not supported."
                    });
                }
                Broker.MessageQueue.EnqueueBatch(pending);
            }
            catch (AmqpException ex)
            {
                messageContext.Complete(ex.Error);
                return;
            }
            catch (Exception ex) when (ex is InvalidOperationException or ArgumentException)
            {
                messageContext.Complete(new Error(ErrorCode.InvalidField)
                {
                    Description = "The message cannot be forwarded to its target."
                });
                return;
            }
            catch (InvalidDataException)
            {
                messageContext.Complete(new Error("amqp:decode-error") { Description = "Malformed message or batch." });
                return;
            }
            catch (ObjectDisposedException)
            {
                messageContext.Complete(new Error(ErrorCode.NotFound));
                return;
            }
            catch (Microsoft.Data.Sqlite.SqliteException exception)
            {
                messageContext.Complete(AmqpStorageError.Create(exception));
                return;
            }
            messageContext.Complete();
            operation?.Succeed();
        }

        public async Task<ReceiveContext> GetMessageAsync(ListenerLink link)
        {
            var mode = link.SettleOnSend ? Broker.ReceiveMode.ReceiveAndDelete : Broker.ReceiveMode.PeekLock;
            try
            {
                while (true)
                {
                    long version;
                    Broker.ReceivedMessage? received;
                    using (var queueScope = host?.LockForwardingClosure(queue))
                    {
                        version = queue.ChangeVersion;
                        received = TryReceive(link, mode);
                        if (received is null && (link.IsClosed || link.IsDraining || !CanWait(link)))
                        {
                            return null!;
                        }
                    }

                    if (received is not null)
                    {
                        return Delivery(link, received, queue.Name);
                    }

                    await queue.WaitForChangeAsync(version).ConfigureAwait(false);
                }
            }
            catch (ObjectDisposedException)
            {
                return null!;
            }
        }

        private bool CanWait(ListenerLink link)
        {
            lock (queue.SyncRoot)
            {
                return !Deleted && !_paused.Contains(link) && queue.CanReceive && !link.IsClosed;
            }
        }

        private Broker.ReceivedMessage? TryReceive(ListenerLink link, Broker.ReceiveMode mode)
        {
            // The caller holds the forwarding closure for the whole version/receive/CanWait scope.
            lock (queue.SyncRoot)
            {
                if (Deleted || _paused.Contains(link))
                {
                    return null;
                }

                if (queue.CanReceive)
                {
                    if (_receivers.TryAdd(link, 0))
                    {
                        link.AddClosedCallback(RemoveReceiver);
                    }

                    if (link.IsClosed)
                    {
                        return null;
                    }

                    var received = queue.ReceiveForDelivery(mode);
                    if (received?.LockToken is not null)
                    {
                        _receivers[link]++;
                    }

                    return received;
                }
            }
            link.Close(TimeSpan.Zero, DisabledError());
            return null;
        }

        private static ReceiveContext Delivery(ListenerLink link, Broker.ReceivedMessage received, string targetIdentity) =>
            CreateDeliveryContext(link, received, targetIdentity);

        public void DisposeMessage(ReceiveContext receiveContext, DispositionContext dispositionContext)
        {
            using var operation = Telemetry.StartOperation("settlement", deferTrace: true, targetKind: "queue", targetIdentity: queue.Name);
            using var message = receiveContext.Message;
            operation?.StartTrace(message);
            var deliveryState = dispositionContext.DeliveryState;
            var outcome = deliveryState ?? new Released();
            Error? error = null;
            try
            {
                if (receiveContext.UserToken is string token)
                {
                    if (deliveryState is TransactionalState transactional)
                    {
                        if (host is null)
                        {
                            throw new AmqpException(ErrorCode.NotAllowed, "Transactions are not enabled.");
                        }

                        host.StageSettlement(dispositionContext.Link.Session.Connection, transactional.TxnId, queue, token, transactional);
                    }
                    else
                    {
                        using var queueScope = host?.LockForwardingClosure(queue);
                        var result = outcome switch
                        {
                            Accepted => queue.Complete(token),
                            Rejected rejected => queue.DeadLetter(token,
                                DeadLetterInfo(rejected, "DeadLetterReason") ?? "DeadLettered",
                                DeadLetterInfo(rejected, "DeadLetterErrorDescription")),
                            Modified { UndeliverableHere: true } => queue.Defer(token),
                            _ => queue.Abandon(token)
                        };
                        error = result switch
                        {
                            Broker.SettlementResult.Success => null,
                            Broker.SettlementResult.InvalidState => new Error(ErrorCode.NotAllowed)
                            {
                                Description = "The message cannot be settled in its current state."
                            },
                            _ => new Error("com.microsoft:message-lock-lost")
                        };
                    }
                }
            }
            catch (AmqpException exception)
            {
                error = exception.Error;
            }
            catch (ObjectDisposedException)
            {
                error = new Error("com.microsoft:message-lock-lost");
            }
            catch (Microsoft.Data.Sqlite.SqliteException exception)
            {
                error = AmqpStorageError.Create(exception);
            }
            var response = error is null && deliveryState is TransactionalState settledTransactional
                ? new TransactionalState { TxnId = settledTransactional.TxnId, Outcome = new Accepted() }
                : SettlementAcknowledgement(outcome, error);
            dispositionContext.Link.DisposeMessage(message, response, true);
            lock (queue.SyncRoot)
            {
                var link = dispositionContext.Link;
                if (_receivers.TryGetValue(link, out var pending) && pending > 0)
                {
                    _receivers[link] = pending - 1;
                    if (pending == 1 && !queue.CanReceive)
                    {
                        link.Close(TimeSpan.Zero, DisabledError());
                    }
                }
            }
            if (error is null)
            {
                operation?.Succeed();
            }
        }

        internal static DeliveryState SettlementAcknowledgement(DeliveryState outcome, Error? error)
        {
            if (error is not null)
            {
                return new Rejected { Error = error };
            }
            // SDKs expect the disposition acknowledgement type to match the requested outcome
            // (for example Java's ReceiverUnsettledDeliveries compares the remote state type).
            return outcome switch
            {
                Accepted => new Accepted(),
                Rejected => new Rejected(),
                Modified modified => new Modified { UndeliverableHere = modified.UndeliverableHere },
                _ => new Released()
            };
        }

        internal static string? DeadLetterInfo(Rejected rejected, string name)
        {
            if (rejected.Error?.Info is not { } info)
            {
                return null;
            }

            foreach (var entry in info)
            {
                var key = entry.Key switch
                {
                    Amqp.Types.Symbol symbol => symbol.ToString(),
                    string text => text,
                    _ => null
                };
                if (key == name && entry.Value is string value)
                {
                    return value;
                }
            }
            return null;
        }
    }

    private sealed record TopicRuntime(
        Broker.Configuration.TopicConfiguration Configuration,
        TopicEndpoint Publisher,
        Dictionary<string, Broker.MessageQueue> Subscriptions,
        Broker.MessageQueue Scheduled,
        bool ConfigurationOwned);
}
