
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
    private readonly ContainerHost _host;
    private readonly int? _localAmqpPort;
    private readonly AmqpClientTracker _clients = new();
    private readonly QueueMetadataStore? _store;
    private readonly SqlOptions _sqlOptions;
    private readonly Broker.SqliteQueueStore? _messageStore;
    private readonly LocalSecurityOptions? _security;
    private readonly LocalAuthorizer? _authorizer;
    private readonly TimeProvider _timeProvider;
    private readonly object _queueSync;
    private readonly Dictionary<string, QueueEndpoint> _queues = [with(StringComparer.OrdinalIgnoreCase)];
    private readonly Dictionary<string, TopicRuntime> _topics = [with(StringComparer.OrdinalIgnoreCase)];
    private ITimer? _topicScheduler;
    private volatile bool _started;
    private bool _disposed;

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
            _authorizer = new LocalAuthorizer(authorizations);
        }

        var address = listenOnAllInterfaces ? "0.0.0.0" : "127.0.0.1";
        _localAmqpPort = listenOnAllInterfaces ? null : port;
        _host = new ContainerHost(new Address($"{(IsTls ? "amqps" : "amqp")}://{address}:{port}"));
        _transactionCoordinator = new TransactionCoordinator(this);
        _store = store;
        _sqlOptions = store?.SqlOptions ?? sqlOptions ?? new SqlOptions();
        _queueSync = store?.QueueSync ?? new object();
        _host.AddressResolver = (_, attach) => !attach.Role && attach.Target is Amqp.Transactions.Coordinator
            ? CoordinatorAddress
            : ResolveQueueAddress(attach, attach.Role);
        _messageStore = store?.DatabasePath is { } path ? new Broker.SqliteQueueStore(path) : null;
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
            store.TopicAdded += AddTopic;
            store.UpdateLiveTopic = UpdateTopic;
            store.TopicRemoved += RemoveTopic;
        }
        var cbs = new CbsLinkProcessor(validator, authorizations, _transactionCoordinator);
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

    private IMessageSource AuthorizeReceiver(IMessageSource source, string address) =>
        _authorizer is null ? source : new AuthorizingMessageSource(source, _authorizer, address);

    private IRequestProcessor AuthorizeManagement(IRequestProcessor processor, string address) =>
        _authorizer is null ? processor : new AuthorizingRequestProcessor(processor, _authorizer, address);

    internal void AddTopic(Broker.Configuration.TopicConfiguration topic)
    {
        lock (_queueSync)
        {
            RegisterTopic(topic);
        }
    }

    private void AddTopic(TopicMetadata topic)
    {
        lock (_queueSync)
        {
            RegisterTopic(topic.Configuration, topic.IsConfigurationOwned);
        }
    }

    private void RegisterTopic(Broker.Configuration.TopicConfiguration topic, bool configurationOwned = true)
    {
        var subscriptions = new Dictionary<string, Broker.MessageQueue>(StringComparer.OrdinalIgnoreCase);
        foreach (var sub in topic.Subscriptions)
        {
            var path = $"{topic.Name}/Subscriptions/{sub.Name}";
            var queue = CreateQueue(path, GetSubscriptionQueueOptions(topic, sub));
            subscriptions.Add(sub.Name, queue);
        }

        var scheduled = CreateQueue($"{topic.Name}/$scheduled", GetTopicScheduledOptions(topic), topicName: topic.Name);
        var publisher = new TopicEndpoint(topic, subscriptions, _queueSync, scheduled, _sqlOptions, this);
        var runtime = new TopicRuntime(topic, publisher, subscriptions, scheduled, configurationOwned);
        var address = "/" + topic.Name.ToUpperInvariant();
        _topics.Add(topic.Name, runtime);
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
            _topics.Remove(topic.Name);
            _host.UnregisterRequestProcessor(address + "/$MANAGEMENT");
            scheduled.Dispose();
            foreach (var queue in subscriptions.Values)
            {
                RemoveQueue(queue.Name);
            }

            throw;
        }

        if (_started)
        {
            RescheduleTopicScheduler();
        }
    }

    private void UpdateTopic(TopicMetadata topic, Action commit)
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

            existing.Publisher.UpdateConfiguration(topic.Configuration, subscriptions, commit, _sqlOptions);
        }
        catch
        {
            foreach (var queue in added)
            {
                DeleteSubscriptionQueue(queue.Name);
            }

            throw;
        }

        existing.Scheduled.UpdateOptions(GetTopicScheduledOptions(topic.Configuration));
        foreach (var subscription in topic.Configuration.Subscriptions)
        {
            if (existing.Subscriptions.TryGetValue(subscription.Name, out var queue))
            {
                _queues[queue.Name].UpdateOptions(GetSubscriptionQueueOptions(topic.Configuration, subscription));
            }
        }

        foreach (var removed in existing.Subscriptions.Where(pair => !subscriptions.ContainsKey(pair.Key)))
        {
            DeleteSubscriptionQueue(removed.Value.Name);
        }

        _topics[topic.Name] = existing with { Configuration = topic.Configuration, Subscriptions = subscriptions };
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

    private void RemoveTopic(string name)
    {
        lock (_queueSync)
        {
            if (!_topics.Remove(name, out var topic))
            {
                return;
            }

            var address = "/" + name.ToUpperInvariant();
            topic.Publisher.MarkDeleted();
            topic.Scheduled.DeleteEntity(static () => true);
            _host.UnregisterRequestProcessor(address + "/$MANAGEMENT");
            foreach (var queue in topic.Subscriptions.Values)
            {
                DeleteSubscriptionQueue(queue.Name);
            }

            if (_started)
            {
                RescheduleTopicScheduler();
            }
        }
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
        lock (_queueSync)
        {
            RegisterQueue(CreateQueue(metadata.Name, GetQueueOptions(metadata)), allowSend: true);
        }
    }

    private Broker.MessageQueue CreateQueue(string name, Broker.QueueOptions? options, bool loadFromStore = true, string? topicName = null)
    {
        var queue = new Broker.MessageQueue(name, options, _messageStore, _queueSync, loadFromStore, _timeProvider)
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

    private bool RemoveLiveQueue(string name, Func<bool> commitDeletion) =>
        _queues.TryGetValue(name, out var endpoint) ? endpoint.DeleteEntity(commitDeletion) : commitDeletion();

    private void UpdateQueue(QueueMetadata metadata)
    {
        if (_queues.TryGetValue(metadata.Name, out var endpoint))
        {
            endpoint.UpdateOptions(GetQueueOptions(metadata));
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
        var name = queue.Name;
        var deadLetters = queue.DeadLetterQueue;
        var endpoint = new QueueEndpoint(queue, this)
        {
            AllowSend = allowSend,
            DeadLetters = new QueueEndpoint(deadLetters, this)
        };
        var management = new QueueManagement(queue, this);
        _queues.Add(name, endpoint);
        var address = "/" + name.ToUpperInvariant();
        _host.RegisterRequestProcessor(address + "/$MANAGEMENT",
            AuthorizeManagement(management, address + "/$MANAGEMENT"));
        _host.RegisterRequestProcessor(address + "/$DEADLETTERQUEUE/$MANAGEMENT",
            AuthorizeManagement(new QueueManagement(deadLetters, this), address + "/$DEADLETTERQUEUE/$MANAGEMENT"));
    }

    private void RemoveQueue(string name)
    {
        if (!_queues.Remove(name, out var endpoint))
        {
            return;
        }

        endpoint.Deleted = true;
        endpoint.DeadLetters!.Deleted = true;
        var address = "/" + name.ToUpperInvariant();
        _host.UnregisterRequestProcessor(address + "/$MANAGEMENT");
        _host.UnregisterRequestProcessor(address + "/$DEADLETTERQUEUE/$MANAGEMENT");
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
                lock (host._queueSync)
                {
                    var name = address[1..];
                    if (attach.Role)
                    {
                        const string suffix = "/$DEADLETTERQUEUE";
                        var dead = name.EndsWith(suffix, StringComparison.Ordinal);
                        if (host._queues.TryGetValue(dead ? name[..^suffix.Length] : name, out var queue))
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
                        IMessageProcessor? target = host._topics.TryGetValue(name, out var topic)
                            ? topic.Publisher
                            : host._queues.TryGetValue(name, out var queue) && queue.AllowSend ? queue : null;
                        if (target is not null)
                        {
                            context.Complete(new TargetLinkEndpoint(host.AuthorizeSender(target, address), context.Link), target.Credit);
                            return;
                        }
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
        _topicScheduler = _timeProvider.CreateTimer(PublishScheduled, null, Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
        RescheduleTopicScheduler();
    }

    internal void AdvanceTime()
    {
        lock (_queueSync)
        {
            foreach (var topic in _topics.Values)
            {
                topic.Publisher.PublishDue();
            }

            foreach (var queue in _queues.Values)
            {
                queue.Queue.ProcessTimeChange();
            }

            RescheduleTopicScheduler();
        }
    }

    private void RescheduleTopicScheduler()
    {
        lock (_queueSync)
        {
            if (_topicScheduler is null || !_started || _disposed)
            {
                return;
            }

            var earliest = DateTimeOffset.MaxValue;
            foreach (var topic in _topics.Values)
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

            try
            {
                _topicScheduler.Change(delay, Timeout.InfiniteTimeSpan);
            }
            catch (ObjectDisposedException)
            {
            }
        }
    }

    private void PublishScheduled(object? state)
    {
        if (!Monitor.TryEnter(_queueSync))
        {
            // A one-shot timer fired while another broker operation held the lock: retry shortly.
            try
            {
                _topicScheduler?.Change(FailedTopicPublishRetry, Timeout.InfiniteTimeSpan);
            }
            catch (ObjectDisposedException)
            {
            }

            return;
        }

        var retryFailedPublish = false;
        try
        {
            if (!_started)
            {
                return;
            }

            foreach (var topic in _topics.Values)
            {
                try
                {
                    topic.Publisher.PublishDue();
                }
                catch (Exception ex) when (ex is Microsoft.Data.Sqlite.SqliteException or AmqpException or InvalidDataException or ArgumentException or InvalidOperationException)
                {
                    // Leave the scheduled row in place for retry after a failed publish.
                    retryFailedPublish = true;
                    using var operation = Telemetry.StartOperation("publish", targetKind: "topic", targetIdentity: topic.Configuration.Name);
                }
            }
        }
        finally
        {
            Monitor.Exit(_queueSync);
        }

        if (retryFailedPublish)
        {
            lock (_queueSync)
            {
                if (_topicScheduler is not null && _started && !_disposed)
                {
                    try
                    {
                        _topicScheduler.Change(FailedTopicPublishRetry, Timeout.InfiniteTimeSpan);
                    }
                    catch (ObjectDisposedException)
                    {
                    }
                }
            }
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
        _topicScheduler?.Dispose();
        _topicScheduler = null;
        if (_store is not null)
        {
            _store.Added -= AddQueue;
            _store.Updated -= UpdateQueue;
            _store.Removed -= RemoveQueue;
            _store.RemoveLiveQueue = null;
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
            lock (_queueSync)
            {
                foreach (var queue in _queues.Values)
                {
                    queue.Dispose();
                }

                foreach (var topic in _topics.Values)
                {
                    topic.Scheduled.Dispose();
                }

                _transactionsByConnection.Clear();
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
                delivery.Tag = delivery.UserToken is ReceiveContext { UserToken: string token }
                    ? Convert.FromHexString(token)
                    : Guid.NewGuid().ToByteArray();
            }
            else if (protocolEvent.Id == EventId.LinkLocalOpen)
            {
                ((Attach)protocolEvent.Context).MaxMessageSize = MaxMessageSize;
            }
        }
    }

    internal static Message DecodeDelivery(Broker.ReceivedMessage received, bool peek = false)
    {
        var message = Message.Decode(new ByteBuffer(received.Payload, 0, received.Payload.Length, received.Payload.Length));
        message.Header ??= new Header();
        message.Header.DeliveryCount = (uint)Math.Max(0, received.DeliveryCount - 1);
        message.MessageAnnotations ??= new MessageAnnotations();
        message.MessageAnnotations[new Amqp.Types.Symbol("x-opt-sequence-number")] = received.SequenceNumber;
        message.MessageAnnotations[new Amqp.Types.Symbol("x-opt-enqueued-time")] = received.EnqueuedTime.UtcDateTime;
        if (received.ExpiresAt is { } expiry && (!peek || received.Message.TimeToLive is not null))
        {
            message.Properties ??= new Properties();
            message.Properties.AbsoluteExpiryTime = expiry.UtcDateTime;
        }
        if (received.LockedUntil is { } deadline)
        {
            message.MessageAnnotations[new Amqp.Types.Symbol("x-opt-locked-until")] = deadline.UtcDateTime;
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
        message.MessageAnnotations?[new Amqp.Types.Symbol("x-opt-scheduled-enqueue-time")] switch
        {
            null => null,
            DateTime dateTime => new DateTimeOffset(dateTime),
            DateTimeOffset dateTimeOffset => dateTimeOffset,
            _ => throw new InvalidDataException("Invalid scheduled enqueue time.")
        };

    internal static Broker.Message StoredEnvelope(Message message, byte[] payload, TimeSpan? ttl = null,
        bool captureBody = false, IReadOnlyList<Broker.DuplicateCheck>? duplicateChecks = null) => new()
        {
            Payload = payload,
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

    internal static byte[] EncodeSend(Message message)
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

        return bytes.Buffer.AsSpan(bytes.Offset, bytes.Length).ToArray();
    }

    internal static TimeSpan? MessageTtl(Message message) =>
        message.Header is { Ttl: > 0 and < uint.MaxValue } header ? TimeSpan.FromMilliseconds(header.Ttl) : null;

    private static void PrepareQueueSend(Message message, Broker.MessageQueue queue,
        List<(Broker.MessageQueue, Broker.Message, DateTimeOffset?)> pending)
    {
        var encoded = EncodeSend(message);
        pending.Add((queue, StoredEnvelope(message, encoded, MessageTtl(message),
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
        internal bool DeleteEntity(Func<bool> commitDeletion) => queue.DeleteEntity(commitDeletion);
        internal void Dispose() => queue.Dispose();

        public void Process(MessageContext messageContext)
        {
            using var operation = Telemetry.StartOperation("publish", deferTrace: true, targetKind: "queue", targetIdentity: queue.Name);
            if (Deleted)
            {
                messageContext.Complete(new Error(ErrorCode.NotFound) { Description = "The messaging entity could not be found." });
                return;
            }
            if (messageContext.Message.Encode().Length > MaxMessageSize)
            {
                messageContext.Complete(new Error(SizeExceeded));
                return;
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

                    host.StageQueueSend(messageContext.Link.Session.Connection, transactional.TxnId, this, queue, messages);
                    CompleteListenerMessage(messageContext, new TransactionalState
                    {
                        TxnId = transactional.TxnId,
                        Outcome = new Accepted()
                    });
                    operation?.Succeed();
                    return;
                }
                var pending = new List<(Broker.MessageQueue, Broker.Message, DateTimeOffset?)>(messages.Count);
                foreach (var message in messages)
                {
                    if (queue.RequiresSession && string.IsNullOrWhiteSpace(message.Properties?.GroupId))
                    {
                        throw new AmqpException(ErrorCode.InvalidField,
                            "SessionId is required when sending to a session-enabled entity.");
                    }

                    PrepareQueueSend(message, queue, pending);
                }
                lock (queue.SyncRoot)
                {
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
                    var version = queue.ChangeVersion;
                    var received = TryReceive(link, mode);
                    if (received is not null)
                    {
                        return Delivery(link, received, queue.Name);
                    }

                    if (link.IsClosed || link.IsDraining || !CanWait(link))
                    {
                        return null!;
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

                    var received = queue.Receive(mode);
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
