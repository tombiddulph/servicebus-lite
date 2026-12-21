namespace ServiceBusLite;

using Amqp;
using Amqp.Framing;
using Amqp.Handler;
using Amqp.Listener;
using Amqp.Sasl;
using ServiceBusLite.Administration;

public sealed class AmqpHost : IDisposable
{
    private readonly ContainerHost _host;
    private readonly QueueMetadataStore? _store;
    private readonly Dictionary<string, QueueEndpoint> _queues = new(StringComparer.OrdinalIgnoreCase);
    private volatile bool _started;
    private bool _disposed;

    public bool IsReady => _started;

    public AmqpHost(int port, QueueMetadataStore? store = null, bool listenOnAllInterfaces = false)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(port);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(port, 65535);

        var address = listenOnAllInterfaces ? "0.0.0.0" : "127.0.0.1";
        _host = new ContainerHost(new Address($"amqp://{address}:{port}"));
        _store = store;
        _host.AddressResolver = (_, attach) => ResolveQueueAddress(attach);
        if (store is null)
        {
            RegisterQueue(new Broker.MessageQueue("orders"), allowSend: true);
        }
        else
        {
            foreach (var queue in store.GetAll())
                AddQueue(queue);
            store.Added += AddQueue;
            store.Updated += UpdateQueue;
            store.Removed += RemoveQueue;
        }
        _host.RegisterLinkProcessor(new CbsLinkProcessor());

        foreach (var listener in _host.Listeners)
        {
            listener.SASL.EnableAnonymousMechanism = true;
            listener.SASL.EnableMechanism("MSSBCBS", SaslProfile.Anonymous);
            listener.HandlerFactory = _ => new DeliveryTagHandler();
        }
    }

    internal void AddTopic(Broker.Configuration.TopicConfiguration topic)
    {
        var subscriptions = new Dictionary<string, Broker.MessageQueue>(StringComparer.OrdinalIgnoreCase);
        foreach (var sub in topic.Subscriptions)
        {
            var path = $"{topic.Name}/Subscriptions/{sub.Name}";
            var queue = new Broker.MessageQueue(path, new Broker.QueueOptions
            {
                DefaultTimeToLive = sub.Properties.DefaultMessageTimeToLive ?? topic.Properties.DefaultMessageTimeToLive,
                MaxDeliveryCount = sub.Properties.MaxDeliveryCount ?? 10,
                LockDuration = sub.Properties.LockDuration ?? TimeSpan.FromMinutes(1),
                DeadLetterOnExpiration = sub.Properties.DeadLetteringOnMessageExpiration ?? false
            });
            subscriptions.Add(sub.Name, queue);
            RegisterQueue(queue, allowSend: false);
        }

        var publisher = new TopicEndpoint(topic, subscriptions);
        _host.RegisterMessageProcessor("/" + topic.Name.ToUpperInvariant(), publisher);
    }

    private void AddQueue(QueueMetadata metadata) =>
        RegisterQueue(new Broker.MessageQueue(metadata.Name, GetQueueOptions(metadata)), allowSend: true);

    private void UpdateQueue(QueueMetadata metadata)
    {
        if (_queues.TryGetValue(metadata.Name, out var endpoint))
            endpoint.UpdateOptions(GetQueueOptions(metadata));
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
        var endpoint = new QueueEndpoint(queue);
        endpoint.DeadLetters = new QueueEndpoint(queue.DeadLetterQueue);
        var management = new QueueManagement(queue);
        _queues.Add(name, endpoint);
        var address = "/" + name.ToUpperInvariant();
        if (allowSend)
            _host.RegisterMessageProcessor(address, endpoint);
        _host.RegisterMessageSource(address, endpoint);
        _host.RegisterMessageSource(address + "/$DEADLETTERQUEUE", endpoint.DeadLetters);
        _host.RegisterRequestProcessor(address + "/$MANAGEMENT", management);
    }

    private void RemoveQueue(string name)
    {
        if (!_queues.Remove(name, out var endpoint))
            return;
        endpoint.Deleted = true;
        endpoint.DeadLetters!.Deleted = true;
        var address = "/" + name.ToUpperInvariant();
        _host.UnregisterMessageProcessor(address);
        _host.UnregisterMessageSource(address);
        _host.UnregisterMessageSource(address + "/$DEADLETTERQUEUE");
        _host.UnregisterRequestProcessor(address + "/$MANAGEMENT");
    }

    private static string? ResolveQueueAddress(Attach attach)
    {
        var address = attach.Role
            ? (attach.Source as Source)?.Address
            : (attach.Target as Target)?.Address;
        if (string.IsNullOrWhiteSpace(address) || address == "$cbs")
            return null;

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

        _host.Open();
        _started = true;
    }

    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _started = false;
        if (_store is not null)
        {
            _store.Added -= AddQueue;
            _store.Updated -= UpdateQueue;
            _store.Removed -= RemoveQueue;
        }
        _host.Close();
        _disposed = true;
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
                ((Attach)protocolEvent.Context).MaxMessageSize = 256 * 1024;
            }
        }
    }

    internal static Message DecodeDelivery(Broker.ReceivedMessage received)
    {
        var message = Message.Decode(new ByteBuffer(received.Payload, 0, received.Payload.Length, received.Payload.Length));
        message.Header ??= new Header();
        message.Header.DeliveryCount = (uint)Math.Max(0, received.DeliveryCount - 1);
        message.MessageAnnotations ??= new MessageAnnotations();
        message.MessageAnnotations[new Amqp.Types.Symbol("x-opt-sequence-number")] = received.SequenceNumber;
        message.MessageAnnotations[new Amqp.Types.Symbol("x-opt-enqueued-time")] = received.EnqueuedTime.UtcDateTime;
        if (received.LockedUntil is { } deadline)
            message.MessageAnnotations[new Amqp.Types.Symbol("x-opt-locked-until")] = deadline.UtcDateTime;
        if (received.DeadLetterReason is { } reason)
        {
            message.ApplicationProperties ??= new ApplicationProperties();
            message.ApplicationProperties["DeadLetterReason"] = reason;
            if (received.DeadLetterDescription is { } description)
                message.ApplicationProperties["DeadLetterErrorDescription"] = description;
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

    private sealed class QueueEndpoint(Broker.MessageQueue queue) : IMessageProcessor, IMessageSource
    {
        public volatile bool Deleted;
        public QueueEndpoint? DeadLetters { get; set; }

        public int Credit => 100;

        internal void UpdateOptions(Broker.QueueOptions options) => queue.UpdateOptions(options);

        public void Process(MessageContext messageContext)
        {
            using var operation = Telemetry.StartOperation("publish");
            if (Deleted)
            {
                messageContext.Complete(new Error(ErrorCode.NotFound) { Description = "The messaging entity could not be found." });
                return;
            }
            if (messageContext.Message.Encode().Length > 256 * 1024)
            {
                messageContext.Complete(new Error("amqp:link:message-size-exceeded"));
                return;
            }
            try
            {
                var messages = BatchDecoder.Decode(messageContext.Message);
                var scheduledTimes = messages.Select(ScheduledEnqueueTime).ToArray();
                for (var index = 0; index < messages.Count; index++)
                {
                    var message = messages[index];
                    if (message.Properties?.GetMessageId() is null)
                    {
                        message.Properties ??= new Properties();
                        message.Properties.SetMessageId(Guid.NewGuid().ToString("N"));
                    }
                    var bytes = message.Encode();
                    var pending = new Broker.Message
                    {
                        Payload = bytes.Buffer.AsSpan(bytes.Offset, bytes.Length).ToArray(),
                        TimeToLive = message.Header is { Ttl: > 0 and < uint.MaxValue } header
                            ? TimeSpan.FromMilliseconds(header.Ttl) : null
                    };
                    if (scheduledTimes[index] is { } scheduledFor)
                        queue.Schedule(pending, scheduledFor);
                    else
                        queue.Enqueue(pending);
                }
            }
            catch (InvalidDataException)
            {
                messageContext.Complete(new Error("amqp:decode-error") { Description = "Malformed message or batch." });
                return;
            }
            messageContext.Complete();
            operation?.Succeed();
        }

        public async Task<ReceiveContext> GetMessageAsync(ListenerLink link)
        {
            var mode = link.SettleOnSend ? Broker.ReceiveMode.ReceiveAndDelete : Broker.ReceiveMode.PeekLock;
            var received = Deleted ? null : queue.Receive(mode);
            if (received is null && !link.IsDraining)
            {
                await Task.Delay(25).ConfigureAwait(false);
                if (!Deleted && !link.IsClosed)
                    received = queue.Receive(mode);
            }
            return received is null ? null! : Delivery(link, received);
        }

        private static ReceiveContext Delivery(ListenerLink link, Broker.ReceivedMessage received)
        {
            using var operation = Telemetry.StartOperation("receive");
            var context = new ReceiveContext(link, DecodeDelivery(received)) { UserToken = received.LockToken };
            operation?.Succeed();
            return context;
        }

        public void DisposeMessage(ReceiveContext receiveContext, DispositionContext dispositionContext)
        {
            using var operation = Telemetry.StartOperation("settlement");
            using var message = receiveContext.Message;
            var outcome = dispositionContext.DeliveryState ?? new Released();
            if (receiveContext.UserToken is string token)
            {
                var result = outcome switch
                {
                    Accepted => queue.Complete(token),
                    Rejected rejected => queue.DeadLetter(token,
                        rejected.Error?.Info?[new Amqp.Types.Symbol("DeadLetterReason")] as string ?? "DeadLettered",
                        rejected.Error?.Info?[new Amqp.Types.Symbol("DeadLetterErrorDescription")] as string),
                    Modified { UndeliverableHere: true } => queue.Defer(token),
                    _ => queue.Abandon(token)
                };
                if (result != Broker.SettlementResult.Success)
                {
                    dispositionContext.Link.DisposeMessage(message, new Rejected
                    {
                        Error = new Error("com.microsoft:message-lock-lost")
                    }, true);
                    return;
                }
            }
            dispositionContext.Link.DisposeMessage(message, new Accepted(), true);
            operation?.Succeed();
        }
    }
}
