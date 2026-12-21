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

    public AmqpHost(int port, QueueMetadataStore? store = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(port);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(port, 65535);

        _host = new ContainerHost(new Address($"amqp://127.0.0.1:{port}"));
        _store = store;
        if (store is null)
        {
            AddQueue("orders");
        }
        else
        {
            foreach (var queue in store.GetAll())
                AddQueue(queue.Name);
            store.Added += AddQueue;
            store.Removed += RemoveQueue;
        }
        _host.RegisterRequestProcessor("$cbs", new CbsProcessor());

        foreach (var listener in _host.Listeners)
        {
            listener.SASL.EnableAnonymousMechanism = true;
            listener.SASL.EnableMechanism("MSSBCBS", SaslProfile.Anonymous);
            listener.HandlerFactory = _ => new DeliveryTagHandler();
        }
    }

    private void AddQueue(string name)
    {
        var endpoint = new QueueEndpoint();
        _queues.Add(name, endpoint);
        // SDKs differ on whether a link address starts with a slash.
        foreach (var address in new[] { "/" + name, name })
        {
            _host.RegisterMessageProcessor(address, endpoint);
            _host.RegisterMessageSource(address, endpoint);
        }
    }

    private void RemoveQueue(string name)
    {
        if (!_queues.Remove(name, out var endpoint))
            return;
        endpoint.Deleted = true;
        foreach (var address in new[] { "/" + name, name })
        {
            _host.UnregisterMessageProcessor(address);
            _host.UnregisterMessageSource(address);
        }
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
            _store.Removed -= RemoveQueue;
        }
        _host.Close();
        _disposed = true;
    }

    private sealed class CbsProcessor : IRequestProcessor
    {
        public int Credit => 10;

        public void Process(RequestContext requestContext)
        {
            var response = new Message();
            response.ApplicationProperties = new ApplicationProperties();
            response.ApplicationProperties["status-code"] = 202;
            response.ApplicationProperties["status-description"] = "Accepted";
            requestContext.Complete(response);
        }
    }

    private sealed class DeliveryTagHandler : IHandler
    {
        public bool CanHandle(EventId id) => id is EventId.LinkLocalOpen or EventId.SendDelivery;

        public void Handle(Amqp.Handler.Event protocolEvent)
        {
            if (protocolEvent.Id == EventId.SendDelivery)
            {
                ((IDelivery)protocolEvent.Context).Tag = Guid.NewGuid().ToByteArray();
            }
            else if (protocolEvent.Id == EventId.LinkLocalOpen)
            {
                ((Attach)protocolEvent.Context).MaxMessageSize = 256 * 1024;
            }
        }
    }

    private sealed class QueueEndpoint : IMessageProcessor, IMessageSource
    {
        public volatile bool Deleted;
        private readonly object _sync = new();
        private readonly Queue<Message> _available = new();

        public int Credit => 100;

        public void Process(MessageContext messageContext)
        {
            using var operation = Telemetry.StartOperation("publish");
            if (Deleted)
            {
                messageContext.Complete(new Error(ErrorCode.NotFound) { Description = "The messaging entity could not be found." });
                return;
            }
            var encoded = messageContext.Message.Encode();
            if (encoded.Length > 256 * 1024)
            {
                messageContext.Complete(new Error("amqp:link:message-size-exceeded"));
                return;
            }
            lock (_sync)
            {
                _available.Enqueue(Message.Decode(encoded));
            }
            messageContext.Complete();
            operation?.Succeed();
        }

        public async Task<ReceiveContext> GetMessageAsync(ListenerLink link)
        {
            lock (_sync)
            {
                if (!Deleted && _available.TryDequeue(out var message))
                {
                    return Delivery(link, message);
                }
            }

            if (!link.IsDraining)
            {
                await Task.Delay(25).ConfigureAwait(false);
            }

            lock (_sync)
            {
                return !Deleted && _available.TryDequeue(out var message)
                    ? Delivery(link, message)
                    : null!;
            }
        }

        private static ReceiveContext Delivery(ListenerLink link, Message message)
        {
            using var operation = Telemetry.StartOperation("receive");
            var context = new ReceiveContext(link, message);
            operation?.Succeed();
            return context;
        }

        public void DisposeMessage(ReceiveContext receiveContext, DispositionContext dispositionContext)
        {
            using var operation = Telemetry.StartOperation("settlement");
            var message = receiveContext.Message;
            var outcome = dispositionContext.DeliveryState ?? new Released();
            dispositionContext.Link.DisposeMessage(message, outcome, true);
            if (outcome is not Accepted)
            {
                lock (_sync)
                {
                    _available.Enqueue(Message.Decode(message.Encode()));
                }
            }
            message.Dispose();
            operation?.Succeed();
        }
    }
}
