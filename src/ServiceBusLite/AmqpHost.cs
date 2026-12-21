namespace ServiceBusLite;

using Amqp;
using Amqp.Framing;
using Amqp.Handler;
using Amqp.Listener;
using Amqp.Sasl;

public sealed class AmqpHost : IDisposable
{
    private readonly ContainerHost _host;
    private readonly OrdersQueue _queue = new();
    private bool _started;
    private bool _disposed;

    public AmqpHost(int port)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(port);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(port, 65535);

        _host = new ContainerHost(new Address($"amqp://127.0.0.1:{port}"));
        // SDKs differ on whether a link address starts with a slash.
        foreach (var address in new[] { "/orders", "orders" })
        {
            _host.RegisterMessageProcessor(address, _queue);
            _host.RegisterMessageSource(address, _queue);
        }
        _host.RegisterRequestProcessor("$cbs", new CbsProcessor());

        foreach (var listener in _host.Listeners)
        {
            listener.SASL.EnableAnonymousMechanism = true;
            listener.SASL.EnableMechanism("MSSBCBS", SaslProfile.Anonymous);
            listener.HandlerFactory = _ => new DeliveryTagHandler();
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

    private sealed class OrdersQueue : IMessageProcessor, IMessageSource
    {
        private readonly object _sync = new();
        private readonly Queue<Message> _available = new();

        public int Credit => 100;

        public void Process(MessageContext messageContext)
        {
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
        }

        public async Task<ReceiveContext> GetMessageAsync(ListenerLink link)
        {
            lock (_sync)
            {
                if (_available.TryDequeue(out var message))
                {
                    return new ReceiveContext(link, message);
                }
            }

            if (!link.IsDraining)
            {
                await Task.Delay(25).ConfigureAwait(false);
            }

            lock (_sync)
            {
                return _available.TryDequeue(out var message)
                    ? new ReceiveContext(link, message)
                    : null!;
            }
        }

        public void DisposeMessage(ReceiveContext receiveContext, DispositionContext dispositionContext)
        {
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
        }
    }
}
