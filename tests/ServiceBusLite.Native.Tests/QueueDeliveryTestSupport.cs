using System.Net;
using System.Net.Sockets;
using System.Text;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Encoding;
using Microsoft.Azure.Amqp.Framing;
using Microsoft.Azure.Amqp.Sasl;
using Microsoft.Azure.Amqp.Transport;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.QueueDelivery;
using ServiceBusLite.Native.Transport;

namespace ServiceBusLite.Native.Tests;

internal sealed class QueueDeliveryFixture : IDisposable
{
    private QueueDeliveryFixture(
        int port,
        NativeEntityRegistry registry,
        QueueDeliveryHook hook,
        NativeListener listener)
    {
        Port = port;
        Registry = registry;
        Hook = hook;
        Listener = listener;
    }

    public int Port { get; }
    public NativeEntityRegistry Registry { get; }
    public QueueDeliveryHook Hook { get; }
    public NativeListener Listener { get; }

    public static QueueDeliveryFixture Start(
        Action<NativeEntityRegistry> configure,
        int maxReceiveCredit = 100,
        int maxOutboundInFlight = 100,
        int maxMessageSize = AmqpMessageCodec.MaxMessageSize,
        TimeProvider? timeProvider = null)
    {
        int port = FreePort();
        var registry = new NativeEntityRegistry();
        configure(registry);
        var hook = new QueueDeliveryHook();
        var listener = new NativeListener(new NativeListenerOptions
        {
            Port = port,
            MaxReceiveCredit = maxReceiveCredit,
            MaxOutboundInFlight = maxOutboundInFlight,
            MaxMessageSize = maxMessageSize,
            OperationTimeout = TimeSpan.FromSeconds(5),
            ShutdownTimeout = TimeSpan.FromSeconds(2),
            TimeProvider = timeProvider ?? TimeProvider.System,
        }, registry, new NativeListenerHooks { Delivery = hook });
        listener.Start();
        return new QueueDeliveryFixture(port, registry, hook, listener);
    }

    public void Dispose()
    {
        Listener.Dispose();
        Hook.Dispose();
    }

    public static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}

internal static class QueueDeliveryClient
{
    public const uint TimeoutMilliseconds = 5000;

    public static async Task<AmqpConnection> ConnectAsync(int port)
    {
        var factory = new AmqpConnectionFactory();
        return await factory.OpenConnectionAsync(
            new Uri($"amqp://127.0.0.1:{port}"),
            new SaslAnonymousHandler("ANONYMOUS"),
            TimeSpan.FromSeconds(5));
    }

    public static async Task<AmqpSession> OpenSessionAsync(AmqpConnection connection)
    {
        var session = connection.CreateSession(new AmqpSessionSettings());
        await session.OpenAsync(TimeSpan.FromSeconds(5));
        return session;
    }

    public static AmqpLinkSettings SenderSettings(string address) => new()
    {
        LinkName = "s-" + Guid.NewGuid().ToString("N"),
        Role = false,
        Source = new Source(),
        Target = new Target { Address = address },
        InitialDeliveryCount = 0,
    };

    public static AmqpLinkSettings ReceiverSettings(
        string address,
        uint credit = 10,
        SettleMode settleMode = SettleMode.SettleOnDispose,
        bool autoSendFlow = true)
    {
        return new AmqpLinkSettings
        {
            LinkName = "r-" + Guid.NewGuid().ToString("N"),
            Role = true,
            Source = new Source { Address = address },
            Target = new Target(),
            TotalLinkCredit = credit,
            AutoSendFlow = autoSendFlow,
            SettleType = settleMode,
        };
    }

    public static async Task<AmqpLink> OpenLinkAsync(AmqpSession session, AmqpLinkSettings settings)
    {
        AmqpLink link = settings.Role == true
            ? new ReceivingAmqpLink(session, settings)
            : new SendingAmqpLink(session, settings);
        await link.OpenAsync(TimeSpan.FromSeconds(5));
        return link;
    }

    public static async Task<AmqpLink?> TryOpenLinkAsync(AmqpSession session, AmqpLinkSettings settings)
    {
        try
        {
            return await OpenLinkAsync(session, settings);
        }
        catch (AmqpException)
        {
            return null;
        }
    }

    public static async Task<Outcome> SendAsync(SendingAmqpLink link, byte[] wire)
    {
        using AmqpMessage message = MessageFromWire(wire);
        return await SendAsync(link, message);
    }

    public static async Task<Outcome> SendAsync(SendingAmqpLink link, AmqpMessage message)
    {
        return await link.SendMessageAsync(
            message,
            new ArraySegment<byte>(Guid.NewGuid().ToByteArray()),
            AmqpConstants.NullBinary,
            TimeSpan.FromSeconds(5));
    }

    public static async Task<Outcome> SendBatchAsync(SendingAmqpLink link, params byte[][] inner)
    {
        using AmqpMessage message = CreateBatchMessage(inner);
        return await SendAsync(link, message);
    }

    public static AmqpMessage CreateBatchMessage(params byte[][] inner)
    {
        var sections = new Data[inner.Length];
        for (int index = 0; index < inner.Length; index++)
        {
            sections[index] = new Data { Value = new ArraySegment<byte>(inner[index]) };
        }

        var message = AmqpMessage.Create(sections);
        message.MessageFormat = AmqpMessageCodec.BatchedMessageFormat;
        return message;
    }

    public static AmqpMessage MessageFromWire(byte[] wire) =>
        AmqpMessage.CreateAmqpStreamMessage(
            new BufferListStream([new ArraySegment<byte>(wire)]),
            payloadInitialized: true);

    public static byte[] EncodeMessage(
        string? id,
        string body,
        Dictionary<string, object?>? properties = null,
        string? sessionId = null,
        DateTime? scheduledEnqueueTime = null,
        uint? ttlMilliseconds = null)
    {
        var annotations = new List<KeyValuePair<object?, object?>>();
        if (scheduledEnqueueTime is { } scheduled)
        {
            annotations.Add(new(new AmqpSymbol("x-opt-scheduled-enqueue-time"), scheduled));
        }

        uint propertyMask = 0;
        if (id is not null)
        {
            propertyMask |= 0x1;
        }

        if (sessionId is not null)
        {
            propertyMask |= 0x400;
        }

        uint headerMask = ttlMilliseconds.HasValue ? 0x4u : 0u;
        return AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Header = headerMask == 0 ? null : new AmqpHeader { Ttl = ttlMilliseconds, FieldMask = headerMask },
            MessageAnnotations = annotations.Count == 0
                ? null
                : new AmqpAnnotationCollection(annotations),
            Properties = propertyMask == 0 && id is null && sessionId is null
                ? null
                : new AmqpProperties
                {
                    MessageId = id,
                    Subject = id,
                    GroupId = sessionId,
                    FieldMask = propertyMask | (id is null ? 0u : 0x8u),
                },
            ApplicationProperties = properties,
            Body = AmqpBody.FromData([Encoding.UTF8.GetBytes(body)]),
        });
    }

    public static async Task<AmqpMessage> ReceiveAsync(ReceivingAmqpLink link, int timeoutMilliseconds = (int)TimeoutMilliseconds)
    {
        return await link.ReceiveMessageAsync(TimeSpan.FromMilliseconds(timeoutMilliseconds)) ??
            throw new TimeoutException("Timed out waiting for an AMQP delivery.");
    }

    public static async Task<Outcome> DisposeAsync(
        ReceivingAmqpLink link,
        AmqpMessage message,
        Outcome outcome,
        bool batchable = false)
    {
        return await link.DisposeMessageAsync(
            message.DeliveryTag,
            outcome,
            batchable,
            TimeSpan.FromSeconds(5));
    }

    public static byte[] ReadRaw(AmqpMessage message)
    {
        var stream = message.ToStream();
        long position = stream.Position;
        try
        {
            stream.Position = 0;
            using var copy = new MemoryStream();
            stream.CopyTo(copy);
            return copy.ToArray();
        }
        finally
        {
            stream.Position = position;
        }
    }

    public static AmqpEnvelope Envelope(AmqpMessage message) =>
        AmqpMessageCodec.DecodeEnvelope(ReadRaw(message));

    public static string ReadBody(AmqpMessage message) =>
        Encoding.UTF8.GetString(Envelope(message).Body.DataBytes.Span);

    public static async Task UntilAsync(Func<bool> condition, string description, int timeoutMilliseconds = 5000)
    {
        long deadline = Environment.TickCount64 + timeoutMilliseconds;
        while (!condition())
        {
            if (Environment.TickCount64 >= deadline)
            {
                throw new TimeoutException("Timed out waiting for " + description + ".");
            }

            await Task.Delay(10);
        }
    }
}

internal sealed class FixedTimeProvider(DateTimeOffset now) : TimeProvider
{
    private DateTimeOffset _now = now;

    public override DateTimeOffset GetUtcNow() => _now;

    public void Advance(TimeSpan delta)
    {
        _now += delta;
    }
}

internal sealed class CountingTimeProvider : TimeProvider
{
    private int _timers;

    public int TimerCount => Volatile.Read(ref _timers);

    public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
    {
        Interlocked.Increment(ref _timers);
        return base.CreateTimer(callback, state, dueTime, period);
    }
}
