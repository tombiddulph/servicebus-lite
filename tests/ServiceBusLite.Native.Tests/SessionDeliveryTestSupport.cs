using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Encoding;
using Microsoft.Azure.Amqp.Framing;
using Microsoft.Azure.Amqp.Sasl;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.QueueDelivery;
using ServiceBusLite.Native.Security;
using ServiceBusLite.Native.Sessions;
using ServiceBusLite.Native.Transport;
using ServiceBusLite.Security;

namespace ServiceBusLite.Native.Tests;

internal sealed class SessionDeliveryFixture : IDisposable
{
    private readonly NativeCbsEndpoint? _cbs;

    internal SessionDeliveryFixture(
        MessageQueue queue,
        TimeProvider? timeProvider = null,
        LocalSecurityOptions? security = null,
        X509Certificate2? tlsCertificate = null)
    {
        ArgumentNullException.ThrowIfNull(queue);
        TimeProvider clock = timeProvider ?? TimeProvider.System;
        var registry = new NativeEntityRegistry();
        Sessions = new NativeSessions(registry, clock);
        Hook = new QueueDeliveryHook(Sessions);
        NativeGrants? grants = security is null ? null : new NativeGrants(security);
        _cbs = grants is null ? null : new NativeCbsEndpoint(grants.Validate, clock);
        Binding = registry.Register(queue.Name, queue);
        (Listener, Port) = NativeTestPortBinder.StartListener(candidatePort =>
            new NativeListener(
                new NativeListenerOptions
                {
                    Port = candidatePort,
                    ShutdownTimeout = TimeSpan.FromSeconds(2),
                    OperationTimeout = SessionDeliveryClient.CallTimeout,
                    TimeProvider = clock,
                    TlsCertificate = tlsCertificate,
                },
                registry,
                new NativeListenerHooks
                {
                    SessionAttach = Sessions,
                    Delivery = Hook,
                    Grants = grants,
                    Cbs = _cbs,
                    ConnectionEvent = connectionEvent => Events.Enqueue(connectionEvent),
                }));
    }

    internal int Port { get; }
    internal NativeSessions Sessions { get; }
    internal QueueDeliveryHook Hook { get; }
    internal NativeEntityBinding Binding { get; }
    internal NativeListener Listener { get; }
    internal ConcurrentQueue<NativeConnectionEvent> Events { get; } = new();

    public void Dispose()
    {
        Listener.Dispose();
        Hook.Dispose();
        Sessions.Dispose();
        _cbs?.Dispose();
    }
}

internal static class SessionDeliveryClient
{
    internal static readonly TimeSpan CallTimeout = TimeSpan.FromSeconds(10);

    internal static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    internal static Message CreateMessage(string body, string sessionId)
    {
        byte[] payload = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Properties = new AmqpProperties
            {
                MessageId = body,
                GroupId = sessionId,
                FieldMask = 0x401,
            },
            Body = AmqpBody.FromValue(body),
        });
        return new Message
        {
            MessageId = body,
            SessionId = sessionId,
            Payload = payload,
        };
    }

    internal static async Task<AmqpConnection> ConnectAsync(int port)
    {
        var factory = new AmqpConnectionFactory();
        return await factory.OpenConnectionAsync(
            new Uri($"amqp://127.0.0.1:{port}"),
            new SaslAnonymousHandler("ANONYMOUS"),
            CallTimeout);
    }

    internal static async Task<AmqpConnection> ConnectTlsAsync(int port, X509Certificate2 certificate)
    {
        var factory = new AmqpConnectionFactory();
        factory.TlsSettings.CertificateValidationCallback =
            (_, presented, _, _) => presented is not null &&
                presented.GetCertHashString(System.Security.Cryptography.HashAlgorithmName.SHA256) ==
                certificate.GetCertHashString(System.Security.Cryptography.HashAlgorithmName.SHA256);
        return await factory.OpenConnectionAsync(
            new Uri($"amqps://127.0.0.1:{port}"),
            new SaslAnonymousHandler("ANONYMOUS"),
            CallTimeout);
    }

    internal static async Task<AmqpSession> OpenSessionAsync(AmqpConnection connection)
    {
        AmqpSession session = connection.CreateSession(new AmqpSessionSettings());
        await session.OpenAsync(CallTimeout);
        return session;
    }

    internal static ReceivingAmqpLink CreateSessionReceiver(
        AmqpSession session,
        string linkName,
        string address,
        string? sessionId,
        uint credit = 10,
        bool autoSendFlow = true,
        long? timeoutMs = null)
    {
        var filterSet = new FilterSet
        {
            [new AmqpSymbol(NativeSessions.SessionFilterKey)] = sessionId!,
        };
        var settings = new AmqpLinkSettings
        {
            LinkName = linkName,
            Role = true,
            Source = new Source { Address = address, FilterSet = filterSet },
            Target = new Target(),
            TotalLinkCredit = credit,
            AutoSendFlow = autoSendFlow && credit > 0,
            SettleType = SettleMode.SettleOnDispose,
        };
        if (timeoutMs is { } timeout)
        {
            settings.Properties = new Fields
            {
                [new AmqpSymbol(NativeSessions.TimeoutKey)] = timeout,
            };
        }

        return new ReceivingAmqpLink(session, settings);
    }

    internal static async Task<ReceivingAmqpLink> OpenSessionReceiverAsync(
        AmqpSession session,
        string linkName,
        string address,
        string? sessionId,
        uint credit = 10,
        bool autoSendFlow = true,
        long? timeoutMs = null)
    {
        ReceivingAmqpLink link = CreateSessionReceiver(
            session, linkName, address, sessionId, credit, autoSendFlow, timeoutMs);
        await link.OpenAsync(CallTimeout);
        return link;
    }

    internal static async Task<AmqpMessage> ReceiveAsync(
        ReceivingAmqpLink link,
        int timeoutMilliseconds = 5000)
    {
        return await link.ReceiveMessageAsync(TimeSpan.FromMilliseconds(timeoutMilliseconds)) ??
            throw new TimeoutException("Timed out waiting for an AMQP delivery.");
    }

    internal static async Task<Outcome> DisposeAsync(
        ReceivingAmqpLink link,
        AmqpMessage message,
        Outcome outcome,
        bool batchable = false)
    {
        return await link.DisposeMessageAsync(
            message.DeliveryTag,
            outcome,
            batchable,
            CallTimeout);
    }

    internal static string ReadBody(AmqpMessage message)
    {
        AmqpEnvelope envelope = Envelope(message);
        return envelope.Body.Value as string ??
            Encoding.UTF8.GetString(envelope.Body.DataBytes.Span);
    }

    internal static AmqpEnvelope Envelope(AmqpMessage message) =>
        AmqpMessageCodec.DecodeEnvelope(ReadRaw(message));

    internal static byte[] ReadRaw(AmqpMessage message)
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

    internal static async Task WaitUntilAsync(
        Func<bool> condition,
        string description,
        int timeoutMilliseconds = 5000)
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

    internal static async Task CloseConnectionAsync(AmqpConnection connection)
    {
        try
        {
            await connection.CloseAsync(TimeSpan.FromSeconds(2));
        }
        catch (Exception)
        {
            try
            {
                connection.Abort();
            }
            catch (Exception)
            {
                // The connection is already closed.
            }
        }
    }

    internal static async Task CloseLinkAsync(AmqpLink link)
    {
        try
        {
            await link.CloseAsync(TimeSpan.FromSeconds(2));
        }
        catch (Exception)
        {
            try
            {
                link.Abort();
            }
            catch (Exception)
            {
                // The link is already closed.
            }
        }
    }
}

internal sealed class SessionDeliveryClock(DateTimeOffset now) : TimeProvider
{
    private readonly Lock _gate = new();
    private DateTimeOffset _now = now;

    internal void Advance(TimeSpan by)
    {
        lock (_gate)
        {
            _now = _now.Add(by);
        }
    }

    public override DateTimeOffset GetUtcNow()
    {
        lock (_gate)
        {
            return _now;
        }
    }
}
