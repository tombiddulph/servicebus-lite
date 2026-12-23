using System.Net;
using System.Net.Sockets;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Encoding;
using Microsoft.Azure.Amqp.Framing;
using Microsoft.Azure.Amqp.Sasl;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.Sessions;
using ServiceBusLite.Native.Transport;
using Xunit;

namespace ServiceBusLite.Native.Tests;

internal static class SessionTestSupport
{
    internal static readonly TimeSpan CallTimeout = TimeSpan.FromSeconds(10);
    internal static readonly DateTimeOffset Now = new(2026, 3, 2, 12, 0, 0, TimeSpan.Zero);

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

    internal static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    internal static async Task<AmqpConnection> ConnectAsync(int port)
    {
        var factory = new AmqpConnectionFactory();
        return await factory.OpenConnectionAsync(
            new Uri($"amqp://127.0.0.1:{port}"),
            new SaslAnonymousHandler("ANONYMOUS"),
            CallTimeout);
    }

    internal static async Task<AmqpSession> OpenSessionAsync(AmqpConnection connection)
    {
        AmqpSession session = connection.CreateSession(new AmqpSessionSettings());
        await session.OpenAsync(CallTimeout);
        return session;
    }

    internal static ReceivingAmqpLink CreateReceiverLink(
        AmqpSession session,
        string linkName,
        string address,
        string? sessionId,
        long? timeoutMs = null,
        bool exclusiveFilter = true,
        uint credit = 10)
    {
        var filterSet = new FilterSet();
        if (exclusiveFilter)
        {
            filterSet[new AmqpSymbol(NativeSessions.SessionFilterKey)] = sessionId!;
        }

        var settings = new AmqpLinkSettings
        {
            LinkName = linkName,
            Role = true,
            Source = new Source { Address = address, FilterSet = filterSet },
            Target = new Target(),
            TotalLinkCredit = credit,
            AutoSendFlow = credit > 0,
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

    internal static async Task<ReceivingAmqpLink> OpenReceiverLinkAsync(
        AmqpSession session,
        string linkName,
        string address,
        string? sessionId,
        long? timeoutMs = null,
        bool exclusiveFilter = true,
        uint credit = 10)
    {
        ReceivingAmqpLink link = CreateReceiverLink(
            session, linkName, address, sessionId, timeoutMs, exclusiveFilter, credit);
        await link.OpenAsync(CallTimeout);
        return link;
    }

    internal static async Task<AmqpMessage> ReceiveAsync(ReceivingAmqpLink link)
    {
        AmqpMessage? message = await link.ReceiveMessageAsync(CallTimeout);
        Assert.NotNull(message);
        return message;
    }

    internal static async Task WaitUntilAsync(Func<bool> condition, string description)
    {
        long deadline = Environment.TickCount64 + (long)CallTimeout.TotalMilliseconds;
        while (!condition())
        {
            if (Environment.TickCount64 >= deadline)
            {
                throw new TimeoutException($"Timed out waiting for {description}.");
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
            }
        }
    }
}

internal sealed class FixedTimeProvider(DateTimeOffset now) : TimeProvider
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

internal sealed class SessionDeliveryTestHook(NativeSessions sessions) : NativeDeliveryHook
{
    private readonly System.Collections.Concurrent.ConcurrentDictionary<long, NativeLinkHandle> _links = [];

    internal NativeLinkHandle? LastSessionLink =>
        _links.Values.OrderBy(link => link.Id).LastOrDefault();

    public override ValueTask<NativeInboundResult> OnInboundMessageAsync(
        NativeLinkHandle link,
        AmqpMessage message,
        CancellationToken cancellationToken) =>
        ValueTask.FromResult(NativeInboundResult.Reject(new AmqpException(
            AmqpErrorCode.NotImplemented, "Sending is not enabled in session hook tests.")));

    public override void OnLinkOpened(NativeLinkHandle link)
    {
        if (link.Kind == NativeLinkKind.Session)
        {
            _links[link.Id] = link;
        }

        Pump(link);
    }

    public override void OnOutboundCredit(NativeLinkHandle link, bool drain)
    {
        if (!drain)
        {
            Pump(link);
        }
    }

    public override void OnOutboundDisposition(NativeLinkHandle link, Delivery delivery)
    {
    }

    public override void OnLinkClosed(NativeLinkHandle link, Exception? error)
    {
        _links.TryRemove(link.Id, out _);
    }

    private void Pump(NativeLinkHandle link)
    {
        if (link.Kind != NativeLinkKind.Session)
        {
            return;
        }

        while (link.IsOpen && link.LinkCredit > 0 && link.HasOutboundCapacity())
        {
            NativeSessionReceiveResult result = sessions.TryReceive(link, ReceiveMode.PeekLock);
            if (result.Outcome == NativeSessionReceiveOutcome.LockLost)
            {
                link.Close(NativeSessions.SessionLockLost());
                return;
            }

            if (result.Outcome != NativeSessionReceiveOutcome.Received ||
                result.Message is null || result.Lease is null)
            {
                return;
            }

            AmqpMessage delivery = AmqpMessageCodec.CreateDelivery(result.Message);
            try
            {
                if (link.TrySendDelivery(delivery))
                {
                    continue;
                }
            }
            catch (Exception exception) when (
                exception is AmqpException or InvalidOperationException or ObjectDisposedException)
            {
            }

            delivery.Dispose();
            if (result.Message.LockToken is { } token)
            {
                result.Lease.Queue.Abandon(token);
            }

            return;
        }
    }
}

internal sealed class SessionListenerFixture : IDisposable
{
    private readonly NativeEntityRegistry _registry = new();

    internal SessionListenerFixture(
        MessageQueue queue,
        TimeProvider? timeProvider = null,
        Func<bool>? isReady = null)
    {
        TimeProvider clock = timeProvider ?? TimeProvider.System;
        Port = SessionTestSupport.FreePort();
        Sessions = new NativeSessions(_registry, clock, isReady);
        Delivery = new SessionDeliveryTestHook(Sessions);
        Listener = new NativeListener(
            new NativeListenerOptions
            {
                Port = Port,
                ShutdownTimeout = TimeSpan.FromSeconds(2),
                OperationTimeout = SessionTestSupport.CallTimeout,
                TimeProvider = clock,
            },
            _registry,
            new NativeListenerHooks
            {
                SessionAttach = Sessions,
                Delivery = Delivery,
                ConnectionEvent = connectionEvent => Events.Enqueue(connectionEvent),
            });
        Binding = _registry.Register(queue.Name, queue);
        Listener.Start();
    }

    internal int Port { get; }
    internal NativeSessions Sessions { get; }
    internal NativeEntityBinding Binding { get; }
    internal SessionDeliveryTestHook Delivery { get; }
    internal NativeListener Listener { get; }
    internal System.Collections.Concurrent.ConcurrentQueue<NativeConnectionEvent> Events { get; } = new();

    public void Dispose()
    {
        Listener.Dispose();
        Sessions.Dispose();
    }
}
