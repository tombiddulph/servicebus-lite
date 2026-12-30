using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Encoding;
using Microsoft.Azure.Amqp.Framing;
using Microsoft.Azure.Amqp.Sasl;
using Microsoft.Azure.Amqp.Transaction;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.Security;
using ServiceBusLite.Native.Transactions;
using ServiceBusLite.Native.Transport;
using Xunit;

namespace ServiceBusLite.Native.Tests;

internal sealed class TransactionListenerFixture : IDisposable
{
    private readonly NativeCbsEndpoint? _cbs;
    private readonly bool _ownsTransactions;

    private TransactionListenerFixture(
        int port,
        NativeEntityRegistry registry,
        NativeTransactions transactions,
        TransactionTestDeliveryHook delivery,
        NativeListener listener,
        NativeCbsEndpoint? cbs,
        bool ownsTransactions,
        ConcurrentQueue<NativeConnectionEvent> events)
    {
        Port = port;
        Registry = registry;
        Transactions = transactions;
        Delivery = delivery;
        Listener = listener;
        _cbs = cbs;
        _ownsTransactions = ownsTransactions;
        Events = events;
    }

    public int Port { get; }
    public NativeEntityRegistry Registry { get; }
    public NativeTransactions Transactions { get; }
    public TransactionTestDeliveryHook Delivery { get; }
    public NativeListener Listener { get; }
    public ConcurrentQueue<NativeConnectionEvent> Events { get; }

    public static TransactionListenerFixture Start(
        Action<NativeEntityRegistry> configure,
        Func<NativeEntityRegistry, NativeTransactions>? transactionsFactory = null,
        NativeGrants? grants = null,
        X509Certificate2? certificate = null,
        TimeProvider? timeProvider = null)
    {
        int port = FreePort();
        var registry = new NativeEntityRegistry();
        configure(registry);
        bool ownsTransactions = transactionsFactory is null;
        NativeTransactions transactions = transactionsFactory?.Invoke(registry) ??
            new NativeTransactions(new NativeTransactionOptions
            {
                Grants = grants,
                TimeProvider = timeProvider ?? TimeProvider.System,
                Registry = registry,
            });
        var delivery = new TransactionTestDeliveryHook(transactions);
        NativeCbsEndpoint? cbs = grants is null
            ? null
            : new NativeCbsEndpoint(grants.Validate, timeProvider ?? TimeProvider.System);
        var events = new ConcurrentQueue<NativeConnectionEvent>();
        var listener = new NativeListener(new NativeListenerOptions
        {
            Port = port,
            ShutdownTimeout = TimeSpan.FromSeconds(2),
            OperationTimeout = TimeSpan.FromSeconds(5),
            TlsCertificate = certificate,
            TimeProvider = timeProvider ?? TimeProvider.System,
        }, registry, new NativeListenerHooks
        {
            Delivery = delivery,
            Coordinator = transactions,
            Grants = grants,
            Cbs = cbs,
            ConnectionEvent = events.Enqueue,
        });
        listener.Start();
        return new TransactionListenerFixture(
            port, registry, transactions, delivery, listener, cbs, ownsTransactions, events);
    }

    public static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    public void Dispose()
    {
        Listener.Dispose();
        _cbs?.Dispose();
        if (_ownsTransactions)
        {
            Transactions.Dispose();
        }
    }
}

internal sealed class TransactionTestDeliveryHook : NativeDeliveryHook
{
    private readonly NativeTransactions _transactions;
    private readonly ConcurrentDictionary<long, ConcurrentDictionary<long, NativeLinkHandle>> _handles = [];

    public TransactionTestDeliveryHook(NativeTransactions transactions)
    {
        _transactions = transactions;
    }

    public override void OnLinkOpened(NativeLinkHandle link)
    {
        ArgumentNullException.ThrowIfNull(link);
        ConcurrentDictionary<long, NativeLinkHandle> connectionHandles =
            _handles.GetOrAdd(link.ConnectionId, _ => []);
        connectionHandles[link.Id] = link;
    }

    public override ValueTask<NativeInboundResult> OnInboundMessageAsync(
        NativeLinkHandle link,
        AmqpMessage message,
        CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested)
        {
            return ValueTask.FromResult(NativeInboundResult.Release());
        }

        if (link.Entity is not { } entity || entity.IsDeadLetter)
        {
            return ValueTask.FromResult(NativeInboundResult.Reject(new AmqpException(
                AmqpErrorCode.NotFound, "The messaging entity could not be found.")));
        }

        try
        {
            byte[] encoded = TransactionTestClient.ReadEncodedMessage(message);
            uint format = message.MessageFormat ?? AmqpMessageCodec.MessageFormat;
            IReadOnlyList<Broker.Message> decoded = AmqpMessageCodec.Decode(encoded, format);
            if (NativeTransactions.TryGetTransactionId(message, out byte[] txnId))
            {
                _transactions.StageSend(link, txnId, entity, decoded);
                return ValueTask.FromResult(NativeInboundResult.Settle(
                    NativeTransactions.AcceptedTransactionalState(txnId), settled: true));
            }

            return ValueTask.FromResult(NativeInboundResult.Reject(new AmqpException(
                AmqpErrorCode.NotImplemented, "Non-transactional test delivery is not enabled.")));
        }
        catch (AmqpException exception)
        {
            return ValueTask.FromResult(NativeInboundResult.Reject(exception));
        }
        catch (InvalidDataException)
        {
            return ValueTask.FromResult(NativeInboundResult.Reject(new AmqpException(
                AmqpErrorCode.DecodeError, "Malformed message or batch.")));
        }
    }

    public override void OnLinkClosed(NativeLinkHandle link, Exception? error)
    {
        if (_handles.TryGetValue(link.ConnectionId, out ConcurrentDictionary<long, NativeLinkHandle>? handles))
        {
            handles.TryRemove(link.Id, out _);
        }
    }

    public int TrackedHandleCount =>
        _handles.Values.Sum(handles => handles.Count);

    public IReadOnlyList<NativeLinkHandle> HandlesForConnection(long connectionId) =>
        _handles.TryGetValue(connectionId, out ConcurrentDictionary<long, NativeLinkHandle>? handles)
            ? [.. handles.Values.Where(handle => !handle.IsClosed)]
            : [];

    public IReadOnlyList<NativeLinkHandle> OpenHandles() =>
        [.. _handles.Values
            .SelectMany(handles => handles.Values)
            .Where(handle => !handle.IsClosed)];
}

internal sealed class TransactionTestClient : IAsyncDisposable
{
    private static readonly TimeSpan CallTimeout = TimeSpan.FromSeconds(10);
    private readonly AmqpConnection _connection;
    private readonly AmqpSession _session;
    private readonly List<AmqpLink> _links = [];
    private readonly Dictionary<string, SendingAmqpLink> _senders = [with(StringComparer.Ordinal)];

    private TransactionTestClient(AmqpConnection connection, AmqpSession session, SendingAmqpLink coordinator)
    {
        _connection = connection;
        _session = session;
        Coordinator = coordinator;
        _links.Add(coordinator);
    }

    public SendingAmqpLink Coordinator { get; }
    public long ConnectionId { get; private set; }

    public static async Task<TransactionTestClient> ConnectAsync(int port, X509Certificate2? certificate = null)
    {
        var factory = new AmqpConnectionFactory();
        if (certificate is not null)
        {
            factory.TlsSettings.CertificateValidationCallback =
                (_, presented, _, _) => presented is not null &&
                    presented.GetRawCertData().AsSpan().SequenceEqual(certificate.RawData);
        }

        string scheme = certificate is null ? "amqp" : "amqps";
        AmqpConnection connection = await factory.OpenConnectionAsync(
            new Uri($"{scheme}://127.0.0.1:{port}"),
            new SaslAnonymousHandler("ANONYMOUS"),
            CallTimeout);
        try
        {
            var session = connection.CreateSession(new AmqpSessionSettings());
            await session.OpenAsync(CallTimeout);
            var coordinator = await OpenSenderLinkAsync(session, new Coordinator());
            var client = new TransactionTestClient(connection, session, coordinator);
            return client;
        }
        catch
        {
            await CloseConnectionAsync(connection);
            throw;
        }
    }

    public void SetConnectionId(long connectionId) => ConnectionId = connectionId;

    public async Task<Declared> DeclareAsync()
    {
        Outcome outcome = await SendCommandAsync(49UL, [null]);
        return Assert.IsType<Declared>(outcome);
    }

    public Task<Outcome> DischargeAsync(byte[] txnId, bool fail) =>
        SendCommandAsync(50UL, [txnId, fail]);

    public Task<Outcome> SendCommandAsync(ulong descriptor, List<object?> fields)
    {
        byte[] wire = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Body = AmqpBody.FromValue(new DescribedType(descriptor, fields)),
        });
        return SendWireAsync(Coordinator, wire);
    }

    public Task<Outcome> SendRawBodyAsync(byte[] wire) => SendRawBodyAsync(Coordinator, wire);

    public static Task<Outcome> SendRawBodyAsync(SendingAmqpLink coordinator, byte[] wire) =>
        SendWireAsync(coordinator, wire);

    public async Task<Outcome> SendTransactedAsync(
        string address,
        byte[] txnId,
        string body,
        string? messageId = null)
    {
        SendingAmqpLink link = await GetSenderLinkAsync(address);
        byte[] wire = CreateDataMessage(body, messageId);
        using AmqpMessage message = MessageFromWire(wire);
        return await link.SendMessageAsync(
            message,
            Tag(Guid.NewGuid().ToByteArray()),
            Tag(txnId),
            CallTimeout);
    }

    public Task<SendingAmqpLink> OpenSenderAsync(string address) => GetSenderLinkAsync(address);

    private async Task<SendingAmqpLink> GetSenderLinkAsync(string address)
    {
        if (_senders.TryGetValue(address, out SendingAmqpLink? existing))
        {
            return existing;
        }

        var settings = new AmqpLinkSettings
        {
            LinkName = "s-" + Guid.NewGuid().ToString("N"),
            Role = false,
            Source = new Source(),
            Target = new Target { Address = address },
            InitialDeliveryCount = 0,
            SettleType = SettleMode.SettleOnDispose,
        };
        var link = new SendingAmqpLink(_session, settings);
        await link.OpenAsync(CallTimeout);
        _senders.Add(address, link);
        _links.Add(link);
        return link;
    }

    public async Task CloseCoordinatorAsync()
    {
        await Coordinator.CloseAsync(CallTimeout);
        _links.Remove(Coordinator);
    }

    public async Task<SendingAmqpLink> OpenReplacementCoordinatorAsync()
    {
        SendingAmqpLink link = await OpenSenderLinkAsync(_session, new Coordinator());
        _links.Add(link);
        return link;
    }

    public static Task<Outcome> SendCommandAsync(SendingAmqpLink coordinator, ulong descriptor, List<object?> fields)
    {
        byte[] wire = AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Body = AmqpBody.FromValue(new DescribedType(descriptor, fields)),
        });
        return SendWireAsync(coordinator, wire);
    }

    public static byte[] CreateDataMessage(string body, string? messageId = null)
    {
        uint propertyMask = 0;
        AmqpProperties? properties = null;
        if (messageId is not null)
        {
            propertyMask = 0x1;
            properties = new AmqpProperties { MessageId = messageId, FieldMask = propertyMask };
        }

        return AmqpMessageCodec.Encode(new AmqpMessageContent
        {
            Properties = properties,
            Body = AmqpBody.FromData([System.Text.Encoding.UTF8.GetBytes(body)]),
        });
    }

    public static byte[] ReadEncodedMessage(AmqpMessage message)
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

    public static AmqpMessage MessageFromWire(byte[] wire) =>
        AmqpMessage.CreateAmqpStreamMessage(
            new BufferListStream([new ArraySegment<byte>(wire)]),
            payloadInitialized: true);

    public static string TagKey(ArraySegment<byte> tag) =>
        tag.Array is null || tag.Count == 0
            ? string.Empty
            : Convert.ToHexString(tag.Array, tag.Offset, tag.Count);

    public void Dispose()
    {
        foreach (AmqpLink link in _links)
        {
            try
            {
                link.Close(TimeSpan.Zero);
            }
            catch (Exception)
            {
            }
        }

        try
        {
            _session.Close(TimeSpan.Zero);
        }
        catch (Exception)
        {
        }

        try
        {
            _connection.Close(TimeSpan.Zero);
        }
        catch (Exception)
        {
        }
    }

    public async ValueTask DisposeAsync()
    {
        await CloseConnectionAsync(_connection);
    }

    public static async Task CloseConnectionAsync(AmqpConnection connection)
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

    public static async Task WaitUntilAsync(Func<bool> condition, string description, int timeoutMilliseconds = 5000)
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

    public static async Task<long> WaitForConnectionIdAsync(
        TransactionListenerFixture fixture,
        int openedBefore,
        int timeoutMilliseconds = 5000)
    {
        long connectionId = 0;
        await WaitUntilAsync(() =>
        {
            NativeConnectionEvent[] opened = [.. fixture.Events.Where(
                connectionEvent => connectionEvent.Kind == NativeConnectionEventKind.ConnectionOpened)];
            if (opened.Length <= openedBefore)
            {
                return false;
            }

            connectionId = opened[openedBefore].ConnectionId;
            return true;
        }, "connection opened", timeoutMilliseconds);
        return connectionId;
    }

    public static async Task<NativeLinkHandle> WaitForHandleAsync(
        TransactionListenerFixture fixture,
        long connectionId,
        int timeoutMilliseconds = 5000)
    {
        NativeLinkHandle? handle = null;
        await WaitUntilAsync(() =>
        {
            IReadOnlyList<NativeLinkHandle> handles = fixture.Delivery.HandlesForConnection(connectionId);
            handle = handles.Count > 0 ? handles[0] : null;
            return handle is not null;
        }, "delivery link handle", timeoutMilliseconds);
        return handle!;
    }

    public static Task<NativeLinkHandle> WaitForAnyHandleAsync(
        TransactionListenerFixture fixture,
        int timeoutMilliseconds = 5000) =>
        WaitForAnyHandleAsync(fixture, _ => true, timeoutMilliseconds);

    public static async Task<NativeLinkHandle> WaitForAnyHandleAsync(
        TransactionListenerFixture fixture,
        Func<NativeLinkHandle, bool> predicate,
        int timeoutMilliseconds = 5000)
    {
        NativeLinkHandle? handle = null;
        await WaitUntilAsync(() =>
        {
            handle = fixture.Delivery.OpenHandles().FirstOrDefault(predicate);
            return handle is not null;
        }, "delivery link handle", timeoutMilliseconds);
        return handle!;
    }

    private static async Task<Outcome> SendWireAsync(SendingAmqpLink link, byte[] wire)
    {
        using AmqpMessage message = MessageFromWire(wire);
        return await link.SendMessageAsync(
            message,
            Tag(Guid.NewGuid().ToByteArray()),
            AmqpConstants.NullBinary,
            CallTimeout);
    }

    private static async Task<SendingAmqpLink> OpenSenderLinkAsync(AmqpSession session, object target)
    {
        var settings = new AmqpLinkSettings
        {
            LinkName = "l-" + Guid.NewGuid().ToString("N"),
            Role = false,
            Source = new Source(),
            Target = target,
            InitialDeliveryCount = 0,
        };
        var link = new SendingAmqpLink(session, settings);
        await link.OpenAsync(CallTimeout);
        return link;
    }

    private static ArraySegment<byte> Tag(byte[] bytes) => new(bytes);
}
