using System.Diagnostics;
using System.Security.Authentication;
using System.Security.Cryptography;
using System.Text;
using System.Threading.Channels;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Framing;
using Microsoft.Azure.Amqp.Sasl;
using Microsoft.Azure.Amqp.Transaction;
using Microsoft.Azure.Amqp.Transport;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.Diagnostics;
using ServiceBusLite.Native.Faults;
using ServiceBusLite.Security;

namespace ServiceBusLite.Native.Transport;

internal sealed class NativeListener : IRuntimeProvider, IDisposable
{
    private readonly NativeListenerOptions _options;
    private readonly int _maxMessageSize;
    private readonly NativeEntityRegistry _registry;
    private readonly NativeListenerHooks _hooks;
    private readonly TimeProvider _time;
    private readonly AmqpTransportListener _listener;
    private readonly NativeWebSocketListener _webSocketListener;
    private readonly AmqpSettings _amqpSettings;
    private readonly AmqpConnectionSettings _connectionSettings;
    private readonly CancellationTokenSource _shutdownCts = new();
    private readonly object _gate = new();
    private readonly object _lifecycleGate = new();
    private readonly Dictionary<AmqpConnection, ConnectionState> _connections = [];
    private readonly Dictionary<AmqpSession, SessionState> _sessions = [];
    private readonly Dictionary<AmqpLink, LinkState> _links = [];
    private readonly HashSet<LinkState> _activeInboundWorkers = [];
    private readonly HashSet<LinkState> _activeCoordinatorWorkers = [];
    private long _nextId;
    private int _pendingConnections;
    private int _closingConnections;
    private int _activeCoordinatorWorkerCount;
    private int _started;
    private int _disposed;

    internal NativeListener(
        NativeListenerOptions options,
        NativeEntityRegistry registry,
        NativeListenerHooks hooks)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentNullException.ThrowIfNull(hooks);
        options.Validate();
        if (hooks.Grants is not null && (options.TlsCertificate is null || hooks.Cbs is null))
        {
            throw new ArgumentException("Grant validation requires TLS and a CBS endpoint.", nameof(hooks));
        }

        _options = options;
        // Bound fragmented delivery assembly at the codec's message limit even
        // if a caller configures a larger listener option.
        _maxMessageSize = Math.Min(options.MaxMessageSize, AmqpMessageCodec.MaxMessageSize);
        _registry = registry;
        _hooks = hooks;
        _time = options.TimeProvider;

        bool tlsEnabled = options.TlsCertificate is not null;
        _amqpSettings = new AmqpSettings
        {
            RuntimeProvider = this,
            // SaslAnonymousHandler does not assign an authenticated IPrincipal, so the
            // library's anonymous flag stays enabled for SASL ANONYMOUS. TLS mode still
            // requires TLS from the first byte, and NativeSaslOnlyTransportProvider
            // refuses a direct AMQP header in both modes.
            AllowAnonymousConnection = true,
            RequireSecureTransport = tlsEnabled,
            DefaultLinkCredit = (uint)options.MaxReceiveCredit,
            MaxConcurrentConnections = options.MaxConcurrentConnections == 0
                ? int.MaxValue
                : options.MaxConcurrentConnections,
            MaxLinksPerSession = options.MaxLinksPerSession == 0
                ? int.MaxValue
                : options.MaxLinksPerSession,
        };
        var sasl = new SaslTransportProvider
        {
            MaxFrameSize = _maxMessageSize,
        };
        sasl.Versions.Add(new AmqpVersion(1, 0, 0));
        sasl.AddHandler(new SaslAnonymousHandler("ANONYMOUS"));
        if (hooks.Cbs is not null)
        {
            // Negotiating a SASL mechanism does not authorize entity access.
            sasl.AddHandler(new SaslAnonymousHandler("MSSBCBS"));
        }
        _amqpSettings.TransportProviders.Add(sasl);
        _amqpSettings.TransportProviders.Add(new NativeSaslOnlyTransportProvider());

        var tcpSettings = new TcpTransportSettings
        {
            Host = options.ListenOnAllInterfaces ? "0.0.0.0" : "127.0.0.1",
            Port = options.Port,
        };
        TransportListener transportListener;
        if (options.TlsCertificate is { } certificate)
        {
            var tlsSettings = new TlsTransportSettings(tcpSettings, isInitiator: false)
            {
                Certificate = certificate,
                Protocols = SslProtocols.Tls12 | SslProtocols.Tls13,
            };
            _amqpSettings.TransportProviders.Add(new TlsTransportProvider(tlsSettings));
            transportListener = tlsSettings.CreateListener();
        }
        else
        {
            transportListener = tcpSettings.CreateListener();
        }

        var amqpProvider = new AmqpTransportProvider();
        amqpProvider.Versions.Add(new AmqpVersion(1, 0, 0));
        _amqpSettings.TransportProviders.Add(amqpProvider);

        _connectionSettings = new AmqpConnectionSettings
        {
            ContainerId = options.ContainerId,
            HostName = "127.0.0.1",
            MaxFrameSize = (uint)_maxMessageSize,
            // The SDK advertises half its configured idle timeout.
            MinIdleTimeout = 2500,
            OperationTimeout = options.OperationTimeout,
        };
        if (options.IdleTimeout is { } idle)
        {
            _connectionSettings.IdleTimeOut = (uint)idle.TotalMilliseconds;
        }

        _webSocketListener = new NativeWebSocketListener();
        _listener = new AmqpTransportListener([transportListener, _webSocketListener], _amqpSettings);
        _registry.Changed += OnEntityChanged;
    }

    internal NativeListenerOptions Options => _options;
    internal NativeEntityRegistry Registry => _registry;
    internal bool IsStarted => Volatile.Read(ref _started) != 0 && Volatile.Read(ref _disposed) == 0;
    internal bool IsDisposed => Volatile.Read(ref _disposed) != 0;

    internal Task AcceptWebSocketAsync(
        System.Net.WebSockets.WebSocket socket, System.Net.EndPoint local, System.Net.EndPoint remote,
        bool secure, CancellationToken cancellationToken) =>
        _webSocketListener.AcceptAsync(socket, local, remote, secure, cancellationToken);

    internal void Start()
    {
        lock (_lifecycleGate)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            if (_started != 0)
            {
                return;
            }

            try
            {
                // Azure AMQP treats a host matching the machine name as a
                // wildcard bind, even when the supplied host is an IP literal.
                if (!_options.ListenOnAllInterfaces &&
                    (Environment.GetEnvironmentVariable("COMPUTERNAME") == "127.0.0.1" ||
                     System.Net.Dns.GetHostEntry(string.Empty).HostName == "127.0.0.1"))
                {
                    throw new InvalidOperationException("Cannot safely bind AMQP to loopback with this machine name.");
                }
                _listener.Open();
                _listener.Listen(OnAcceptTransport);
            }
            catch
            {
                try
                {
                    _listener.Close();
                }
                catch (Exception)
                {
                    // Best-effort cleanup of a partially opened listener.
                }

                throw;
            }

            Volatile.Write(ref _started, 1);
        }
    }

    public void Dispose()
    {
        ConnectionState[] connections;
        LinkState[] links;
        lock (_lifecycleGate)
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            _registry.Changed -= OnEntityChanged;
            if (_started != 0)
            {
                _listener.Close();
            }

            _shutdownCts.Cancel();
            LinkState[] drainingWorkers;
            LinkState[] coordinatorWorkers;
            lock (_gate)
            {
                connections = [.. _connections.Values];
                links = [.. _links.Values];
                drainingWorkers = [.. _activeInboundWorkers];
                coordinatorWorkers = [.. _activeCoordinatorWorkers];
            }

            foreach (LinkState link in links)
            {
                CancelSafely(link.ClosedCts);
            }

            foreach (LinkState worker in drainingWorkers)
            {
                CancelSafely(worker.ClosedCts);
                worker.InboundChannel?.Writer.TryComplete();
            }

            foreach (LinkState coordinator in coordinatorWorkers)
            {
                CancelSafely(coordinator.ClosedCts);
            }
        }

        foreach (ConnectionState state in connections)
        {
            try
            {
                state.Connection.SafeClose(new AmqpException(
                    AmqpErrorCode.ConnectionForced, "The AMQP listener is shutting down."));
            }
            catch (Exception)
            {
                // The connection may already be closing or closed.
            }
        }

        long shutdownStarted = Stopwatch.GetTimestamp();
        lock (_gate)
        {
            while (_connections.Count > 0 || _closingConnections > 0)
            {
                double remaining = _options.ShutdownTimeout.TotalMilliseconds -
                    Stopwatch.GetElapsedTime(shutdownStarted).TotalMilliseconds;
                if (remaining <= 0)
                {
                    break;
                }

                int wait = Math.Max(1, (int)Math.Ceiling(Math.Min(remaining, int.MaxValue)));
                Monitor.Wait(_gate, wait);
            }

            connections = [.. _connections.Values];
        }

        foreach (ConnectionState state in connections)
        {
            try
            {
                state.Connection.Abort();
            }
            catch (Exception)
            {
                // Abort is best effort during shutdown.
            }
        }

        CleanupRemainingAfterAbort();

        long workerWaitStarted = Stopwatch.GetTimestamp();
        TimeSpan workerBudget = _options.ShutdownTimeout > TimeSpan.Zero
            ? _options.ShutdownTimeout
            : TimeSpan.FromSeconds(2);
        lock (_gate)
        {
            while (_activeInboundWorkers.Count > 0 || _activeCoordinatorWorkerCount > 0)
            {
                double remaining = workerBudget.TotalMilliseconds -
                    Stopwatch.GetElapsedTime(workerWaitStarted).TotalMilliseconds;
                if (remaining <= 0)
                {
                    break;
                }

                int wait = Math.Max(1, (int)Math.Ceiling(Math.Min(remaining, int.MaxValue)));
                Monitor.Wait(_gate, wait);
            }

            Monitor.PulseAll(_gate);
        }
    }

    internal NativeListenerSnapshot GetSnapshot()
    {
        lock (_gate)
        {
            return new NativeListenerSnapshot(
                [.. _connections.Values
                    .OrderBy(state => state.Id)
                    .Select(state => new NativeConnectionInfo(
                        state.Id, state.RemoteEndpoint, state.ContainerIdHash, state.StartedUtc, state.DisplayLabel))],
                [.. _sessions.Values
                    .OrderBy(state => state.Id)
                    .Select(state => new NativeSessionInfo(state.Id, state.ConnectionId, state.StartedUtc))],
                [.. _links.Values
                    .OrderBy(state => state.Id)
                    .Select(state => new NativeLinkInfo(
                        state.Id,
                        state.SessionId,
                        state.ConnectionId,
                        state.Kind,
                        state.ClientRole,
                        state.EntityPath,
                        state.StartedUtc,
                        state.Handle.LinkCredit,
                        state.Handle.UnsettledCount,
                        Volatile.Read(ref state.Opened) != 0 && !state.Handle.IsClosed,
                        state.Handle.LastDelivery, state.Handle.DeliveryCount))]);
        }
    }

    internal NativeReceiverSummary GetReceiverSummary(Guid entityInstanceId)
    {
        int receivers = 0;
        int sessionReceivers = 0;
        long credit = 0;
        lock (_gate)
        {
            foreach (LinkState state in _links.Values)
            {
                if (Volatile.Read(ref state.Opened) == 0 || state.Handle.IsClosed)
                {
                    continue;
                }

                if (state.ClientRole != NativeClientRole.Receiver ||
                    state.Kind is not (NativeLinkKind.Entity or NativeLinkKind.Session) ||
                    state.Entity is not { IsDeadLetter: false } entity ||
                    entity.RootQueue.InstanceId != entityInstanceId)
                {
                    continue;
                }

                receivers++;
                if (state.Kind == NativeLinkKind.Session)
                {
                    sessionReceivers++;
                }

                credit += state.Handle.LinkCredit;
            }
        }

        return new NativeReceiverSummary(receivers, sessionReceivers, credit);
    }

    internal ServiceBusLite.Diagnostics.AmqpSnapshot GetClientSnapshot()
    {
        const int limit = 1024;
        lock (_gate)
        {
            var connections = _connections.Values.Where(c => c.Opened != 0).Take(limit + 1).ToArray();
            var sessions = _sessions.Values.Take(limit + 1).ToArray();
            var links = _links.Values.Where(l => l.Opened != 0 && l.Kind is NativeLinkKind.Entity or NativeLinkKind.Session)
                .Take(limit + 1).ToArray();
            var active = links.Take(limit).Select(l => new ServiceBusLite.Diagnostics.AmqpLinkSnapshot(
                l.Id, l.SessionId, l.ClientRole.ToString(), l.EntityPath?.ToUpperInvariant(), l.StartedUtc,
                l.Handle.LastDelivery > l.StartedUtc ? l.Handle.LastDelivery : l.StartedUtc, l.Handle.DeliveryCount)).ToArray();
            var sessionTimes = active.GroupBy(l => l.AmqpSessionId).ToDictionary(g => g.Key, g => g.Max(l => l.LastActivityUtc));
            var sessionRows = sessions.Take(limit).Select(s => new ServiceBusLite.Diagnostics.AmqpSessionSnapshot(
                s.Id, s.ConnectionId, s.StartedUtc, sessionTimes.GetValueOrDefault(s.Id, s.StartedUtc))).ToArray();
            var connectionTimes = sessionRows.GroupBy(s => s.ConnectionId).ToDictionary(g => g.Key, g => g.Max(s => s.LastActivityUtc));
            return new ServiceBusLite.Diagnostics.AmqpSnapshot(
                [.. connections.Take(limit).Select(c => new ServiceBusLite.Diagnostics.AmqpConnectionSnapshot(c.Id, c.ContainerIdHash,
                    c.RemoteEndpoint, c.StartedUtc, connectionTimes.GetValueOrDefault(c.Id, c.StartedUtc)))],
                sessionRows, active, links.Length > limit || sessions.Length > limit || connections.Length > limit);
        }
    }

    private void RecordMissingLinkEntity(bool localReceiver, string address)
    {
        if (_hooks.MissingEntity is not { } record)
        {
            return;
        }

        var operation = localReceiver
            ? global::ServiceBusLite.Management.MissingEntityOperation.AmqpSenderAttach
            : global::ServiceBusLite.Management.MissingEntityOperation.AmqpReceiverAttach;
        var entityType = NativeMissingEntityTracker.InferEntityType(address, preferQueueForSingleSegment: !localReceiver);
        record(operation, entityType, address);
    }

    private void OnAcceptTransport(TransportListener listener, TransportAsyncCallbackArgs args)
    {
        ArgumentNullException.ThrowIfNull(args);
        TransportBase transport = args.Transport;
        AmqpConnection? connection = null;
        try
        {
            if (args.UserToken is not ProtocolHeader protocolHeader)
            {
                transport.SafeClose(new AmqpException(AmqpErrorCode.InvalidField, "The protocol header is missing."));
                return;
            }

            AmqpConnectionSettings connectionSettings = _connectionSettings.Clone();
            connection = ((IConnectionFactory)this).CreateConnection(
                transport,
                protocolHeader,
                isInitiator: false,
                _amqpSettings,
                connectionSettings);
            connection.BeginOpen(_options.OperationTimeout, OnConnectionOpenComplete, connection);
        }
        catch (Exception exception) when (exception is not (OutOfMemoryException or StackOverflowException))
        {
            if (connection is not null)
            {
                try
                {
                    connection.SafeClose(exception);
                }
                catch (Exception)
                {
                    // The connection failed before it could be opened.
                }
            }
            else
            {
                try
                {
                    transport.SafeClose(exception);
                }
                catch (Exception)
                {
                    try
                    {
                        transport.Abort();
                    }
                    catch (Exception)
                    {
                        // The transport failed during the handshake.
                    }
                }
            }
        }
    }

    private static void OnConnectionOpenComplete(IAsyncResult result)
    {
        if (result.AsyncState is not AmqpConnection connection)
        {
            return;
        }

        try
        {
            connection.EndOpen(result);
        }
        catch (Exception exception) when (exception is not (OutOfMemoryException or StackOverflowException))
        {
            try
            {
                connection.SafeClose(exception);
            }
            catch (Exception)
            {
                // The connection failed during open.
            }
        }
    }

    AmqpConnection IConnectionFactory.CreateConnection(
        TransportBase transport,
        ProtocolHeader protocolHeader,
        bool isInitiator,
        AmqpSettings amqpSettings,
        AmqpConnectionSettings connectionSettings)
    {
        lock (_gate)
        {
            if (_disposed != 0)
            {
                throw new AmqpException(AmqpErrorCode.ConnectionForced, "The AMQP listener is shutting down.");
            }

            if (_options.MaxConcurrentConnections > 0 &&
                _connections.Count + _pendingConnections >= _options.MaxConcurrentConnections)
            {
                throw new AmqpException(
                    AmqpErrorCode.ResourceLimitExceeded,
                    "The maximum number of concurrent connections was reached.");
            }

            _pendingConnections++;
        }

        bool pending = true;
        try
        {
            var connection = new AmqpConnection(
                transport, protocolHeader, isInitiator, amqpSettings, connectionSettings)
            {
                SessionFactory = this,
            };
            long id = Interlocked.Increment(ref _nextId);
            var state = new ConnectionState(
                id,
                connection,
                _time.GetUtcNow(),
                SafeEndpoint(() => connection.RemoteEndpoint));
            connection.Opened += OnConnectionOpened;
            connection.Closed += OnConnectionClosed;

            bool rejected;
            lock (_gate)
            {
                _pendingConnections--;
                pending = false;
                rejected = _disposed != 0;
                if (!rejected)
                {
                    _connections.Add(connection, state);
                    _hooks.Grants?.Open(state.Id);
                }
            }

            if (rejected)
            {
                connection.Abort();
                throw new AmqpException(AmqpErrorCode.ConnectionForced, "The AMQP listener is shutting down.");
            }

            return connection;
        }
        finally
        {
            if (pending)
            {
                lock (_gate)
                {
                    _pendingConnections--;
                }
            }
        }
    }

    AmqpSession ISessionFactory.CreateSession(AmqpConnection connection, AmqpSessionSettings settings)
    {
        ConnectionState? connectionState;
        lock (_gate)
        {
            if (_disposed != 0)
            {
                throw new AmqpException(AmqpErrorCode.ConnectionForced, "The AMQP listener is shutting down.");
            }

            if (!_connections.TryGetValue(connection, out connectionState))
            {
                throw new AmqpException(AmqpErrorCode.IllegalState, "The connection is not attached to this listener.");
            }
        }

        var session = new AmqpSession(connection, settings, this);
        long id = Interlocked.Increment(ref _nextId);
        var state = new SessionState(id, connectionState, session, _time.GetUtcNow());
        session.Opened += OnSessionOpened;
        session.Closed += OnSessionClosed;
        bool rejected;
        lock (_gate)
        {
            rejected = _disposed != 0;
            if (!rejected)
            {
                _sessions.Add(session, state);
            }
        }

        if (rejected)
        {
            session.Abort();
            throw new AmqpException(AmqpErrorCode.ConnectionForced, "The AMQP listener is shutting down.");
        }

        return session;
    }

    AmqpLink ILinkFactory.CreateLink(AmqpSession session, AmqpLinkSettings settings)
    {
        ArgumentNullException.ThrowIfNull(session);
        ArgumentNullException.ThrowIfNull(settings);
        // ATTACH requires a string, but an empty string is a legal link name.
        if (settings.LinkName is null)
        {
            throw new AmqpException(AmqpErrorCode.InvalidField, "The link name is required.");
        }

        SessionState? sessionState;
        lock (_gate)
        {
            if (_disposed != 0)
            {
                throw new AmqpException(AmqpErrorCode.ConnectionForced, "The AMQP listener is shutting down.");
            }

            if (!_sessions.TryGetValue(session, out sessionState))
            {
                throw new AmqpException(AmqpErrorCode.IllegalState, "The session is not attached to this listener.");
            }
        }

        bool localReceiver = settings.Role == true;
        NativeClientRole clientRole = localReceiver ? NativeClientRole.Sender : NativeClientRole.Receiver;
        NativeLinkKind kind = NativeLinkKind.Entity;
        string? normalizedAddress = null;
        NativeEntityBinding? entity = null;
        NativeDeliveryHook? deliveryHook = null;
        NativeEndpointHook? endpointHook = null;
        NativeSessionAttachHook? sessionHook = null;
        Error? rejectError = null;

        if (localReceiver && settings.Target is Coordinator)
        {
            kind = NativeLinkKind.Coordinator;
            if (_hooks.Coordinator is null)
            {
                rejectError = new Error { Condition = AmqpErrorCode.NotAllowed, Description = "Transactions are not enabled." };
            }
            else
            {
                endpointHook = _hooks.Coordinator;
            }
        }
        else
        {
            string? rawAddress = NativeAddress.GetClientAddress(settings, localReceiver);
            if (!NativeAddress.TryNormalize(rawAddress, out normalizedAddress))
            {
                rejectError = new Error { Condition = AmqpErrorCode.InvalidField, Description = "The address field cannot be empty." };
            }
            else if (NativeAddress.IsCbs(normalizedAddress))
            {
                kind = NativeLinkKind.Cbs;
                if (_hooks.Cbs is null)
                {
                    rejectError = new Error { Condition = AmqpErrorCode.NotAllowed, Description = "CBS is not enabled." };
                }
                else
                {
                    endpointHook = _hooks.Cbs;
                }
            }
            else if (NativeAddress.IsManagement(normalizedAddress))
            {
                kind = NativeLinkKind.Management;
                if (_hooks.Management is null)
                {
                    rejectError = new Error { Condition = AmqpErrorCode.NotImplemented, Description = "AMQP management is not enabled." };
                }
                else
                {
                    endpointHook = _hooks.Management;
                }
            }
            else if (_hooks.Grants is { } grants && !grants.IsAuthorized(sessionState.ConnectionId,
                normalizedAddress, localReceiver ? SasRights.Send : SasRights.Listen, _time.GetUtcNow()))
            {
                rejectError = Unauthorized();
            }
            else if (!_registry.TryGet(normalizedAddress, out entity))
            {
                rejectError = NotFoundError(normalizedAddress);
                RecordMissingLinkEntity(localReceiver, normalizedAddress);
            }
            else if (localReceiver)
            {
                if (entity.IsDeadLetter || !entity.AllowSend)
                {
                    rejectError = NotFoundError(normalizedAddress);
                }
                else if (_hooks.Delivery is null)
                {
                    rejectError = new Error { Condition = AmqpErrorCode.NotImplemented, Description = "AMQP delivery is not enabled." };
                }
                else
                {
                    deliveryHook = _hooks.Delivery;
                }
            }
            else
            {
                var source = settings.Source as Source;
                bool hasSessionFilter = NativeSessionFilter.HasFilter(source);
                if (!entity.CanReceive)
                {
                    rejectError = DisabledError();
                }
                else if (entity.RequiresSession && !hasSessionFilter)
                {
                    rejectError = new Error { Condition = AmqpErrorCode.NotAllowed, Description = "The messaging entity requires a session receiver." };
                }
                else if (!entity.RequiresSession && hasSessionFilter)
                {
                    rejectError = new Error { Condition = AmqpErrorCode.NotAllowed, Description = "The messaging entity is not session-enabled." };
                }
                else if (hasSessionFilter)
                {
                    kind = NativeLinkKind.Session;
                    if (_hooks.SessionAttach is null)
                    {
                        rejectError = new Error { Condition = AmqpErrorCode.NotImplemented, Description = "Session receivers are not enabled." };
                    }
                    else if (!NativeSessionFilter.TryRead(source, out _, out bool nonExclusive, out Error? filterError) ||
                             nonExclusive)
                    {
                        rejectError = filterError ?? NativeSessionFilter.InvalidFilter();
                    }
                    else if (_hooks.Delivery is null)
                    {
                        rejectError = new Error { Condition = AmqpErrorCode.NotImplemented, Description = "AMQP delivery is not enabled." };
                    }
                    else
                    {
                        sessionHook = _hooks.SessionAttach;
                        deliveryHook = _hooks.Delivery;
                    }
                }
                else if (_hooks.Delivery is null)
                {
                    rejectError = new Error { Condition = AmqpErrorCode.NotImplemented, Description = "AMQP delivery is not enabled." };
                }
                else
                {
                    deliveryHook = _hooks.Delivery;
                }
            }
        }

        settings.MaxMessageSize = (ulong)_maxMessageSize;
        if (localReceiver)
        {
            settings.TotalLinkCredit = (uint)_options.MaxReceiveCredit;
            settings.AutoSendFlow = true;
        }

        AmqpLink link;
        Error? limitError = rejectError;
        if (limitError is null)
        {
            lock (_gate)
            {
                if (_options.MaxLinksPerSession > 0 &&
                    _links.Values.Count(existing => existing.SessionId == sessionState.Id) >= _options.MaxLinksPerSession)
                {
                    limitError = new Error
                    {
                        Condition = AmqpErrorCode.ResourceLimitExceeded,
                        Description = "The maximum number of links per session was reached."
                    };
                }
            }
        }

        if (localReceiver)
        {
            link = new ReceivingAmqpLink(session, settings);
        }
        else
        {
            link = new SendingAmqpLink(session, settings);
        }

        long id = Interlocked.Increment(ref _nextId);
        var closedCts = new CancellationTokenSource();
        var handle = new NativeLinkHandle(
            id,
            sessionState.ConnectionId,
            sessionState.Id,
            link,
            kind,
            clientRole,
            entity,
            _registry,
            _options.MaxOutboundInFlight,
            closedCts.Token)
        {
            Grants = _hooks.Grants,
            Clock = _time,
        };
        var state = new LinkState(
            id,
            sessionState.Connection,
            sessionState.Id,
            link,
            handle,
            kind,
            clientRole,
            localReceiver,
            entity,
            normalizedAddress,
            deliveryHook,
            endpointHook,
            sessionHook,
            closedCts,
            limitError,
            _time.GetUtcNow());
        link.Opened += OnLinkOpened;
        link.Closed += OnLinkClosed;

        Channel<AmqpMessage>? inboundChannel = null;
        if (localReceiver)
        {
            var receiving = (ReceivingAmqpLink)link;
            if (deliveryHook is not null)
            {
                inboundChannel = Channel.CreateBounded<AmqpMessage>(new BoundedChannelOptions(_options.MaxReceiveCredit)
                {
                    SingleReader = true,
                    SingleWriter = false,
                    FullMode = BoundedChannelFullMode.Wait,
                });
                state.InboundChannel = inboundChannel;
                receiving.RegisterMessageListener(message => EnqueueInbound(state, message));
            }
            else
            {
                receiving.RegisterMessageListener(message => DispatchEndpointMessage(state, message));
            }
        }
        else
        {
            var sending = (SendingAmqpLink)link;
            sending.RegisterCreditListener((_, drain, _) => InvokeOutboundCredit(state, drain));
            sending.RegisterDispositionListener(delivery => HandleOutboundDisposition(state, delivery));
        }

        bool added;
        lock (_gate)
        {
            added = _disposed == 0;
            if (added)
            {
                _links.Add(link, state);
                if (inboundChannel is not null)
                {
                    _activeInboundWorkers.Add(state);
                }
            }
            else
            {
                CancelSafely(state.ClosedCts);
            }
        }

        if (!added)
        {
            var closing = new AmqpException(AmqpErrorCode.ConnectionForced, "The AMQP listener is shutting down.");
            try
            {
                link.Abort();
            }
            finally
            {
                if (Interlocked.Exchange(ref state.Closed, 1) == 0)
                {
                    FinalizeLinkClose(state, closing);
                }
            }

            throw closing;
        }

        if (inboundChannel is not null)
        {
            lock (state.Connection.InboundGate)
            {
                state.Connection.InboundLinks.Add(state);
            }

            state.InboundWorkerTask = Task.Run(() => RunInboundWorkerAsync(state, inboundChannel));
        }

        return link;
    }

    IAsyncResult ILinkFactory.BeginOpenLink(AmqpLink link, TimeSpan timeout, AsyncCallback callback, object state)
    {
        LinkState? linkState;
        lock (_gate)
        {
            _links.TryGetValue(link, out linkState);
        }

        if (linkState is null)
        {
            throw new AmqpException(AmqpErrorCode.IllegalState, "The link is not attached to this listener.");
        }

        if (linkState.RejectError is { } rejectError)
        {
            throw new AmqpException(rejectError);
        }

        if (linkState.Entity is { } binding)
        {
            if (!linkState.Handle.IsAuthorized)
            {
                throw new AmqpException(Unauthorized());
            }
            if (!_registry.IsCurrent(binding))
            {
                RecordMissingLinkEntity(linkState.LocalReceiver, binding.EntityName);
                throw NotFound(binding.EntityName);
            }

            // The SDK expects a disabled sender to attach and reject each transfer.
            // ProcessInboundDeliveryAsync checks the current status before enqueue.
            if (!linkState.LocalReceiver && !binding.CanReceive)
            {
                throw Disabled();
            }
        }

        if (linkState.EndpointHook is { } endpointHook)
        {
            var context = new NativeEndpointAttachContext(
                linkState.Kind,
                linkState.Handle,
                link.Settings,
                link.Session,
                link.Session.Connection,
                linkState.Address);
            try
            {
                endpointHook.OnAttach(context);
            }
            catch (AmqpException)
            {
                throw;
            }
            catch (Exception)
            {
                throw new AmqpException(AmqpErrorCode.InternalError, "The link attach failed.");
            }

            Volatile.Write(ref linkState.HookAttached, 1);
        }

        if (linkState.SessionHook is { } sessionHook)
        {
            return BeginSessionAttach(linkState, sessionHook, timeout, callback, state);
        }

        if (!linkState.LocalReceiver && linkState.Kind == NativeLinkKind.Entity &&
            _hooks.Faults is { } faults && linkState.Entity is { } receiverEntity)
        {
            NativeFaultDecision? fault = faults.Intercept(
                global::ServiceBusLite.Management.FaultOperation.Receive, receiverEntity.Address);
            if (fault is not null)
            {
                using NativeOperation? operation = NativeFaultTelemetry.StartForFault(fault, "receive",
                    receiverEntity.RootQueue.TopicName is null ? "queue" : "topic", receiverEntity.Address);
                switch (fault.Type)
                {
                    case global::ServiceBusLite.Management.FaultType.Latency:
                        try
                        {
                            using var cts = CancellationTokenSource.CreateLinkedTokenSource(
                                linkState.ClosedCts.Token);
                            if (timeout > TimeSpan.Zero && timeout != TimeSpan.MaxValue)
                            {
                                cts.CancelAfter(timeout);
                            }

                            NativeFaultManager.Wait(fault, cts.Token);
                        }
                        catch (OperationCanceledException)
                        {
                            throw new AmqpException(AmqpErrorCode.DetachForced,
                                "The link open timed out while injecting latency.");
                        }

                        operation?.Succeed();
                        break;
                    case global::ServiceBusLite.Management.FaultType.ServerBusy:
                        throw NativeFaultErrors.ServerBusy();
                    case global::ServiceBusLite.Management.FaultType.MessageLockLost:
                        throw NativeFaultErrors.MessageLockLost();
                    case global::ServiceBusLite.Management.FaultType.SessionLockLost:
                        throw NativeFaultErrors.SessionLockLost();
                    case global::ServiceBusLite.Management.FaultType.DetachLink:
                        throw new AmqpException(NativeFaultErrors.DetachForcedError());
                    case global::ServiceBusLite.Management.FaultType.CloseConnection:
                        throw new AmqpException(NativeFaultErrors.ConnectionForcedError());
                }
            }
        }

        Volatile.Write(ref linkState.HookAttached, 1);
        var completed = new NativeCompletedAsyncResult(state);
        callback?.Invoke(completed);
        return completed;
    }

    void ILinkFactory.EndOpenLink(IAsyncResult result)
    {
        if (result is NativeAttachResult attach)
        {
            attach.End();
            return;
        }

        if (result is NativeCompletedAsyncResult)
        {
            return;
        }

        throw new ArgumentException("Unknown link open result.", nameof(result));
    }

    private NativeAttachResult BeginSessionAttach(
        LinkState linkState,
        NativeSessionAttachHook hook,
        TimeSpan timeout,
        AsyncCallback callback,
        object state)
    {
        if (linkState.Entity is not { } entity || linkState.Link.Settings.Source is not Source source)
        {
            throw new AmqpException(NativeSessionFilter.InvalidFilter());
        }

        if (!NativeSessionFilter.TryRead(source, out string? sessionId, out bool nonExclusive, out Error? filterError) ||
            nonExclusive)
        {
            throw new AmqpException(filterError ?? NativeSessionFilter.InvalidFilter());
        }

        var context = new NativeSessionAttachContext(
            linkState.Handle,
            entity,
            linkState.Link.Settings,
            source,
            sessionId,
            linkState.Link.Session,
            linkState.Link.Session.Connection);
        var attach = new NativeAttachResult(callback, state);
        var cts = CancellationTokenSource.CreateLinkedTokenSource(_shutdownCts.Token, linkState.ClosedCts.Token);
        if (timeout > TimeSpan.Zero && timeout != TimeSpan.MaxValue)
        {
            cts.CancelAfter(timeout);
        }

        var process = new AttachProcess(attach, cts, _shutdownCts, linkState.ClosedCts);
        process.Registration = cts.Token.Register(() =>
        {
            Error error = linkState.ClosedCts.IsCancellationRequested
                ? new Error { Condition = AmqpErrorCode.DetachForced, Description = "The link closed while attaching." }
                : _shutdownCts.IsCancellationRequested
                    ? new Error { Condition = AmqpErrorCode.DetachForced, Description = "The listener is shutting down." }
                    : new Error { Condition = AmqpErrorCode.DetachForced, Description = "The link attach timed out." };
            process.Complete(new AmqpException(error));
        });
        _ = CompleteSessionAttachAsync(process, linkState, hook, context);
        return attach;
    }

    private static async Task CompleteSessionAttachAsync(
        AttachProcess process,
        LinkState linkState,
        NativeSessionAttachHook hook,
        NativeSessionAttachContext context)
    {
        Exception? failure = null;
        try
        {
            NativeSessionAttachResult result = await hook.AttachAsync(context, process.Token).ConfigureAwait(false);
            if (result.Error is { } error)
            {
                failure = new AmqpException(error);
            }
            else
            {
                Volatile.Write(ref linkState.HookAttached, 1);
            }
        }
        catch (OperationCanceledException)
        {
            failure = process.CancellationException();
        }
        catch (AmqpException exception)
        {
            failure = exception;
        }
        catch (Exception)
        {
            failure = new AmqpException(AmqpErrorCode.InternalError, "The link attach failed.");
        }
        finally
        {
            process.DisposeRegistration();
        }

        process.Complete(failure);
    }

    private static void EnqueueInbound(LinkState state, AmqpMessage message)
    {
        if (Volatile.Read(ref state.Opened) == 0 ||
            Volatile.Read(ref state.Closed) != 0 ||
            state.Handle.IsClosed ||
            state.InboundChannel is not { } channel)
        {
            message.Dispose();
            return;
        }

        Interlocked.Increment(ref state.InboundEnqueued);
        state.Handle.TrackInbound(message);
        if (!channel.Writer.TryWrite(message))
        {
            state.Handle.CompleteInbound(message);
            CompleteInboundProgress(state, 1);
            try
            {
                state.Handle.RejectMessage(
                    message,
                    new AmqpException(AmqpErrorCode.ResourceLimitExceeded, "The inbound delivery queue is full."));
            }
            catch (Exception)
            {
                // The link is already closing; disposing the message is enough.
            }

            message.Dispose();
        }
    }

    private const int MaxInboundBatchSize = 100;

    private async Task RunInboundWorkerAsync(LinkState state, Channel<AmqpMessage> channel)
    {
        ChannelReader<AmqpMessage> reader = channel.Reader;
        List<AmqpMessage>? batch = null;
        NativeInboundResult[]? results = null;
        bool supportsBatch = state.DeliveryHook is { SupportsInboundBatch: true };
        try
        {
            while (await reader.WaitToReadAsync().ConfigureAwait(false))
            {
                while (reader.TryRead(out AmqpMessage? first))
                {
                    if (state.Handle.IsClosedForInbound || state.ClosedCts.IsCancellationRequested)
                    {
                        state.Handle.CompleteInbound(first);
                        first.Dispose();
                        CompleteInboundProgress(state, 1);
                        continue;
                    }

                    if (!supportsBatch || !reader.TryRead(out AmqpMessage? second))
                    {
                        await ProcessInboundDeliveryAsync(state, first).ConfigureAwait(false);
                        CompleteInboundProgress(state, 1);
                        continue;
                    }

                    batch ??= [with(16)];
                    batch.Clear();
                    batch.Add(first);
                    batch.Add(second);
                    while (batch.Count < MaxInboundBatchSize && reader.TryRead(out AmqpMessage? next))
                    {
                        batch.Add(next);
                    }

                    if (results is null || results.Length < batch.Count)
                    {
                        results = new NativeInboundResult[batch.Count];
                    }

                    int batchCount = batch.Count;
                    await ProcessInboundBatchAsync(state, batch, results).ConfigureAwait(false);
                    batch.Clear();
                    CompleteInboundProgress(state, batchCount);
                }
            }
        }
        catch (Exception)
        {
            // Closing a link or listener completes the channel and cancels the token.
        }
        finally
        {
            while (reader.TryRead(out AmqpMessage? leftover))
            {
                state.Handle.CompleteInbound(leftover);
                leftover.Dispose();
                CompleteInboundProgress(state, 1);
            }

            Interlocked.Exchange(ref state.InboundWorkerCompleted, 1);
            CompleteAllInboundBarriers(state);
            lock (state.Connection.InboundGate)
            {
                state.Connection.InboundLinks.Remove(state);
            }

            if (Volatile.Read(ref state.Closed) != 0)
            {
                state.Handle.MarkClosed();
                CancelSafely(state.ClosedCts);
            }

            lock (_gate)
            {
                _activeInboundWorkers.Remove(state);
                Monitor.PulseAll(_gate);
            }
        }
    }

    private static void CompleteInboundProgress(LinkState state, int count)
    {
        Interlocked.Add(ref state.InboundCompleted, count);
        if (Volatile.Read(ref state.HasInboundBarriers) == 0)
        {
            return;
        }

        List<TaskCompletionSource>? ready = null;
        lock (state.InboundWaitGate)
        {
            long completed = Volatile.Read(ref state.InboundCompleted);
            if (state.InboundBarriers is { Count: > 0 } barriers)
            {
                for (int i = barriers.Count - 1; i >= 0; i--)
                {
                    if (completed >= barriers[i].Target)
                    {
                        (ready ??= []).Add(barriers[i].Tcs);
                        barriers.RemoveAt(i);
                    }
                }

                if (barriers.Count == 0)
                {
                    Volatile.Write(ref state.HasInboundBarriers, 0);
                }
            }
        }

        if (ready is not null)
        {
            for (int i = 0; i < ready.Count; i++)
            {
                ready[i].TrySetResult();
            }
        }
    }

    private static void CompleteAllInboundBarriers(LinkState state)
    {
        List<TaskCompletionSource>? pending = null;
        lock (state.InboundWaitGate)
        {
            if (state.InboundBarriers is { Count: > 0 } barriers)
            {
                pending = [.. barriers.Select(item => item.Tcs)];
                barriers.Clear();
            }

            Volatile.Write(ref state.HasInboundBarriers, 0);
        }

        if (pending is not null)
        {
            for (int i = 0; i < pending.Count; i++)
            {
                pending[i].TrySetResult();
            }
        }
    }

    private static List<Task>? CaptureConnectionInboundBarriers(ConnectionState connection)
    {
        LinkState[] links;
        lock (connection.InboundGate)
        {
            if (connection.InboundLinks.Count == 0)
            {
                return null;
            }

            links = [.. connection.InboundLinks];
        }

        List<Task>? barriers = null;
        for (int i = 0; i < links.Length; i++)
        {
            LinkState link = links[i];
            long target = Volatile.Read(ref link.InboundEnqueued);
            if (Volatile.Read(ref link.InboundCompleted) >= target)
            {
                continue;
            }

            lock (link.InboundWaitGate)
            {
                Interlocked.Exchange(ref link.HasInboundBarriers, 1);
                if (Volatile.Read(ref link.InboundCompleted) >= target ||
                    Volatile.Read(ref link.InboundWorkerCompleted) != 0)
                {
                    if (link.InboundBarriers is not { Count: > 0 })
                    {
                        Volatile.Write(ref link.HasInboundBarriers, 0);
                    }

                    continue;
                }

                var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                (link.InboundBarriers ??= []).Add((target, tcs));
                (barriers ??= []).Add(tcs.Task);
            }
        }

        return barriers;
    }

    private async Task ProcessInboundBatchAsync(
        LinkState state,
        List<AmqpMessage> messages,
        NativeInboundResult[] results)
    {
        NativeLinkHandle handle = state.Handle;
        int count = messages.Count;
        try
        {
            if (handle.IsClosedForInbound || state.ClosedCts.IsCancellationRequested)
            {
                FillResults(results, count, NativeInboundResult.Release());
            }
            else if (state.Entity is { } entity)
            {
                if (!handle.IsAuthorized)
                {
                    FillResults(results, count, NativeInboundResult.Reject(new AmqpException(Unauthorized())));
                }
                else if (!_registry.IsCurrent(entity))
                {
                    FillResults(results, count, NativeInboundResult.Reject(new AmqpException(NotFoundError(entity.EntityName))));
                }
                else if (!entity.CanSend)
                {
                    FillResults(results, count, NativeInboundResult.Reject(new AmqpException(DisabledError())));
                }
                else if (state.DeliveryHook is { } hook)
                {
                    await hook.OnInboundBatchAsync(handle, messages, results, state.ClosedCts.Token).ConfigureAwait(false);
                }
                else
                {
                    FillResults(results, count, NativeInboundResult.Release());
                }
            }
            else if (state.DeliveryHook is { } hook)
            {
                await hook.OnInboundBatchAsync(handle, messages, results, state.ClosedCts.Token).ConfigureAwait(false);
            }
            else
            {
                FillResults(results, count, NativeInboundResult.Release());
            }
        }
        catch (OperationCanceledException) when (state.ClosedCts.IsCancellationRequested)
        {
            FillResults(results, count, NativeInboundResult.Release());
        }
        catch (Exception exception)
        {
            FillResults(results, count, NativeInboundResult.Reject(exception));
        }

        for (int i = 0; i < count; i++)
        {
            AmqpMessage message = messages[i];
            if (handle.IsClosedForInbound)
            {
                handle.CompleteInbound(message);
                message.Dispose();
                continue;
            }

            NativeInboundResult result = results[i];
            if (i < count - 1 && result.Outcome == NativeInboundOutcome.Accept)
            {
                result = result with { Batchable = true };
            }
            else if (i == count - 1 && result.Batchable)
            {
                result = result with { Batchable = false };
            }

            try
            {
                handle.SettleInbound(message, result);
            }
            catch (Exception exception) when (exception is AmqpException or InvalidOperationException or ObjectDisposedException or ArgumentException)
            {
                // The peer detached or the connection closed while the delivery was being processed.
            }
            finally
            {
                message.Dispose();
            }
        }

        MaybeCloseWhenIdle(state);
    }

    private static void FillResults(NativeInboundResult[] results, int count, NativeInboundResult value)
    {
        for (int i = 0; i < count; i++)
        {
            results[i] = value;
        }
    }

    private async Task ProcessInboundDeliveryAsync(LinkState state, AmqpMessage message)
    {
        NativeLinkHandle handle = state.Handle;
        NativeInboundResult result;
        try
        {
            if (state.Entity is { } entity)
            {
                if (!handle.IsAuthorized)
                {
                    result = NativeInboundResult.Reject(new AmqpException(Unauthorized()));
                }
                else if (!_registry.IsCurrent(entity))
                {
                    result = NativeInboundResult.Reject(new AmqpException(NotFoundError(entity.EntityName)));
                }
                else if (!entity.CanSend)
                {
                    result = NativeInboundResult.Reject(new AmqpException(DisabledError()));
                }
                else if (state.DeliveryHook is { } hook)
                {
                    result = await hook.OnInboundMessageAsync(handle, message, state.ClosedCts.Token).ConfigureAwait(false);
                }
                else
                {
                    result = NativeInboundResult.Release();
                }
            }
            else if (state.DeliveryHook is { } hook)
            {
                result = await hook.OnInboundMessageAsync(handle, message, state.ClosedCts.Token).ConfigureAwait(false);
            }
            else
            {
                result = NativeInboundResult.Release();
            }
        }
        catch (OperationCanceledException) when (state.ClosedCts.IsCancellationRequested)
        {
            result = NativeInboundResult.Release();
        }
        catch (Exception exception)
        {
            result = NativeInboundResult.Reject(exception);
        }

        try
        {
            handle.SettleInbound(message, result);
        }
        catch (Exception exception) when (exception is AmqpException or InvalidOperationException or ObjectDisposedException or ArgumentException)
        {
            // The peer detached or the connection closed while the delivery was being processed.
        }
        finally
        {
            message.Dispose();
            MaybeCloseWhenIdle(state);
        }
    }

    private void DispatchEndpointMessage(LinkState state, AmqpMessage message)
    {
        if (Volatile.Read(ref state.Opened) == 0 || state.Handle.IsClosed)
        {
            message.Dispose();
            return;
        }

        if (state.Kind == NativeLinkKind.Coordinator)
        {
            List<Task>? barriers = CaptureConnectionInboundBarriers(state.Connection);
            bool startWorker = false;
            bool queued = false;
            lock (state.CoordinatorGate)
            {
                if (state.CoordinatorDraining || barriers is { Count: > 0 })
                {
                    (state.CoordinatorQueue ??= new()).Enqueue((message, barriers));
                    queued = true;
                    if (!state.CoordinatorDraining)
                    {
                        state.CoordinatorDraining = true;
                        startWorker = true;
                    }
                }
            }

            if (queued)
            {
                if (startWorker)
                {
                    lock (_gate)
                    {
                        _activeCoordinatorWorkers.Add(state);
                        _activeCoordinatorWorkerCount++;
                    }

                    _ = Task.Run(() => RunCoordinatorDrainAsync(state));
                }

                return;
            }
        }

        DispatchEndpointMessageCore(state, message);
    }

    private async Task RunCoordinatorDrainAsync(LinkState state)
    {
        bool normalExit = false;
        try
        {
            while (true)
            {
                (AmqpMessage Message, List<Task>? Barriers) item;
                lock (state.CoordinatorGate)
                {
                    if (state.CoordinatorQueue is null || !state.CoordinatorQueue.TryDequeue(out item))
                    {
                        state.CoordinatorDraining = false;
                        normalExit = true;
                        return;
                    }
                }

                if (item.Barriers is { Count: > 0 } barriers)
                {
                    try
                    {
                        for (int i = 0; i < barriers.Count; i++)
                        {
                            await barriers[i].WaitAsync(state.ClosedCts.Token).ConfigureAwait(false);
                        }
                    }
                    catch (OperationCanceledException)
                    {
                        item.Message.Dispose();
                        continue;
                    }
                }

                if (Volatile.Read(ref state.Closed) != 0 || state.Handle.IsClosed)
                {
                    item.Message.Dispose();
                    continue;
                }

                DispatchEndpointMessageCore(state, item.Message);
            }
        }
        finally
        {
            if (!normalExit)
            {
                lock (state.CoordinatorGate)
                {
                    if (state.CoordinatorQueue is { } queue)
                    {
                        while (queue.TryDequeue(out var leftover))
                        {
                            leftover.Message.Dispose();
                        }
                    }

                    state.CoordinatorDraining = false;
                }
            }

            lock (_gate)
            {
                _activeCoordinatorWorkerCount--;
                if (!state.CoordinatorDraining)
                {
                    _activeCoordinatorWorkers.Remove(state);
                }

                Monitor.PulseAll(_gate);
            }
        }
    }

    private static void DispatchEndpointMessageCore(LinkState state, AmqpMessage message)
    {
        if (Volatile.Read(ref state.Opened) == 0 || state.Handle.IsClosed)
        {
            message.Dispose();
            return;
        }

        try
        {
            state.EndpointHook?.OnMessage(state.Handle, message);
        }
        catch (Exception exception)
        {
            try
            {
                state.Handle.RejectMessage(message, exception);
            }
            catch (Exception)
            {
                // The link may already be closing.
            }

            message.Dispose();
            state.Handle.Close(MapHookException(exception));
        }
    }

    private static void InvokeOutboundCredit(LinkState state, bool drain)
    {
        if (state.Handle.IsClosed)
        {
            return;
        }

        if (Volatile.Read(ref state.Opened) == 0)
        {
            bool deferred = false;
            lock (state.CreditGate)
            {
                if (Volatile.Read(ref state.Opened) == 0)
                {
                    state.PendingCredit = true;
                    if (drain)
                    {
                        state.PendingDrain = true;
                    }

                    deferred = true;
                }
            }

            if (deferred)
            {
                return;
            }
        }

        if (!state.Handle.IsAuthorized)
        {
            state.Handle.Close(Unauthorized());
            return;
        }
        try
        {
            if (state.DeliveryHook is { } deliveryHook)
            {
                deliveryHook.OnOutboundCredit(state.Handle, drain);
            }
            else
            {
                state.EndpointHook?.OnCredit(state.Handle, drain);
            }
        }
        catch (Exception exception)
        {
            state.Handle.Close(MapHookException(exception));
        }
    }

    private void HandleOutboundDisposition(LinkState state, Delivery delivery)
    {
        if (!state.Handle.IsAuthorized)
        {
            state.Handle.Close(Unauthorized());
            return;
        }
        if (delivery.Settled)
        {
            state.Handle.OnOutboundDisposition(delivery);
        }
        try
        {
            if (state.DeliveryHook is { } deliveryHook)
            {
                deliveryHook.OnOutboundDisposition(state.Handle, delivery);
            }
            else
            {
                state.EndpointHook?.OnDisposition(state.Handle, delivery);
            }
        }
        catch (Exception exception)
        {
            state.Handle.Close(MapHookException(exception));
            return;
        }

        if (delivery.Settled)
        {
            state.Handle.OnOutboundDisposition(delivery);
        }

        bool entityAllowed = state.Entity is null ||
            (_registry.IsCurrent(state.Entity) && state.Entity.CanReceive);
        if (!state.Handle.IsClosed &&
            state.Handle.HasOutboundCapacity() &&
            entityAllowed)
        {
            InvokeOutboundCredit(state, drain: false);
        }

        MaybeCloseWhenIdle(state);
    }

    private static void MaybeCloseWhenIdle(LinkState state)
    {
        Error? error = Interlocked.Exchange(ref state.CloseWhenIdleError, null);
        if (error is null)
        {
            return;
        }

        if (state.Handle.IsClosed)
        {
            return;
        }

        if (state.Handle.UnsettledCount == 0)
        {
            state.Handle.Close(error);
            return;
        }

        Interlocked.CompareExchange(ref state.CloseWhenIdleError, error, null);
    }

    private void OnEntityChanged(NativeEntityChange change)
    {
        LinkState[] affected;
        lock (_gate)
        {
            affected = [.. _links.Values.Where(link =>
                link.Entity is { } entity &&
                entity.Generation == change.Generation &&
                string.Equals(entity.EntityName, change.EntityName, StringComparison.OrdinalIgnoreCase))];
        }

        foreach (LinkState link in affected)
        {
            if (change.Kind == NativeEntityChangeKind.Deleted)
            {
                link.Handle.Close(NotFoundError(link.Entity?.EntityName));
                continue;
            }

            if (change.Kind != NativeEntityChangeKind.Updated || change.CurrentStatus is not { } status)
            {
                continue;
            }

            bool canReceive = status is MessagingStatus.Active or MessagingStatus.SendDisabled;
            // Reject disabled sends per delivery, as on a fresh sender link.
            // Detaching here races the next transfer and loses the SDK error.
            if (link.LocalReceiver || canReceive)
            {
                Interlocked.Exchange(ref link.CloseWhenIdleError, null);
                continue;
            }

            Interlocked.CompareExchange(ref link.CloseWhenIdleError, DisabledError(), null);
            MaybeCloseWhenIdle(link);
        }
    }

    private void OnConnectionOpened(object? sender, EventArgs e)
    {
        if (sender is not AmqpConnection connection)
        {
            return;
        }

        ConnectionState? state;
        lock (_gate)
        {
            _connections.TryGetValue(connection, out state);
        }

        if (state is null || Interlocked.Exchange(ref state.Opened, 1) != 0)
        {
            return;
        }

        string? containerHash = HashContainerId(connection.Settings.RemoteContainerId);
        lock (_gate)
        {
            state.ContainerIdHash = containerHash;
            state.DisplayLabel = ParseDisplayLabel(connection.Settings.RemoteContainerId);
        }

        Emit(
            NativeConnectionEventKind.ConnectionOpened,
            state.Id,
            sessionId: null,
            linkId: null,
            containerHash,
            state.RemoteEndpoint,
            entityPath: null,
            linkKind: null,
            clientRole: null,
            errorCondition: null,
            timestamp: _time.GetUtcNow());
    }

    private void OnConnectionClosed(object? sender, EventArgs e)
    {
        if (sender is not AmqpConnection connection)
        {
            return;
        }

        ConnectionState? state;
        LinkState[] links;
        SessionState[] sessions;
        lock (_gate)
        {
            if (!_connections.Remove(connection, out state))
            {
                return;
            }
            _hooks.Grants?.Close(state.Id);

            links = [.. _links.Values.Where(link => link.ConnectionId == state.Id)];
            foreach (LinkState link in links)
            {
                _links.Remove(link.Link);
            }

            sessions = [.. _sessions.Values.Where(session => session.ConnectionId == state.Id)];
            foreach (SessionState session in sessions)
            {
                _sessions.Remove(session.Session);
            }

            _closingConnections++;
        }

        try
        {
            Exception? error = connection.TerminalException;
            foreach (LinkState link in links)
            {
                if (Interlocked.Exchange(ref link.Closed, 1) == 0)
                {
                    FinalizeLinkClose(link, error ?? link.Link.TerminalException);
                }
            }

            foreach (SessionState session in sessions)
            {
                if (Interlocked.Exchange(ref session.Closed, 1) == 0)
                {
                    EmitSessionClosed(session, error ?? session.Session.TerminalException);
                }
            }

            Emit(
                NativeConnectionEventKind.ConnectionClosed,
                state.Id,
                sessionId: null,
                linkId: null,
                state.ContainerIdHash,
                state.RemoteEndpoint,
                entityPath: null,
                linkKind: null,
                clientRole: null,
                ErrorCondition(error ?? connection.TerminalException),
                timestamp: _time.GetUtcNow());
        }
        finally
        {
            lock (_gate)
            {
                _closingConnections--;
                Monitor.PulseAll(_gate);
            }
        }
    }

    private void OnSessionOpened(object? sender, EventArgs e)
    {
        if (sender is not AmqpSession session)
        {
            return;
        }

        SessionState? state;
        lock (_gate)
        {
            _sessions.TryGetValue(session, out state);
        }

        if (state is null || Interlocked.Exchange(ref state.Opened, 1) != 0)
        {
            return;
        }

        Emit(
            NativeConnectionEventKind.SessionOpened,
            state.ConnectionId,
            state.Id,
            linkId: null,
            state.Connection.ContainerIdHash,
            state.Connection.RemoteEndpoint,
            entityPath: null,
            linkKind: null,
            clientRole: null,
            errorCondition: null,
            timestamp: _time.GetUtcNow());
    }

    private void OnSessionClosed(object? sender, EventArgs e)
    {
        if (sender is not AmqpSession session)
        {
            return;
        }

        SessionState? state;
        LinkState[] links;
        lock (_gate)
        {
            if (!_sessions.Remove(session, out state))
            {
                return;
            }

            links = [.. _links.Values.Where(link => link.SessionId == state.Id)];
            foreach (LinkState link in links)
            {
                _links.Remove(link.Link);
            }

            Monitor.PulseAll(_gate);
        }

        if (Interlocked.Exchange(ref state.Closed, 1) != 0)
        {
            return;
        }

        Exception? error = session.TerminalException;
        foreach (LinkState link in links)
        {
            if (Interlocked.Exchange(ref link.Closed, 1) == 0)
            {
                FinalizeLinkClose(link, error ?? link.Link.TerminalException);
            }
        }

        EmitSessionClosed(state, error);
    }

    private void OnLinkOpened(object? sender, EventArgs e)
    {
        if (sender is not AmqpLink link)
        {
            return;
        }

        LinkState? state;
        lock (_gate)
        {
            _links.TryGetValue(link, out state);
        }

        if (state is null || Interlocked.Exchange(ref state.Opening, 1) != 0)
        {
            return;
        }

        try
        {
            if (state.Kind is NativeLinkKind.Entity or NativeLinkKind.Session &&
                state.Entity is { } entity &&
                Interlocked.Exchange(ref state.ActiveLinkCounted, 1) == 0)
            {
                entity.RootQueue.LinkOpened();
            }
            else if (state.Kind == NativeLinkKind.Management && state.Entity is { } managementEntity)
            {
                managementEntity.RootQueue.RecordActivity();
            }

            EmitLinkEvent(NativeConnectionEventKind.LinkOpened, state, error: null);

            if (state.DeliveryHook is { } deliveryHook)
            {
                deliveryHook.OnLinkOpened(state.Handle);
            }
            else
            {
                state.EndpointHook?.OnLinkOpened(state.Handle);
            }

            bool replayCredit;
            bool replayDrain;
            lock (state.CreditGate)
            {
                Interlocked.Exchange(ref state.Opened, 1);
                replayCredit = state.PendingCredit;
                replayDrain = state.PendingDrain;
                state.PendingCredit = false;
                state.PendingDrain = false;
            }

            if (replayCredit && !state.Handle.IsClosed)
            {
                InvokeOutboundCredit(state, replayDrain);
            }
        }
        catch (Exception exception)
        {
            state.Handle.Close(MapHookException(exception));
        }
    }

    private void OnLinkClosed(object? sender, EventArgs e)
    {
        if (sender is not AmqpLink link)
        {
            return;
        }

        LinkState? state;
        lock (_gate)
        {
            if (!_links.Remove(link, out state))
            {
                return;
            }
        }

        if (Interlocked.Exchange(ref state.Closed, 1) != 0)
        {
            return;
        }

        FinalizeLinkClose(state, link.TerminalException);
    }

    private void FinalizeLinkClose(LinkState state, Exception? error)
    {
        try
        {
            if (Interlocked.Exchange(ref state.ActiveLinkCounted, 0) == 1 &&
                state.Entity is { } entity)
            {
                entity.RootQueue.LinkClosed();
            }
            else if (state.Kind == NativeLinkKind.Management && state.Entity is { } managementEntity)
            {
                managementEntity.RootQueue.RecordDetachActivity();
            }
        }
        catch (Exception ex) when (ex is Microsoft.Data.Sqlite.SqliteException or InvalidOperationException or ObjectDisposedException)
        {
            // A failed idle timestamp write must not strand the delivery hook or link resources.
            error ??= ex;
        }

        state.InboundChannel?.Writer.TryComplete();
        bool cleanInboundDrain = state.LocalReceiver &&
            state.InboundChannel is not null &&
            error is null &&
            Volatile.Read(ref _disposed) == 0 &&
            !state.Handle.IsLocallyClosed &&
            Volatile.Read(ref state.InboundWorkerCompleted) == 0;
        if (!cleanInboundDrain)
        {
            state.Handle.MarkClosed();
            CancelSafely(state.ClosedCts);
        }

        if (Volatile.Read(ref state.HookAttached) != 0)
        {
            if (state.DeliveryHook is { } deliveryHook)
            {
                try
                {
                    deliveryHook.OnLinkClosed(state.Handle, error);
                }
                catch (Exception)
                {
                    // Release failures must not prevent listener cleanup.
                }
            }
            else if (state.EndpointHook is { } endpointHook)
            {
                try
                {
                    endpointHook.OnClosed(state.Handle, error);
                }
                catch (Exception)
                {
                    // Release failures must not prevent listener cleanup.
                }
            }
        }

        EmitLinkEvent(NativeConnectionEventKind.LinkClosed, state, error);
    }

    private void EmitSessionClosed(SessionState state, Exception? error)
    {
        Emit(
            NativeConnectionEventKind.SessionClosed,
            state.ConnectionId,
            state.Id,
            linkId: null,
            state.Connection.ContainerIdHash,
            state.Connection.RemoteEndpoint,
            entityPath: null,
            linkKind: null,
            clientRole: null,
            ErrorCondition(error),
            timestamp: _time.GetUtcNow());
        lock (_gate)
        {
            Monitor.PulseAll(_gate);
        }
    }

    private void EmitLinkEvent(NativeConnectionEventKind kind, LinkState state, Exception? error)
    {
        Emit(
            kind,
            state.ConnectionId,
            state.SessionId,
            state.Id,
            state.Connection.ContainerIdHash,
            state.Connection.RemoteEndpoint,
            state.EntityPath,
            state.Kind,
            state.ClientRole,
            ErrorCondition(error),
            timestamp: _time.GetUtcNow(),
            state.Handle.LinkCredit,
            state.Handle.UnsettledCount);
    }

    private void Emit(
        NativeConnectionEventKind kind,
        long connectionId,
        long? sessionId,
        long? linkId,
        string? containerHash,
        string? remoteEndpoint,
        string? entityPath,
        NativeLinkKind? linkKind,
        NativeClientRole? clientRole,
        string? errorCondition,
        DateTimeOffset timestamp,
        uint? linkCredit = null,
        int? unsettledCount = null)
    {
        Action<NativeConnectionEvent>? observer = _hooks.ConnectionEvent;
        if (observer is null)
        {
            return;
        }

        try
        {
            observer(new NativeConnectionEvent(
                kind,
                connectionId,
                sessionId,
                linkId,
                containerHash,
                remoteEndpoint,
                entityPath,
                linkKind,
                clientRole,
                errorCondition,
                timestamp,
                linkCredit,
                unsettledCount));
        }
        catch (Exception)
        {
            // Diagnostics observers must not interfere with protocol cleanup.
        }
    }

    private void CleanupRemainingAfterAbort()
    {
        ConnectionState[] connections;
        SessionState[] sessions;
        LinkState[] links;
        lock (_gate)
        {
            connections = [.. _connections.Values];
            _connections.Clear();
            sessions = [.. _sessions.Values];
            _sessions.Clear();
            links = [.. _links.Values];
            _links.Clear();
        }

        foreach (ConnectionState connection in connections)
        {
            _hooks.Grants?.Close(connection.Id);
            Emit(
                NativeConnectionEventKind.ConnectionClosed,
                connection.Id,
                null,
                null,
                connection.ContainerIdHash,
                connection.RemoteEndpoint,
                null,
                null,
                null,
                AmqpErrorCode.ConnectionForced.ToString(),
                _time.GetUtcNow());
        }

        foreach (LinkState link in links)
        {
            if (Interlocked.Exchange(ref link.Closed, 1) == 0)
            {
                FinalizeLinkClose(link, new AmqpException(AmqpErrorCode.ConnectionForced, "The listener is shutting down."));
            }
        }

        foreach (SessionState session in sessions)
        {
            if (Interlocked.Exchange(ref session.Closed, 1) == 0)
            {
                EmitSessionClosed(session, new AmqpException(AmqpErrorCode.ConnectionForced, "The listener is shutting down."));
            }
        }
    }

    private static Error NotFoundError(string? entityName = null) =>
        new()
        {
            Condition = AmqpErrorCode.NotFound,
            Description = string.IsNullOrWhiteSpace(entityName)
                ? "The messaging entity could not be found."
                : $"The messaging entity '{entityName}' could not be found."
        };

    private static Error Unauthorized() =>
        new() { Condition = AmqpErrorCode.UnauthorizedAccess, Description = "Unauthorized." };

    private static Error DisabledError() =>
        new() { Condition = "com.microsoft:entity-disabled", Description = "The messaging entity is disabled for this operation." };

    private static AmqpException NotFound(string? entityName = null) => new(NotFoundError(entityName));

    private static AmqpException Disabled() => new(DisabledError());

    private static AmqpException MapHookException(Exception exception) =>
        exception as AmqpException ??
        new AmqpException(AmqpErrorCode.InternalError, "The link handler failed.");

    private static string? ErrorCondition(Exception? exception) =>
        exception is AmqpException amqp ? amqp.Error.Condition.ToString() : null;

    private static string? SafeEndpoint(Func<string> getter)
    {
        try
        {
            return getter();
        }
        catch (Exception)
        {
            return null;
        }
    }

    private static string? HashContainerId(string? containerId)
    {
        if (string.IsNullOrEmpty(containerId))
        {
            return null;
        }

        byte[] hash = SHA256.HashData(Encoding.UTF8.GetBytes(containerId));
        return Convert.ToHexString(hash.AsSpan(0, 8));
    }

    private static void CancelSafely(CancellationTokenSource source)
    {
        try
        {
            source.Cancel();
        }
        catch (AggregateException)
        {
            // A hook cancellation callback failed; the link is closed regardless.
        }
    }

    private static string? ParseDisplayLabel(string? containerId)
    {
        const string prefix = "sbl-display:";
        if (containerId is null || !containerId.StartsWith(prefix, StringComparison.Ordinal))
        {
            return null;
        }

        string label = containerId[prefix.Length..];
        return label.Length is > 0 and <= 32 &&
            label.All(c => char.IsAsciiLetterOrDigit(c) || c is '-' or '_') ? label : null;
    }

    private sealed class ConnectionState
    {
        public ConnectionState(long id, AmqpConnection connection, DateTimeOffset startedUtc, string? remoteEndpoint)
        {
            Id = id;
            Connection = connection;
            StartedUtc = startedUtc;
            RemoteEndpoint = remoteEndpoint;
        }

        public long Id { get; }
        public AmqpConnection Connection { get; }
        public DateTimeOffset StartedUtc { get; }
        public string? RemoteEndpoint { get; }
        public string? ContainerIdHash { get; set; }
        public string? DisplayLabel { get; set; }
        public Lock InboundGate { get; } = new();
        public List<LinkState> InboundLinks { get; } = [];
        public int Opened;
    }

    private sealed class SessionState
    {
        public SessionState(long id, ConnectionState connection, AmqpSession session, DateTimeOffset startedUtc)
        {
            Id = id;
            Connection = connection;
            Session = session;
            StartedUtc = startedUtc;
        }

        public long Id { get; }
        public ConnectionState Connection { get; }
        public long ConnectionId => Connection.Id;
        public AmqpSession Session { get; }
        public DateTimeOffset StartedUtc { get; }
        public int Opened;
        public int Closed;
    }

    private sealed class LinkState
    {
        public LinkState(
            long id,
            ConnectionState connection,
            long sessionId,
            AmqpLink link,
            NativeLinkHandle handle,
            NativeLinkKind kind,
            NativeClientRole clientRole,
            bool localReceiver,
            NativeEntityBinding? entity,
            string? address,
            NativeDeliveryHook? deliveryHook,
            NativeEndpointHook? endpointHook,
            NativeSessionAttachHook? sessionHook,
            CancellationTokenSource closedCts,
            Error? rejectError,
            DateTimeOffset startedUtc)
        {
            Id = id;
            Connection = connection;
            SessionId = sessionId;
            Link = link;
            Handle = handle;
            Kind = kind;
            ClientRole = clientRole;
            LocalReceiver = localReceiver;
            Entity = entity;
            EntityPath = entity?.Address;
            Address = address;
            DeliveryHook = deliveryHook;
            EndpointHook = endpointHook;
            SessionHook = sessionHook;
            ClosedCts = closedCts;
            RejectError = rejectError;
            StartedUtc = startedUtc;
        }

        public long Id { get; }
        public ConnectionState Connection { get; }
        public long ConnectionId => Connection.Id;
        public long SessionId { get; }
        public AmqpLink Link { get; }
        public NativeLinkHandle Handle { get; }
        public NativeLinkKind Kind { get; }
        public NativeClientRole ClientRole { get; }
        public bool LocalReceiver { get; }
        public NativeEntityBinding? Entity { get; }
        public string? EntityPath { get; }
        public string? Address { get; }
        public NativeDeliveryHook? DeliveryHook { get; }
        public NativeEndpointHook? EndpointHook { get; }
        public NativeSessionAttachHook? SessionHook { get; }
        public CancellationTokenSource ClosedCts { get; }
        public Error? RejectError { get; }
        public DateTimeOffset StartedUtc { get; }
        public Channel<AmqpMessage>? InboundChannel { get; set; }
        public Task? InboundWorkerTask { get; set; }
        public long InboundEnqueued;
        public long InboundCompleted;
        public int HasInboundBarriers;
        public int InboundWorkerCompleted;
        public Lock InboundWaitGate { get; } = new();
        public List<(long Target, TaskCompletionSource Tcs)>? InboundBarriers { get; set; }
        public Lock CoordinatorGate { get; } = new();
        public Queue<(AmqpMessage Message, List<Task>? Barriers)>? CoordinatorQueue { get; set; }
        public bool CoordinatorDraining { get; set; }
        public Lock CreditGate { get; } = new();
        public bool PendingCredit { get; set; }
        public bool PendingDrain { get; set; }
        public Error? CloseWhenIdleError;
        public int HookAttached;
        public int Opening;
        public int Opened;
        public int Closed;
        public int ActiveLinkCounted;
    }

    private sealed class AttachProcess
    {
        private readonly NativeAttachResult _attach;
        private readonly CancellationTokenSource _cts;
        private readonly CancellationTokenSource _shutdown;
        private readonly CancellationTokenSource _linkClosed;

        public AttachProcess(
            NativeAttachResult attach,
            CancellationTokenSource cts,
            CancellationTokenSource shutdown,
            CancellationTokenSource linkClosed)
        {
            _attach = attach;
            _cts = cts;
            _shutdown = shutdown;
            _linkClosed = linkClosed;
        }

        public CancellationToken Token => _cts.Token;
        public CancellationTokenRegistration Registration { get; set; }

        public AmqpException CancellationException()
        {
            if (_linkClosed.IsCancellationRequested)
            {
                return new AmqpException(AmqpErrorCode.DetachForced, "The link closed while attaching.");
            }

            if (_shutdown.IsCancellationRequested)
            {
                return new AmqpException(AmqpErrorCode.DetachForced, "The listener is shutting down.");
            }

            return new AmqpException(AmqpErrorCode.DetachForced, "The link attach timed out.");
        }

        public void Complete(Exception? exception)
        {
            if (_attach.IsCompleted)
            {
                return;
            }

            _attach.Complete(exception);
        }

        public void DisposeRegistration()
        {
            Registration.Dispose();
            _cts.Dispose();
        }
    }

    private sealed class NativeCompletedAsyncResult : IAsyncResult
    {
        public NativeCompletedAsyncResult(object? state)
        {
            AsyncState = state;
        }

        public object? AsyncState { get; }
        public bool CompletedSynchronously => true;
        public bool IsCompleted => true;
        public WaitHandle AsyncWaitHandle => throw new NotSupportedException();
    }

    private sealed class NativeAttachResult : IAsyncResult
    {
        private readonly TaskCompletionSource _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly AsyncCallback? _callback;
        private int _completed;

        public NativeAttachResult(AsyncCallback? callback, object? state)
        {
            _callback = callback;
            AsyncState = state;
        }

        public object? AsyncState { get; }
        public bool CompletedSynchronously { get; private set; }
        public bool IsCompleted => Volatile.Read(ref _completed) != 0;
        public WaitHandle AsyncWaitHandle => ((IAsyncResult)_completion.Task).AsyncWaitHandle;

        public void Complete(Exception? exception)
        {
            if (Interlocked.Exchange(ref _completed, 1) != 0)
            {
                return;
            }

            if (exception is null)
            {
                _completion.TrySetResult();
            }
            else
            {
                _completion.TrySetException(exception);
            }

            _callback?.Invoke(this);
        }

        public void End()
        {
            try
            {
                _completion.Task.GetAwaiter().GetResult();
            }
            catch (Exception exception)
            {
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(exception).Throw();
            }
        }
    }
}

internal sealed class NativeSaslOnlyTransportProvider : TransportProvider
{
    internal NativeSaslOnlyTransportProvider()
    {
        ProtocolId = ProtocolId.Amqp;
        Versions.Add(new AmqpVersion(1, 0, 0));
    }

    protected override TransportBase OnCreateTransport(TransportBase innerTransport, bool isInitiator)
    {
        if (innerTransport is not SaslTransport)
        {
            throw new InvalidOperationException("SASL ANONYMOUS negotiation is required.");
        }

        return innerTransport;
    }
}
