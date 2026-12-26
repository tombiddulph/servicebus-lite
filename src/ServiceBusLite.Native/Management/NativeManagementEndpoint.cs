using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Framing;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Codec;
using ServiceBusLite.Native.Diagnostics;
using ServiceBusLite.Native.Faults;
using ServiceBusLite.Native.Transport;

namespace ServiceBusLite.Native.Management;

/// <summary>
/// Authorizes one AMQP management operation for one connection. The entity path
/// is the canonical registry address, including the <c>/$deadletterqueue</c>
/// suffix for a dead-letter management link. Implementations must fail closed.
/// </summary>
internal delegate bool NativeManagementAuthorizer(long connectionId, string entityPath, string operation);

/// <summary>
/// Resolves the owner token for the session link named by a management
/// request's <c>associated-link-name</c> on the requesting connection. Returning
/// <c>null</c> denies session-owned management operations.
/// </summary>
internal delegate string? NativeManagementSessionOwnerResolver(long connectionId, string? associatedLinkName);

/// <summary>
/// AMQP <c>$management</c> endpoint for <see cref="NativeListenerHooks.Management"/>.
/// Routes entity, topic, subscription and dead-letter management addresses from
/// <see cref="NativeEntityRegistry"/>, preserves the managed queue-operation wire
/// contract and typed request/response correlation, and bounds pending responses
/// per connection. No credentials are read or stored here; every operation is
/// checked by the injected <see cref="NativeManagementAuthorizer"/>.
/// </summary>
internal sealed partial class NativeManagementEndpoint : NativeEndpointHook, IDisposable
{
    internal const int MaxPendingResponsesPerConnection = 100;
    internal const int MaxPeekMessages = 1000;
    internal const int MaxDeleteMessages = 500;
    internal const int MaxCollectionItems = 1000;

    private const string ManagementSuffix = "/$management";
    private const string SessionLockLostCondition = "com.microsoft:session-lock-lost";
    private const string MessageNotFoundCondition = "com.microsoft:message-not-found";
    private const string EntityDisabledCondition = "com.microsoft:entity-disabled";
    private const string UnauthorizedAccessCondition = "amqp:unauthorized-access";
    private const string ServerBusyCondition = "com.microsoft:server-busy";
    private const string InternalErrorCondition = "amqp:internal-error";

    private readonly Lock _gate = new();
    private readonly Dictionary<long, LinkRegistration> _links = [];
    private readonly Dictionary<long, ConnectionState> _connections = [];
    private readonly NativeEntityRegistry _registry;
    private readonly NativeManagementAuthorizer _authorizer;
    private readonly NativeManagementSessionOwnerResolver? _sessionOwnerResolver;
    private readonly QueueMetadataStore? _store;
    private readonly NativeFaultManager? _faults;
    private readonly Action<ServiceBusLite.Management.MissingEntityOperation, ServiceBusLite.Management.MissingEntityType, string>? _onMissingEntity;
    private int _disposed;

    internal NativeManagementEndpoint(
        NativeEntityRegistry registry,
        NativeManagementAuthorizer authorizer,
        NativeManagementSessionOwnerResolver? sessionOwnerResolver = null,
        QueueMetadataStore? store = null,
        NativeFaultManager? faults = null,
        Action<ServiceBusLite.Management.MissingEntityOperation, ServiceBusLite.Management.MissingEntityType, string>? onMissingEntity = null)
    {
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentNullException.ThrowIfNull(authorizer);
        _registry = registry;
        _authorizer = authorizer;
        _sessionOwnerResolver = sessionOwnerResolver;
        _store = store;
        _faults = faults;
        _onMissingEntity = onMissingEntity;
    }

    public override void OnAttach(NativeEndpointAttachContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        if (Volatile.Read(ref _disposed) != 0)
        {
            throw new AmqpException(AmqpErrorCode.ConnectionForced, "The management endpoint is disposed.");
        }

        if (context.Kind != NativeLinkKind.Management)
        {
            throw new AmqpException(AmqpErrorCode.NotAllowed, "The management endpoint only accepts $management links.");
        }

        if (!TryParseManagementAddress(context.Address, out string entityPath))
        {
            throw new AmqpException(AmqpErrorCode.NotFound, "The management address must identify an entity.");
        }

        if (!_registry.TryGet(entityPath, out NativeEntityBinding binding))
        {
            if (IsAuthorizedForAnyManagementRight(context.Link.ConnectionId, entityPath))
            {
                _onMissingEntity?.Invoke(
                    ServiceBusLite.Management.MissingEntityOperation.AmqpManagementAttach,
                    NativeMissingEntityTracker.InferEntityType(entityPath, preferQueueForSingleSegment: false),
                    entityPath);
            }

            throw new AmqpException(AmqpErrorCode.NotFound, $"The messaging entity '{entityPath}' could not be found.");
        }

        bool isRequest = context.Link.IsLocalReceiver;
        string? replyTo = null;
        if (!isRequest && context.Settings.Target is Target target)
        {
            replyTo = target.Address?.ToString();
        }

        var registration = new LinkRegistration(
            context.Link,
            context.Link.ConnectionId,
            isRequest,
            binding,
            replyTo);
        lock (_gate)
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                throw new AmqpException(AmqpErrorCode.ConnectionForced, "The management endpoint is disposed.");
            }

            _links[registration.Handle.Id] = registration;
        }
    }

    public override void OnLinkOpened(NativeLinkHandle link)
    {
        ArgumentNullException.ThrowIfNull(link);
        bool closeDisposed = false;
        bool closeUnsupported = false;
        lock (_gate)
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                closeDisposed = true;
            }
            else if (link.Kind != NativeLinkKind.Management ||
                     !_links.TryGetValue(link.Id, out LinkRegistration? registration) ||
                     registration.ConnectionId != link.ConnectionId)
            {
                closeUnsupported = true;
            }
            else
            {
                if (!_connections.TryGetValue(link.ConnectionId, out ConnectionState? state))
                {
                    state = new ConnectionState(link.ConnectionId);
                    _connections.Add(link.ConnectionId, state);
                }

                if (registration.IsRequest)
                {
                    state.RequestLinks[link.Id] = registration;
                }
                else if (!state.ResponseLinks.Any(existing => existing.Handle.Id == link.Id))
                {
                    state.ResponseLinks.Add(registration);
                }

                Pump(state);
            }
        }

        if (closeDisposed)
        {
            link.Close(new AmqpException(AmqpErrorCode.ConnectionForced, "The management endpoint is disposed."));
        }
        else if (closeUnsupported)
        {
            link.Close(new AmqpException(AmqpErrorCode.NotAllowed, "The management link is not attached."));
        }
    }

    public override void OnMessage(NativeLinkHandle link, AmqpMessage message)
    {
        ArgumentNullException.ThrowIfNull(link);
        ArgumentNullException.ThrowIfNull(message);
        bool settled = false;
        bool completedReservation = false;
        ConnectionState? connectionState = null;
        try
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                settled = TryRejectRequest(
                    link,
                    message,
                    new AmqpException(AmqpErrorCode.ConnectionForced, "The management endpoint is disposed."));
                return;
            }

            if (link.Kind != NativeLinkKind.Management || !link.IsLocalReceiver)
            {
                settled = TryRejectRequest(
                    link,
                    message,
                    new AmqpException(AmqpErrorCode.NotAllowed, "Management requests require a receiver link."));
                return;
            }

            LinkRegistration? registration;
            lock (_gate)
            {
                _links.TryGetValue(link.Id, out registration);
            }

            if (registration is null || !registration.IsRequest)
            {
                settled = TryRejectRequest(
                    link,
                    message,
                    new AmqpException(AmqpErrorCode.NotAllowed, "The management link is not attached."));
                return;
            }

            ResponseReservation reservation = TryReserveResponse(link.ConnectionId, out connectionState);
            if (reservation != ResponseReservation.Reserved || connectionState is null)
            {
                settled = TryRejectRequest(
                    link,
                    message,
                    reservation == ResponseReservation.LimitExceeded
                        ? new AmqpException(AmqpErrorCode.ResourceLimitExceeded, "The management response queue is full.")
                        : new AmqpException(AmqpErrorCode.DetachForced, "The management connection is closed."));
                return;
            }

            byte[]? requestPayload = null;
            AmqpEnvelope? request = null;
            try
            {
                message.Deserialize(SectionFlag.All);
                requestPayload = AmqpMessageCodec.Encode(message);
                request = AmqpMessageCodec.DecodeEnvelope(requestPayload);
            }
            catch (Exception exception) when (exception is not (OutOfMemoryException or StackOverflowException))
            {
                // Malformed input receives a non-reflecting error response.
            }

            byte[] responsePayload;
            if (request is null || requestPayload is null)
            {
                responsePayload = EncodeReplyWithoutRequest(Status(400, "Invalid or unsupported management request."));
            }
            else
            {
                responsePayload = ProcessRequest(registration, link.ConnectionId, requestPayload, request);
            }

            bool queued = CompleteResponse(
                connectionState,
                registration.Binding,
                request?.Properties?.ReplyTo,
                responsePayload);
            completedReservation = true;
            if (queued)
            {
                settled = TryAcceptRequest(link, message);
            }
            else
            {
                settled = TryRejectRequest(
                    link,
                    message,
                    new AmqpException(AmqpErrorCode.DetachForced, "The management connection is closed."));
            }
        }
        catch (Exception exception) when (exception is not (OutOfMemoryException or StackOverflowException))
        {
            if (!completedReservation && connectionState is not null)
            {
                CancelReservation(connectionState);
            }

            if (!settled)
            {
                TryRejectRequest(
                    link,
                    message,
                    new AmqpException(AmqpErrorCode.InternalError, "The management request failed."));
            }
        }
        finally
        {
            try
            {
                message.Dispose();
            }
            catch (Exception)
            {
                // The incoming delivery is already closed or disposed.
            }
        }
    }

    public override void OnCredit(NativeLinkHandle link, bool drain)
    {
        ArgumentNullException.ThrowIfNull(link);
        lock (_gate)
        {
            if (Volatile.Read(ref _disposed) != 0 || link.IsLocalReceiver)
            {
                return;
            }

            if (_connections.TryGetValue(link.ConnectionId, out ConnectionState? state))
            {
                Pump(state);
            }
        }
    }

    public override void OnClosed(NativeLinkHandle link, Exception? error)
    {
        ArgumentNullException.ThrowIfNull(link);
        lock (_gate)
        {
            _links.Remove(link.Id);
            if (!_connections.TryGetValue(link.ConnectionId, out ConnectionState? state))
            {
                return;
            }

            if (link.IsLocalReceiver)
            {
                state.RequestLinks.Remove(link.Id);
            }
            else
            {
                LinkRegistration? removed = state.ResponseLinks
                    .FirstOrDefault(existing => existing.Handle.Id == link.Id);
                state.ResponseLinks.RemoveAll(existing => existing.Handle.Id == link.Id);
                if (removed is not null)
                {
                    DropPendingForClosedResponseLink(state, removed);
                }
            }

            if (state.RequestLinks.Count == 0 && state.ResponseLinks.Count == 0 && state.Executing == 0)
            {
                _connections.Remove(link.ConnectionId);
                state.Pending.Clear();
            }
        }
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        lock (_gate)
        {
            _connections.Clear();
            _links.Clear();
        }
    }

    private ResponseReservation TryReserveResponse(long connectionId, out ConnectionState? state)
    {
        lock (_gate)
        {
            if (Volatile.Read(ref _disposed) != 0 ||
                !_connections.TryGetValue(connectionId, out state))
            {
                state = null;
                return ResponseReservation.Unavailable;
            }

            if (state.Pending.Count + state.Executing >= MaxPendingResponsesPerConnection)
            {
                state = null;
                return ResponseReservation.LimitExceeded;
            }

            state.Executing++;
            return ResponseReservation.Reserved;
        }
    }

    private bool CompleteResponse(
        ConnectionState state,
        NativeEntityBinding binding,
        string? replyTo,
        byte[] payload)
    {
        lock (_gate)
        {
            state.Executing--;
            if (Volatile.Read(ref _disposed) != 0 ||
                !_connections.TryGetValue(state.ConnectionId, out ConnectionState? current) ||
                !ReferenceEquals(current, state))
            {
                return false;
            }

            state.Pending.AddLast(new PendingResponse(
                binding,
                string.IsNullOrEmpty(replyTo) ? null : replyTo,
                payload));
            Pump(state);
            return true;
        }
    }

    private void CancelReservation(ConnectionState state)
    {
        lock (_gate)
        {
            if (state.Executing > 0)
            {
                state.Executing--;
            }
        }
    }

    // Callers hold _gate so per-connection ordering and link membership are stable.
    private static void Pump(ConnectionState state)
    {
        // A pre-settled reply may synchronously re-enter OnCredit.
        if (state.Pending.Count == 0 || state.Pumping)
        {
            return;
        }
        state.Pumping = true;
        try
        {
            SendPending(state);
        }
        finally
        {
            state.Pumping = false;
        }
    }

    private static void SendPending(ConnectionState state)
    {
        HashSet<long>? blocked = null;
        LinkedListNode<PendingResponse>? node = state.Pending.First;
        while (node is not null)
        {
            LinkedListNode<PendingResponse>? next = node.Next;
            PendingResponse pending = node.Value;
            LinkRegistration? responseLink = FindResponseLink(state, pending);
            if (responseLink is not null &&
                (blocked is null || !blocked.Contains(responseLink.Handle.Id)))
            {
                if (TrySendResponse(responseLink.Handle, pending.Payload))
                {
                    node.List?.Remove(node);
                }
                else
                {
                    blocked ??= [];
                    blocked.Add(responseLink.Handle.Id);
                }
            }

            node = next;
        }
    }

    private static LinkRegistration? FindResponseLink(ConnectionState state, PendingResponse pending)
    {
        foreach (LinkRegistration registration in state.ResponseLinks)
        {
            if (!registration.Handle.IsOpen ||
                !Matches(registration.Binding, pending.Binding))
            {
                continue;
            }

            if (pending.ReplyTo is { } replyTo &&
                !string.Equals(registration.ReplyTo, replyTo, StringComparison.Ordinal))
            {
                continue;
            }

            return registration;
        }

        return null;
    }

    private static void DropPendingForClosedResponseLink(ConnectionState state, LinkRegistration removed)
    {
        if (string.IsNullOrEmpty(removed.ReplyTo))
        {
            return;
        }

        LinkedListNode<PendingResponse>? node = state.Pending.First;
        while (node is not null)
        {
            LinkedListNode<PendingResponse>? next = node.Next;
            PendingResponse pending = node.Value;
            if (pending.ReplyTo is not null &&
                string.Equals(pending.ReplyTo, removed.ReplyTo, StringComparison.Ordinal) &&
                Matches(pending.Binding, removed.Binding) &&
                !state.ResponseLinks.Any(existing =>
                    existing.Handle.IsOpen &&
                    Matches(existing.Binding, pending.Binding) &&
                    string.Equals(existing.ReplyTo, pending.ReplyTo, StringComparison.Ordinal)))
            {
                state.Pending.Remove(node);
            }

            node = next;
        }
    }

    private static bool Matches(NativeEntityBinding left, NativeEntityBinding right) =>
        left.Generation == right.Generation &&
        left.IsDeadLetter == right.IsDeadLetter &&
        ReferenceEquals(left.RootQueue, right.RootQueue);

    private static bool TrySendResponse(NativeLinkHandle link, byte[] payload)
    {
        AmqpMessage response = CreateResponseMessage(payload);
        try
        {
            if (link.TrySendDelivery(response))
            {
                return true;
            }

            response.Dispose();
        }
        catch (Exception exception) when (
            exception is AmqpException or InvalidOperationException or ObjectDisposedException or ArgumentException)
        {
            response.Dispose();
        }

        return false;
    }

    private static AmqpMessage CreateResponseMessage(byte[] payload)
    {
        byte[] owned = (byte[])payload.Clone();
        var stream = new BufferListStream([new ArraySegment<byte>(owned)]);
        return AmqpMessage.CreateAmqpStreamMessage(stream, payloadInitialized: true);
    }

    private static bool TryAcceptRequest(NativeLinkHandle link, AmqpMessage message)
    {
        try
        {
            link.AcceptMessage(message);
            return true;
        }
        catch (Exception exception) when (
            exception is AmqpException or InvalidOperationException or ObjectDisposedException or ArgumentException)
        {
            return false;
        }
    }

    private static bool TryRejectRequest(NativeLinkHandle link, AmqpMessage message, Exception error)
    {
        try
        {
            link.RejectMessage(message, error);
            return true;
        }
        catch (Exception exception) when (
            exception is AmqpException or InvalidOperationException or ObjectDisposedException or ArgumentException)
        {
            return false;
        }
    }

    private bool IsAuthorizedForAnyManagementRight(long connectionId, string entityPath)
    {
        try
        {
            return _authorizer(connectionId, entityPath, PeekOperation) ||
                _authorizer(connectionId, entityPath, ScheduleOperation) ||
                _authorizer(connectionId, entityPath, string.Empty);
        }
        catch (Exception exception) when (exception is not (OutOfMemoryException or StackOverflowException))
        {
            return false;
        }
    }

    private static bool TryParseManagementAddress(string? address, out string entityPath)
    {
        entityPath = string.Empty;
        if (!NativeAddress.TryNormalize(address, out string normalized) ||
            !NativeAddress.IsManagement(normalized) ||
            normalized.Equals("$management", StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        if (!normalized.EndsWith(ManagementSuffix, StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        entityPath = normalized[..^ManagementSuffix.Length].TrimEnd('/');
        return entityPath.Length > 0;
    }

    private enum ResponseReservation
    {
        Reserved,
        LimitExceeded,
        Unavailable,
    }

    private sealed record LinkRegistration(
        NativeLinkHandle Handle,
        long ConnectionId,
        bool IsRequest,
        NativeEntityBinding Binding,
        string? ReplyTo);

    private sealed record PendingResponse(
        NativeEntityBinding Binding,
        string? ReplyTo,
        byte[] Payload);

    private sealed class ConnectionState(long connectionId)
    {
        public long ConnectionId { get; } = connectionId;
        public Dictionary<long, LinkRegistration> RequestLinks { get; } = [];
        public List<LinkRegistration> ResponseLinks { get; } = [];
        public LinkedList<PendingResponse> Pending { get; } = new();
        public bool Pumping { get; set; }
        public int Executing { get; set; }
    }
}
