using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Framing;
using ServiceBusLite.Security;

namespace ServiceBusLite.Native.Transport;

internal sealed class NativeLinkHandle
{
    private readonly object _gate = new();
    private readonly AmqpLink _link;
    private readonly NativeEntityRegistry _registry;
    private readonly int _maxOutboundInFlight;
    private readonly CancellationToken _closed;
    private readonly Dictionary<string, byte> _outbound = [with(StringComparer.Ordinal)];
    private readonly HashSet<Delivery> _outboundSettled = [with(ReferenceEqualityComparer.Instance)];
    private readonly Dictionary<AmqpMessage, byte> _inbound = [with(ReferenceEqualityComparer.Instance)];
    private int _outboundSettledInFlight;
    private volatile bool _closedFlag;
    private int _closeCalled;
    private long _deliveryCount;
    private long _lastDeliveryTicks;
    internal long DeliveryCount => Interlocked.Read(ref _deliveryCount);
    internal DateTimeOffset LastDelivery => new(Interlocked.Read(ref _lastDeliveryTicks), TimeSpan.Zero);

    private void RecordDelivery()
    {
        Interlocked.Increment(ref _deliveryCount);
        Interlocked.Exchange(ref _lastDeliveryTicks, Clock.GetUtcNow().UtcTicks);
    }

    internal NativeLinkHandle(
        long id,
        long connectionId,
        long sessionId,
        AmqpLink link,
        NativeLinkKind kind,
        NativeClientRole clientRole,
        NativeEntityBinding? entity,
        NativeEntityRegistry registry,
        int maxOutboundInFlight,
        CancellationToken closed)
    {
        Id = id;
        ConnectionId = connectionId;
        SessionId = sessionId;
        _link = link;
        Kind = kind;
        ClientRole = clientRole;
        Entity = entity;
        _registry = registry;
        _maxOutboundInFlight = maxOutboundInFlight;
        _closed = closed;
    }

    public long Id { get; }
    internal Security.NativeGrants? Grants { get; init; }
    internal TimeProvider Clock { get; init; } = TimeProvider.System;
    internal bool IsAuthorized => Entity is null || Grants is null ||
        Grants.IsAuthorized(ConnectionId, Entity.Address, IsLocalReceiver ? SasRights.Send : SasRights.Listen, Clock.GetUtcNow());
    public long ConnectionId { get; }
    public long SessionId { get; }
    public NativeLinkKind Kind { get; }
    public NativeClientRole ClientRole { get; }
    public NativeEntityBinding? Entity { get; }
    public string? EntityPath => Entity?.Address;
    public bool IsLocalReceiver => _link.IsReceiver;
    public bool IsClosed => _closedFlag || _closed.IsCancellationRequested || _link.IsClosing();
    public bool IsOpen => !IsClosed && _link.State == AmqpObjectState.Opened;
    public bool IsPeerClosed => _closedFlag || _closed.IsCancellationRequested;
    internal bool IsEntityCurrent => Entity is null || _registry.IsCurrent(Entity);
    internal bool IsLocallyClosed => Volatile.Read(ref _closeCalled) != 0;
    internal bool IsClosedForInbound =>
        _closedFlag ||
        _closed.IsCancellationRequested ||
        Volatile.Read(ref _closeCalled) != 0 ||
        _link.TerminalException is not null ||
        _link.Session?.TerminalException is not null ||
        _link.Session?.Connection?.TerminalException is not null;
    public uint LinkCredit => _link.LinkCredit;
    public uint Available => _link.Available;
    public CancellationToken Closed => _closed;
    public SettleMode SettleType => _link.Settings.SettleType;
    public bool CanDeliver => IsOpen && IsAuthorized &&
        (Entity is not { } entity || IsReceivable(entity));

    public int UnsettledCount
    {
        get
        {
            lock (_gate)
            {
                return _outbound.Count + _outboundSettledInFlight + _inbound.Count;
            }
        }
    }

    public bool TrySendDelivery(AmqpMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);
        if (_link is not SendingAmqpLink sending || _link.IsReceiver)
        {
            throw new InvalidOperationException("The local link is not a sender.");
        }

        if (!IsAuthorized || (Entity is { } entity && !IsReceivable(entity)))
        {
            return false;
        }

        ArraySegment<byte> tag = message.DeliveryTag;
        if (tag.Array is not { } tagArray)
        {
            Span<byte> generated = stackalloc byte[16];
            Random.Shared.NextBytes(generated);
            byte[] bytes = generated.ToArray();
            message.DeliveryTag = new ArraySegment<byte>(bytes);
            tag = message.DeliveryTag;
            tagArray = bytes;
        }

        bool settleOnSend = _link.Settings.SettleType == SettleMode.SettleOnSend;
        if (settleOnSend)
        {
            lock (_gate)
            {
                if (_closedFlag || (_outbound.Count + _outboundSettledInFlight) >= _maxOutboundInFlight)
                {
                    return false;
                }

                if (!_outboundSettled.Add(message))
                {
                    throw new AmqpException(AmqpErrorCode.IllegalState, "The delivery is already in flight.");
                }

                _outboundSettledInFlight++;
            }

            bool sentSettled;
            try
            {
                sentSettled = sending.TrySendDelivery(message);
            }
            catch
            {
                lock (_gate)
                {
                    if (_outboundSettled.Remove(message) && _outboundSettledInFlight > 0)
                    {
                        _outboundSettledInFlight--;
                    }
                }

                throw;
            }

            if (!sentSettled)
            {
                lock (_gate)
                {
                    if (_outboundSettled.Remove(message) && _outboundSettledInFlight > 0)
                    {
                        _outboundSettledInFlight--;
                    }
                }
            }
            else
            {
                RecordDelivery();
            }

            return sentSettled;
        }

        string tagKey = Convert.ToHexString(tagArray, tag.Offset, tag.Count);
        lock (_gate)
        {
            if (_closedFlag)
            {
                return false;
            }

            if ((_outbound.Count + _outboundSettledInFlight) >= _maxOutboundInFlight)
            {
                return false;
            }

            if (!_outbound.TryAdd(tagKey, 0))
            {
                throw new AmqpException(AmqpErrorCode.IllegalState, "The delivery tag is already in use.");
            }
        }

        bool sent;
        try
        {
            sent = sending.TrySendDelivery(message);
        }
        catch
        {
            lock (_gate)
            {
                _outbound.Remove(tagKey);
            }

            throw;
        }

        if (!sent)
        {
            lock (_gate)
            {
                _outbound.Remove(tagKey);
            }
        }
        else
        {
            RecordDelivery();
        }

        return sent;
    }

    public void SettleOutbound(Delivery delivery, DeliveryState state, bool settled = true)
    {
        ArgumentNullException.ThrowIfNull(delivery);
        ArgumentNullException.ThrowIfNull(state);
        if (_link is not SendingAmqpLink sending || _link.IsReceiver)
        {
            throw new InvalidOperationException("The local link is not a sender.");
        }

        sending.DisposeDelivery(delivery, settled, state);
        if (settled)
        {
            OnOutboundDisposition(delivery);
        }
    }

    public void AcceptMessage(AmqpMessage message, bool batchable = false)
    {
        ReceivingLink().AcceptMessage(message, settled: true, batchable);
        CompleteInbound(message);
    }

    public void RejectMessage(AmqpMessage message, Exception exception) =>
        RejectMessage(message, exception, batchable: false);

    public void RejectMessage(AmqpMessage message, Exception exception, bool batchable)
    {
        ArgumentNullException.ThrowIfNull(exception);
        ReceivingLink().DisposeMessage(
            message,
            new Rejected { Error = Error.FromException(exception) },
            settled: true,
            batchable: batchable);
        CompleteInbound(message);
    }

    public void ReleaseMessage(AmqpMessage message)
    {
        ReceivingLink().ReleaseMessage(message);
        CompleteInbound(message);
    }

    public void ModifyMessage(AmqpMessage message, bool deliveryFailed, bool deliverElseWhere, Fields? messageAttributes = null)
    {
        ReceivingLink().ModifyMessage(message, deliveryFailed, deliverElseWhere, messageAttributes ?? []);
        CompleteInbound(message);
    }

    public void DisposeMessage(AmqpMessage message, DeliveryState state, bool settled, bool batchable = false)
    {
        ReceivingLink().DisposeMessage(message, state, settled, batchable);
        if (settled)
        {
            CompleteInbound(message);
        }
    }

    public void Close(Error error)
    {
        ArgumentNullException.ThrowIfNull(error);
        Close(new AmqpException(error));
    }

    public void Close(Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);
        if (IsPeerClosed || Interlocked.Exchange(ref _closeCalled, 1) != 0)
        {
            return;
        }

        _link.SafeClose(exception);
    }

    internal void CloseConnection(Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);
        Volatile.Write(ref _closeCalled, 1);
        AmqpConnection? connection = _link.Session?.Connection;
        if (connection is null)
        {
            Close(exception);
            return;
        }

        try
        {
            connection.SafeClose(exception);
        }
        catch (Exception)
        {
            try
            {
                connection.Abort();
            }
            catch (Exception)
            {
                // Connection close is best effort on abrupt transport failure.
            }
        }
    }

    internal bool TrackInbound(AmqpMessage message)
    {
        RecordDelivery();
        bool tracked = !message.Settled;
        if (tracked)
        {
            lock (_gate)
            {
                if (_closedFlag)
                {
                    return false;
                }

                _inbound[message] = 0;
            }
        }

        return tracked;
    }

    internal bool HasInbound(AmqpMessage message)
    {
        lock (_gate)
        {
            return _inbound.ContainsKey(message);
        }
    }

    internal void CompleteInbound(AmqpMessage message)
    {
        lock (_gate)
        {
            _inbound.Remove(message);
        }
    }

    internal void SettleInbound(AmqpMessage message, NativeInboundResult result)
    {
        ReceivingAmqpLink link = ReceivingLink();
        try
        {
            switch (result.Outcome)
            {
                case NativeInboundOutcome.Accept:
                    link.AcceptMessage(message, settled: true, result.Batchable);
                    break;
                case NativeInboundOutcome.Reject:
                    link.DisposeMessage(
                        message,
                        new Rejected
                        {
                            Error = Error.FromException(result.Error ?? new AmqpException(
                                AmqpErrorCode.InternalError, "The message was rejected."))
                        },
                        settled: true,
                        batchable: result.Batchable);
                    break;
                case NativeInboundOutcome.Release:
                    link.ReleaseMessage(message);
                    break;
                case NativeInboundOutcome.Custom:
                    if (result.State is null)
                    {
                        throw new ArgumentException("A custom settlement requires a delivery state.", nameof(result));
                    }

                    bool settled = result.Settled ?? link.Settings.SettleType != SettleMode.SettleOnDispose;
                    link.DisposeMessage(message, result.State, settled, result.Batchable);
                    break;
                default:
                    throw new ArgumentOutOfRangeException(nameof(result));
            }
        }
        finally
        {
            CompleteInbound(message);
        }
    }

    internal bool OnOutboundDisposition(Delivery delivery)
    {
        if (_link.Settings.SettleType == SettleMode.SettleOnSend)
        {
            lock (_gate)
            {
                if (_outboundSettled.Remove(delivery))
                {
                    if (_outboundSettledInFlight > 0)
                    {
                        _outboundSettledInFlight--;
                    }

                    return true;
                }

                return false;
            }
        }

        ArraySegment<byte> tag = delivery.DeliveryTag;
        if (tag.Array is not { } tagArray)
        {
            return false;
        }

        string key = Convert.ToHexString(tagArray, tag.Offset, tag.Count);
        lock (_gate)
        {
            return _outbound.Remove(key);
        }
    }

    internal int AvailableOutboundCapacity
    {
        get
        {
            lock (_gate)
            {
                if (_closedFlag)
                {
                    return 0;
                }

                int remaining = _maxOutboundInFlight - (_outbound.Count + _outboundSettledInFlight);
                return remaining > 0 ? remaining : 0;
            }
        }
    }

    internal bool HasOutboundCapacity()
    {
        lock (_gate)
        {
            return !_closedFlag &&
                (_outbound.Count + _outboundSettledInFlight) < _maxOutboundInFlight &&
                _link.LinkCredit > 0;
        }
    }

    internal void MarkClosed()
    {
        lock (_gate)
        {
            _closedFlag = true;
            _outbound.Clear();
            _outboundSettled.Clear();
            _outboundSettledInFlight = 0;
            _inbound.Clear();
        }
    }

    private bool IsReceivable(NativeEntityBinding entity) =>
        _registry.IsCurrent(entity) && entity.CanReceive &&
        (entity.RequiresSession ? Kind == NativeLinkKind.Session : Kind != NativeLinkKind.Session);

    private ReceivingAmqpLink ReceivingLink() =>
        _link as ReceivingAmqpLink ??
        throw new InvalidOperationException("The local link is not a receiver.");
}
