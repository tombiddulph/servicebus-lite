using Microsoft.Azure.Amqp.Framing;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Transport;

namespace ServiceBusLite.Native.Sessions;

/// <summary>
/// One exclusive session lease owned by an attached receiver link. The broker
/// queue is the source of truth for lock expiry and renewal; this object binds
/// the owning link and entity generation to the opaque owner token.
/// </summary>
internal sealed class NativeSessionLease
{
    internal NativeSessionLease(
        NativeLinkHandle link,
        string linkName,
        NativeEntityBinding entity,
        string sessionId,
        string owner,
        DateTimeOffset lockedUntil)
    {
        Link = link;
        LinkName = linkName;
        Entity = entity;
        SessionId = sessionId;
        Owner = owner;
        LockedUntil = lockedUntil;
    }

    internal NativeLinkHandle Link { get; }
    internal string LinkName { get; }
    internal NativeEntityBinding Entity { get; }
    internal MessageQueue Queue => Entity.Queue;
    internal string EntityPath => Entity.Address;
    internal string SessionId { get; }
    internal string Owner { get; }
    internal string OwnerToken => Owner;
    internal DateTimeOffset LockedUntil { get; }
}

internal enum NativeSessionReceiveOutcome
{
    Received,
    Empty,
    LockLost,
    Inactive,
}

internal readonly record struct NativeSessionReceiveResult(
    NativeSessionReceiveOutcome Outcome,
    NativeSessionLease? Lease,
    ReceivedMessage? Message,
    long Version);

internal readonly record struct NativeSessionSettlementResult(
    DeliveryState Acknowledgement,
    Error? Error,
    bool LockLost)
{
    internal bool Success => Error is null;
}
