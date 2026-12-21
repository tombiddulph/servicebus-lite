using System.Text.Json.Serialization;

namespace ServiceBusLite.Management;

public interface IManagementReceiver
{
    IReceiveSession CreateSession();
}

/// <summary>One owner per session, up to 1,000 outstanding locks. Disposal lets them expire.</summary>
public interface IReceiveSession : IDisposable
{
    Task<ReceiveResult> ReceiveAsync(ReceiveRequest request, CancellationToken cancellationToken);
    Task<ReceiveResult> ReceiveDeferredAsync(DeferredRequest request, CancellationToken cancellationToken);
    Task<IReadOnlyList<SettlementResult>> SettleAsync(SettlementRequest request, CancellationToken cancellationToken);
}

public enum DeliveryMode { PeekLock, ReceiveAndDelete }
public enum SettlementAction { Complete, Abandon, Defer, DeadLetter, Renew }
public enum SettlementOutcome { Succeeded, LockLost, StaleTarget, Busy, Unavailable, Uncertain }

/// <summary>Receive up to 100 messages, waiting at most 30 seconds for the first.</summary>
public sealed record ReceiveRequest(EntityId Entity, Subqueue Subqueue = Subqueue.Main,
    int MaxMessages = 1, int WaitSeconds = 0, DeliveryMode Mode = DeliveryMode.PeekLock, bool ConfirmDelete = false);

/// <summary>1–100 distinct positive sequences in request order. A missing sequence fails the whole batch with NotFound.</summary>
public sealed record DeferredRequest(EntityId Entity,
    [property: JsonNumberHandling(JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString)]
    IReadOnlyList<long> SequenceNumbers, Subqueue Subqueue = Subqueue.Main,
    DeliveryMode Mode = DeliveryMode.PeekLock, bool ConfirmDelete = false);

/// <summary>TimedOut means no delivery. Error reports a failure after earlier items committed.</summary>
public sealed record ReceiveResult(IReadOnlyList<Delivery> Items, bool TimedOut = false,
    ManagementError? Error = null);

/// <summary>Handle is absent for receive-and-delete. Lock deadline is Message.Summary.LockedUntil.</summary>
public sealed record Delivery(MessageDetail Message, Guid? Handle);

/// <summary>1–100 handles. DeadLetter requires a reason (up to 128 characters) and allows a 4,096-character description.</summary>
public sealed record SettlementRequest(EntityId Entity, IReadOnlyList<Guid> Handles, SettlementAction Action,
    Subqueue Subqueue = Subqueue.Main, string? Reason = null, string? Description = null);

/// <summary>One result per input handle in order. Renew returns the new deadline.</summary>
public sealed record SettlementResult(Guid Handle, SettlementOutcome Outcome, DateTimeOffset? LockedUntil = null);
