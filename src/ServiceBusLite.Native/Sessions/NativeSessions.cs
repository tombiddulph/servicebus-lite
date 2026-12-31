using System.Globalization;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Encoding;
using Microsoft.Azure.Amqp.Framing;
using Microsoft.Azure.Amqp.Transaction;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Broker;
using ServiceBusLite.Native.Codec;
using FaultOperation = global::ServiceBusLite.Management.FaultOperation;
using FaultType = global::ServiceBusLite.Management.FaultType;
using ServiceBusLite.Native.Diagnostics;
using ServiceBusLite.Native.Faults;
using ServiceBusLite.Native.Transactions;
using ServiceBusLite.Native.Transport;
using BrokerMessage = ServiceBusLite.Broker.Message;

namespace ServiceBusLite.Native.Sessions;

/// <summary>
/// Exclusive session ownership for the native listener. Acquires named or next
/// available session leases through the broker queue, returns the attach
/// settings expected by AMQP session receivers, resolves owner-bound management
/// calls, and releases leases exactly once when the owning link closes.
/// </summary>
internal sealed class NativeSessions : NativeSessionAttachHook, IDisposable
{
    internal const string SessionFilterKey = "com.microsoft:session-filter";
    internal const string LockedUntilKey = "com.microsoft:locked-until-utc";
    internal const string TimeoutKey = "com.microsoft:timeout";
    internal const string SessionCannotBeLockedCondition = "com.microsoft:session-cannot-be-locked";
    internal const string SessionLockLostCondition = "com.microsoft:session-lock-lost";
    internal const string TimeoutCondition = "com.microsoft:timeout";

    private readonly NativeEntityRegistry _registry;
    private readonly TimeProvider _time;
    private readonly Func<bool>? _isReady;
    private readonly NativeFaultManager? _faults;
    private readonly Lock _gate = new();
    private readonly Dictionary<long, NativeSessionLease> _leasesByLink = [];
    private readonly Dictionary<long, Dictionary<string, NativeSessionLease>> _linksByConnection = [];
    private readonly CancellationTokenSource _disposeCts = new();
    private readonly List<CancellationTokenSource> _retiredInvalidationSources = [];
    private CancellationTokenSource _invalidateCts = new();
    private int _disposed;

    internal NativeSessions(
        NativeEntityRegistry registry,
        TimeProvider? timeProvider = null,
        Func<bool>? isReady = null,
        NativeFaultManager? faults = null)
    {
        ArgumentNullException.ThrowIfNull(registry);
        _registry = registry;
        _time = timeProvider ?? TimeProvider.System;
        _isReady = isReady;
        _faults = faults;
    }

    internal int ActiveLeaseCount
    {
        get
        {
            lock (_gate)
            {
                return _leasesByLink.Count;
            }
        }
    }

    public override async ValueTask<NativeSessionAttachResult> AttachAsync(
        NativeSessionAttachContext context,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        if (Volatile.Read(ref _disposed) != 0)
        {
            return Reject(DetachForced("The listener is shutting down."));
        }

        NativeFaultDecision? fault = _faults?.Intercept(FaultOperation.Receive, context.Entity.Address);
        if (fault is null)
        {
            return await AttachCoreAsync(context, cancellationToken).ConfigureAwait(false);
        }

        using NativeOperation? operation = NativeFaultTelemetry.StartForFault(
            fault, "receive", "queue", context.Entity.Address);
        switch (fault.Type)
        {
            case FaultType.Latency:
                using (var linked = CancellationTokenSource.CreateLinkedTokenSource(
                    cancellationToken, context.Link.Closed))
                {
                    try
                    {
                        await NativeFaultManager.WaitAsync(fault, linked.Token).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                    {
                        return Reject(DetachForced("The link attach was cancelled."));
                    }
                }

                break;
            case FaultType.ServerBusy:
                return Reject(NativeFaultErrors.ServerBusyError());
            case FaultType.DetachLink:
                context.Link.Close(NativeFaultErrors.DetachForced());
                return Reject(NativeFaultErrors.DetachForcedError());
            case FaultType.CloseConnection:
                context.Link.CloseConnection(NativeFaultErrors.ConnectionForced());
                return Reject(NativeFaultErrors.ConnectionForcedError());
        }

        NativeSessionAttachResult result = await AttachCoreAsync(context, cancellationToken).ConfigureAwait(false);
        if (result.Error is null)
        {
            operation?.Succeed();
        }

        return result;
    }

    private async ValueTask<NativeSessionAttachResult> AttachCoreAsync(
        NativeSessionAttachContext context,
        CancellationToken cancellationToken)
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            return Reject(DetachForced("The listener is shutting down."));
        }

        cancellationToken.ThrowIfCancellationRequested();

        if (context.Link.IsClosed)
        {
            return Reject(DetachForced("The link closed while attaching."));
        }

        NativeEntityBinding entity = context.Entity;
        MessageQueue queue = entity.Queue;
        try
        {
            if (!_registry.IsCurrent(entity))
            {
                return Reject(NotFound(entity.EntityName));
            }

            if (!queue.RequiresSession)
            {
                return Reject(new Error
                {
                    Condition = AmqpErrorCode.NotAllowed,
                    Description = "The messaging entity is not session-enabled.",
                });
            }

            if (!entity.CanReceive)
            {
                return Reject(Disabled());
            }
        }
        catch (ObjectDisposedException)
        {
            return Reject(NotFound(entity.EntityName));
        }

        string? requested = context.SessionId;
        if (requested is not null && string.IsNullOrWhiteSpace(requested))
        {
            return Reject(NativeSessionFilter.InvalidFilter());
        }

        string owner = Guid.NewGuid().ToString("N");
        if (requested is not null)
        {
            SessionAcquisition? lease;
            try
            {
                using (MessageQueue.AcquireLock(queue))
                {
                    if (!_registry.IsCurrent(entity))
                    {
                        return Reject(NotFound(entity.EntityName));
                    }

                    lease = queue.TryAcquireSession(requested, owner);
                }
            }
            catch (ObjectDisposedException)
            {
                return Reject(NotFound(entity.EntityName));
            }
            catch (InvalidOperationException)
            {
                return Reject(new Error
                {
                    Condition = AmqpErrorCode.NotAllowed,
                    Description = "The messaging entity is not session-enabled.",
                });
            }

            if (lease is null)
            {
                return Reject(SessionCannotBeLocked());
            }

            return CompleteAttach(context, entity, lease, owner);
        }

        long timeoutMs = ReadTimeout(context.Settings);
        SessionAcquisition? immediate;
        try
        {
            using (MessageQueue.AcquireLock(queue))
            {
                if (_isReady is not null && !_isReady())
                {
                    return Reject(new Error
                    {
                        Condition = AmqpErrorCode.InternalError,
                        Description = "Broker is not ready.",
                    });
                }

                if (!_registry.IsCurrent(entity))
                {
                    return Reject(NotFound(entity.EntityName));
                }

                immediate = queue.AcquireNextSession(owner);
            }
        }
        catch (ObjectDisposedException)
        {
            return Reject(NotFound(entity.EntityName));
        }
        catch (InvalidOperationException)
        {
            return Reject(new Error
            {
                Condition = AmqpErrorCode.NotAllowed,
                Description = "The messaging entity is not session-enabled.",
            });
        }

        if (immediate is not null)
        {
            return CompleteAttach(context, entity, immediate, owner);
        }

        return await WaitForNextSessionAsync(
            context, entity, queue, owner, timeoutMs, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Resolves the opaque owner token for the session link named by a
    /// management request's <c>associated-link-name</c> on the same connection.
    /// Foreign connections, unknown names and closed links fail closed.
    /// </summary>
    internal string? ResolveSessionOwner(long connectionId, string? associatedLinkName)
    {
        if (string.IsNullOrWhiteSpace(associatedLinkName))
        {
            return null;
        }

        lock (_gate)
        {
            if (!_linksByConnection.TryGetValue(connectionId, out Dictionary<string, NativeSessionLease>? links) ||
                !links.TryGetValue(associatedLinkName, out NativeSessionLease? lease) ||
                lease.Link.IsClosed)
            {
                return null;
            }

            return lease.Owner;
        }
    }

    internal bool TryGetLease(NativeLinkHandle link, out NativeSessionLease lease)
    {
        ArgumentNullException.ThrowIfNull(link);
        lock (_gate)
        {
            if (_leasesByLink.TryGetValue(link.Id, out NativeSessionLease? found) &&
                ReferenceEquals(found.Link, link) &&
                !link.IsClosed)
            {
                lease = found;
                return true;
            }
        }

        lease = null!;
        return false;
    }

    internal bool ValidateLease(NativeLinkHandle link, out NativeSessionLease lease)
    {
        if (!TryGetLease(link, out lease))
        {
            return false;
        }

        try
        {
            return lease.Queue.ValidateSessionLock(lease.SessionId, lease.Owner);
        }
        catch (ObjectDisposedException)
        {
            return false;
        }
    }

    /// <summary>
    /// Attempts to receive the next active message for the session owned by
    /// <paramref name="link"/>. <see cref="NativeSessionReceiveResult.Version"/>
    /// is captured under the queue lock for wait/retry on
    /// <see cref="MessageQueue.WaitForChangeAsync"/>.
    /// </summary>
    internal NativeSessionReceiveResult TryReceive(NativeLinkHandle link, ReceiveMode mode)
    {
        ArgumentNullException.ThrowIfNull(link);
        if (!TryGetLease(link, out NativeSessionLease lease))
        {
            return new NativeSessionReceiveResult(NativeSessionReceiveOutcome.Inactive, null, null, 0);
        }

        try
        {
            using QueueLockScope scope = MessageQueue.AcquireLock(lease.Queue);
            long version = lease.Queue.GetSessionChangeVersion(lease.SessionId);
            if (!lease.Queue.ValidateSessionLock(lease.SessionId, lease.Owner))
            {
                return new NativeSessionReceiveResult(
                    NativeSessionReceiveOutcome.LockLost, lease, null, version);
            }

            version = lease.Queue.GetSessionChangeVersion(lease.SessionId);
            if (!lease.Queue.TryReceiveSessionForDelivery(
                lease.SessionId, lease.Owner, mode, out ReceivedMessage? received))
            {
                return new NativeSessionReceiveResult(
                    NativeSessionReceiveOutcome.LockLost, lease, null, version);
            }

            return new NativeSessionReceiveResult(
                received is null ? NativeSessionReceiveOutcome.Empty : NativeSessionReceiveOutcome.Received,
                lease,
                received,
                version);
        }
        catch (ObjectDisposedException)
        {
            return new NativeSessionReceiveResult(NativeSessionReceiveOutcome.Inactive, lease, null, 0);
        }
    }

    /// <summary>
    /// Settles a message received through the session owned by
    /// <paramref name="link"/>, binding completion, dead-lettering, deferral and
    /// abandonment to the current owner token and reporting lock loss.
    /// </summary>
    internal NativeSessionSettlementResult Settle(
        NativeLinkHandle link,
        string lockToken,
        DeliveryState? disposition,
        NativeTransactions? transactions = null,
        bool unclaimed = false)
    {
        ArgumentNullException.ThrowIfNull(link);
        ArgumentException.ThrowIfNullOrWhiteSpace(lockToken);
        DeliveryState outcome = disposition ?? new Released();
        Error? error = null;
        bool lockLost = false;

        if (!TryGetLease(link, out NativeSessionLease lease))
        {
            lockLost = true;
            error = SessionLockLost();
        }
        else if (outcome is TransactionalState transactional)
        {
            // Stage outside the queue lock to preserve the transaction -> queue lock order.
            if (transactions is null)
            {
                error = new Error
                {
                    Condition = AmqpErrorCode.NotAllowed,
                    Description = "Transactions are not enabled.",
                };
            }
            else
            {
                try
                {
                    byte[] txnId = [.. transactional.TxnId.AsSpan()];
                    transactions.StageSettlement(
                        link,
                        txnId,
                        lease.Queue,
                        lockToken,
                        transactional,
                        lease.SessionId,
                        lease.Owner);
                }
                catch (AmqpException exception)
                {
                    error = exception.Error;
                    lockLost = string.Equals(error.Condition.Value, SessionLockLostCondition, StringComparison.Ordinal);
                }
                catch (ObjectDisposedException)
                {
                    lockLost = true;
                    error = SessionLockLost();
                }
                catch (SqliteException exception)
                {
                    error = StorageError(exception);
                }
                catch (ArgumentException)
                {
                    error = new Error
                    {
                        Condition = AmqpErrorCode.InvalidField,
                        Description = "The disposition is invalid.",
                    };
                }
            }
        }
        else
        {
            try
            {
                using QueueLockScope scope = MessageQueue.AcquireLock(lease.Queue);
                if (!lease.Queue.ValidateSessionLock(lease.SessionId, lease.Owner))
                {
                    lockLost = true;
                    error = SessionLockLost();
                }
                else
                {
                    Dictionary<string, object?>? propertiesToModify = outcome switch
                    {
                        Rejected rejected => SettlementProperties(rejected.Error?.Info),
                        Modified modified => SettlementProperties(modified.MessageAnnotations),
                        _ => null,
                    };
                    BrokerMessage? updatedMessage = null;
                    if (propertiesToModify is not null &&
                        lease.Queue.TryGetLockedMessage(lockToken, out BrokerMessage? locked) &&
                        locked is not null)
                    {
                        updatedMessage = AmqpMessageCodec.WithModifiedProperties(locked, propertiesToModify);
                    }

                    SettlementResult result = outcome switch
                    {
                        Accepted => lease.Queue.Complete(lockToken),
                        Rejected rejected => lease.Queue.DeadLetter(
                            lockToken,
                            DeadLetterInfo(rejected, "DeadLetterReason") ?? "DeadLettered",
                            DeadLetterInfo(rejected, "DeadLetterErrorDescription"),
                            updatedMessage),
                        Modified { UndeliverableHere: true } => lease.Queue.Defer(lockToken, updatedMessage),
                        Released when unclaimed => lease.Queue.RollbackUndeliveredLock(lockToken),
                        _ => lease.Queue.Abandon(lockToken, updatedMessage),
                    };
                    error = result switch
                    {
                        SettlementResult.Success => null,
                        SettlementResult.InvalidState => new Error
                        {
                            Condition = AmqpErrorCode.NotAllowed,
                            Description = "The message cannot be settled in its current state.",
                        },
                        _ => SessionLockLost(),
                    };
                    lockLost = result is not SettlementResult.Success and not SettlementResult.InvalidState;
                }
            }
            catch (AmqpException exception)
            {
                error = exception.Error;
                lockLost = string.Equals(error.Condition.Value, SessionLockLostCondition, StringComparison.Ordinal);
            }
            catch (ObjectDisposedException)
            {
                lockLost = true;
                error = SessionLockLost();
            }
            catch (SqliteException exception)
            {
                error = StorageError(exception);
            }
            catch (InvalidDataException)
            {
                error = new Error
                {
                    Condition = AmqpErrorCode.InvalidField,
                    Description = "The message properties cannot be modified.",
                };
            }
        }

        DeliveryState acknowledgement = error is null && outcome is TransactionalState transactionalOutcome
            ? NativeTransactions.AcceptedTransactionalState(transactionalOutcome.TxnId.AsSpan())
            : SettlementAcknowledgement(outcome, error);
        return new NativeSessionSettlementResult(acknowledgement, error, lockLost);
    }

    /// <summary>Releases the lease owned by <paramref name="link"/>, if any.</summary>
    internal bool Release(NativeLinkHandle link)
    {
        ArgumentNullException.ThrowIfNull(link);
        NativeSessionLease? lease;
        lock (_gate)
        {
            if (!_leasesByLink.Remove(link.Id, out lease))
            {
                return false;
            }

            UnregisterLocked(lease);
        }

        ReleaseBrokerLease(lease);
        return true;
    }

    /// <summary>
    /// Drops every live session lease and wakes waiting attaches after a broker restore.
    /// Old queues are discarded, so pre-restore owner tokens can never settle restored state.
    /// </summary>
    internal void InvalidateForRestore()
    {
        CancellationTokenSource previous;
        lock (_gate)
        {
            _leasesByLink.Clear();
            _linksByConnection.Clear();
            previous = _invalidateCts;
            _invalidateCts = new CancellationTokenSource();
            _retiredInvalidationSources.Add(previous);
        }

        try
        {
            previous.Cancel();
        }
        catch (ObjectDisposedException)
        {
        }
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        try
        {
            _disposeCts.Cancel();
        }
        catch (ObjectDisposedException)
        {
        }

        NativeSessionLease[] leases;
        CancellationTokenSource[] retired;
        lock (_gate)
        {
            leases = [.. _leasesByLink.Values];
            _leasesByLink.Clear();
            _linksByConnection.Clear();
            retired = [.. _retiredInvalidationSources];
            _retiredInvalidationSources.Clear();
            retired = [.. retired, _invalidateCts];
            _invalidateCts = new CancellationTokenSource();
        }

        foreach (CancellationTokenSource source in retired)
        {
            try
            {
                source.Cancel();
                source.Dispose();
            }
            catch (ObjectDisposedException)
            {
            }
        }

        foreach (NativeSessionLease lease in leases)
        {
            ReleaseBrokerLease(lease);
        }
    }

    internal static Error SessionCannotBeLocked() =>
        new()
        {
            Condition = SessionCannotBeLockedCondition,
            Description = "The session cannot be locked because another receiver holds it.",
        };

    internal static Error SessionLockLost() =>
        new()
        {
            Condition = SessionLockLostCondition,
            Description = "The session lock was lost.",
        };

    private async ValueTask<NativeSessionAttachResult> WaitForNextSessionAsync(
        NativeSessionAttachContext context,
        NativeEntityBinding entity,
        MessageQueue queue,
        string owner,
        long timeoutMs,
        CancellationToken cancellationToken)
    {
        long started = _time.GetTimestamp();
        CancellationToken invalidateToken;
        lock (_gate)
        {
            invalidateToken = _invalidateCts.Token;
        }

        using var linked = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken, _disposeCts.Token, invalidateToken);
        CancellationToken token = linked.Token;
        while (true)
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                return Reject(DetachForced("The listener is shutting down."));
            }

            if (invalidateToken.IsCancellationRequested)
            {
                return Reject(DetachForced("The broker state was restored."));
            }

            token.ThrowIfCancellationRequested();
            if (context.Link.IsClosed)
            {
                return Reject(DetachForced("The link closed while attaching."));
            }

            SessionAcquisition? lease = null;
            long version = 0;
            try
            {
                using (MessageQueue.AcquireLock(queue))
                {
                    if (Volatile.Read(ref _disposed) != 0)
                    {
                        return Reject(DetachForced("The listener is shutting down."));
                    }

                    version = queue.ChangeVersion;
                    if (_registry.IsCurrent(entity))
                    {
                        lease = queue.AcquireNextSession(owner);
                    }
                }
            }
            catch (ObjectDisposedException)
            {
                if (Volatile.Read(ref _disposed) != 0)
                {
                    return Reject(DetachForced("The listener is shutting down."));
                }

                token.ThrowIfCancellationRequested();
                if (context.Link.IsClosed)
                {
                    return Reject(DetachForced("The link closed while attaching."));
                }

                // The entity was removed while waiting; keep the request bounded
                // by its timeout just like the managed session attach path.
                if (!await DelayRetryAsync(timeoutMs, started, token).ConfigureAwait(false))
                {
                    return Reject(Volatile.Read(ref _disposed) != 0
                        ? DetachForced("The listener is shutting down.")
                        : TimeoutError());
                }

                continue;
            }

            if (lease is not null)
            {
                return CompleteAttach(context, entity, lease, owner);
            }

            long remaining = timeoutMs - (long)_time.GetElapsedTime(started).TotalMilliseconds;
            if (remaining <= 0)
            {
                return Reject(TimeoutError());
            }

            try
            {
                await queue.WaitForChangeAsync(
                    version, TimeSpan.FromMilliseconds(remaining), token).ConfigureAwait(false);
            }
            catch (ObjectDisposedException)
            {
                if (Volatile.Read(ref _disposed) != 0)
                {
                    return Reject(DetachForced("The listener is shutting down."));
                }

                token.ThrowIfCancellationRequested();
                if (context.Link.IsClosed)
                {
                    return Reject(DetachForced("The link closed while attaching."));
                }

                if (!await DelayRetryAsync(timeoutMs, started, token).ConfigureAwait(false))
                {
                    return Reject(Volatile.Read(ref _disposed) != 0
                        ? DetachForced("The listener is shutting down.")
                        : TimeoutError());
                }
            }
            catch (OperationCanceledException)
            {
                if (Volatile.Read(ref _disposed) != 0)
                {
                    return Reject(DetachForced("The listener is shutting down."));
                }

                if (invalidateToken.IsCancellationRequested)
                {
                    return Reject(DetachForced("The broker state was restored."));
                }

                token.ThrowIfCancellationRequested();
                if (context.Link.IsClosed)
                {
                    return Reject(DetachForced("The link closed while attaching."));
                }

                throw;
            }
        }
    }

    private async Task<bool> DelayRetryAsync(long timeoutMs, long started, CancellationToken token)
    {
        long retryRemaining = timeoutMs - (long)_time.GetElapsedTime(started).TotalMilliseconds;
        if (retryRemaining <= 0)
        {
            return false;
        }

        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(Math.Min(retryRemaining, 60_000)), token)
                .ConfigureAwait(false);
            return true;
        }
        catch (OperationCanceledException)
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                return false;
            }

            token.ThrowIfCancellationRequested();
            return false;
        }
    }

    private NativeSessionAttachResult CompleteAttach(
        NativeSessionAttachContext context,
        NativeEntityBinding entity,
        SessionAcquisition lease,
        string owner)
    {
        if (context.Link.IsClosed || context.Link.Closed.IsCancellationRequested)
        {
            ReleaseAcquired(entity.Queue, lease.SessionId, owner);
            return Reject(DetachForced("The link closed while attaching."));
        }

        if (!context.Link.IsAuthorized)
        {
            ReleaseAcquired(entity.Queue, lease.SessionId, owner);
            return Reject(new Error
            {
                Condition = AmqpErrorCode.UnauthorizedAccess,
                Description = "Unauthorized.",
            });
        }

        NativeSessionFilter.TrySetSessionId(context.Source, lease.SessionId);
        context.Settings.Properties ??= [];
        context.Settings.Properties[new AmqpSymbol(LockedUntilKey)] = lease.LockedUntil.UtcDateTime.Ticks;

        var registration = new NativeSessionLease(
            context.Link,
            context.Settings.LinkName,
            entity,
            lease.SessionId,
            owner,
            lease.LockedUntil);
        lock (_gate)
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                ReleaseAcquired(entity.Queue, lease.SessionId, owner);
                return Reject(DetachForced("The listener is shutting down."));
            }

            _leasesByLink[registration.Link.Id] = registration;
            if (!_linksByConnection.TryGetValue(registration.Link.ConnectionId, out Dictionary<string, NativeSessionLease>? links))
            {
                links = [with(StringComparer.Ordinal)];
                _linksByConnection[registration.Link.ConnectionId] = links;
            }

            links[registration.LinkName] = registration;
        }

        context.Link.Closed.Register(
            static state =>
            {
                var (sessions, lease) = ((NativeSessions, NativeSessionLease))state!;
                sessions.Release(lease);
            },
            (this, registration));

        if (context.Link.IsClosed || context.Link.Closed.IsCancellationRequested)
        {
            Release(registration.Link);
            return Reject(DetachForced("The link closed while attaching."));
        }

        return NativeSessionAttachResult.Accept;
    }

    private void Release(NativeSessionLease lease)
    {
        bool removed = false;
        lock (_gate)
        {
            if (_leasesByLink.TryGetValue(lease.Link.Id, out NativeSessionLease? current) &&
                ReferenceEquals(current, lease))
            {
                _leasesByLink.Remove(lease.Link.Id);
                UnregisterLocked(lease);
                removed = true;
            }
        }

        if (removed)
        {
            ReleaseBrokerLease(lease);
        }
    }

    private void UnregisterLocked(NativeSessionLease lease)
    {
        if (!_linksByConnection.TryGetValue(lease.Link.ConnectionId, out Dictionary<string, NativeSessionLease>? links) ||
            !links.TryGetValue(lease.LinkName, out NativeSessionLease? current) ||
            !ReferenceEquals(current, lease))
        {
            return;
        }

        links.Remove(lease.LinkName);
        if (links.Count == 0)
        {
            _linksByConnection.Remove(lease.Link.ConnectionId);
        }
    }

    private static void ReleaseAcquired(MessageQueue queue, string sessionId, string owner)
    {
        try
        {
            using QueueLockScope scope = MessageQueue.AcquireLock(queue);
            try
            {
                queue.ReleaseSessionLock(sessionId, owner);
            }
            catch (Exception ex) when (ex is ObjectDisposedException or Microsoft.Data.Sqlite.SqliteException)
            {
                // The registration is gone. A failed activity write cannot prevent detach cleanup.
            }
            finally
            {
                queue.NotifyWaiters();
            }
        }
        catch (ObjectDisposedException)
        {
        }
    }

    private static void ReleaseBrokerLease(NativeSessionLease lease)
    {
        try
        {
            using QueueLockScope scope = MessageQueue.AcquireLock(lease.Queue);
            try
            {
                lease.Queue.ReleaseSessionLock(lease.SessionId, lease.Owner);
            }
            catch (Exception ex) when (ex is ObjectDisposedException or Microsoft.Data.Sqlite.SqliteException)
            {
                // The registration is gone. A failed activity write cannot prevent detach cleanup.
            }
            finally
            {
                try
                {
                    lease.Queue.NotifyWaiters();
                }
                catch (ObjectDisposedException)
                {
                }
            }
        }
        catch (ObjectDisposedException)
        {
        }
    }

    private static long ReadTimeout(AmqpLinkSettings settings)
    {
        if (settings.Properties is { } properties)
        {
            foreach (KeyValuePair<MapKey, object?> pair in properties)
            {
                if (string.Equals(pair.Key.ToString(), TimeoutKey, StringComparison.Ordinal))
                {
                    try
                    {
                        return Math.Max(0, Convert.ToInt64(pair.Value, CultureInfo.InvariantCulture));
                    }
                    catch (Exception exception) when (exception is FormatException or InvalidCastException or OverflowException)
                    {
                        break;
                    }
                }
            }
        }

        return 60_000;
    }

    private static string? DeadLetterInfo(Rejected rejected, string name)
    {
        if (rejected.Error?.Info is not { } info)
        {
            return null;
        }

        foreach (KeyValuePair<MapKey, object> entry in info)
        {
            string? key = entry.Key.Key switch
            {
                AmqpSymbol symbol => symbol.Value,
                string text => text,
                _ => null,
            };
            if (string.Equals(key, name, StringComparison.Ordinal) &&
                entry.Value is string value &&
                !string.IsNullOrEmpty(value))
            {
                return value;
            }
        }

        return null;
    }

    private static Dictionary<string, object?>? SettlementProperties(Fields? fields)
    {
        if (fields is not { Count: > 0 })
        {
            return null;
        }

        Dictionary<string, object?>? properties = null;
        foreach (KeyValuePair<MapKey, object> entry in fields)
        {
            string? key = entry.Key.Key switch
            {
                AmqpSymbol symbol => symbol.Value,
                string text => text,
                _ => null,
            };
            if (string.IsNullOrEmpty(key) ||
                key.StartsWith("x-opt-", StringComparison.Ordinal) ||
                string.Equals(key, "DeadLetterReason", StringComparison.Ordinal) ||
                string.Equals(key, "DeadLetterErrorDescription", StringComparison.Ordinal))
            {
                continue;
            }

            properties ??= [];
            properties[key] = entry.Value;
        }

        return properties;
    }

    private static DeliveryState SettlementAcknowledgement(DeliveryState outcome, Error? error)
    {
        if (error is not null)
        {
            return new Rejected { Error = error };
        }

        return outcome switch
        {
            Accepted => new Accepted(),
            Rejected => new Rejected(),
            Modified modified => new Modified { UndeliverableHere = modified.UndeliverableHere },
            _ => new Released(),
        };
    }

    private static Error StorageError(SqliteException exception) =>
        exception.SqliteErrorCode is 5 or 6
            ? new Error { Condition = "com.microsoft:server-busy", Description = "Message storage is busy." }
            : new Error { Condition = AmqpErrorCode.InternalError, Description = "Message storage failed." };

    private static Error NotFound(string entityName) =>
        new()
        {
            Condition = AmqpErrorCode.NotFound,
            Description = $"The messaging entity '{entityName}' could not be found.",
        };

    private static Error Disabled() =>
        new()
        {
            Condition = "com.microsoft:entity-disabled",
            Description = "The messaging entity is disabled for this operation.",
        };

    private static Error TimeoutError() =>
        new()
        {
            Condition = TimeoutCondition,
            Description = "No unlocked session with active messages is available.",
        };

    private static Error DetachForced(string description) =>
        new()
        {
            Condition = AmqpErrorCode.DetachForced,
            Description = description,
        };

    private static NativeSessionAttachResult Reject(Error error) => NativeSessionAttachResult.Reject(error);
}
